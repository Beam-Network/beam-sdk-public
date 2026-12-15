package agentapi

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
)

// maxLineBytes is the longest stream line read (a message carries at most 1 MiB, base64).
const maxLineBytes = 32 << 20

func brokenConnection(during string) error {
	return &UnavailableError{APIError{
		Message:   "The connection to the local Beam agent broke during the " + during + ".",
		Retryable: true,
	}}
}

// Stream is one NDJSON stream of the agent: a message or whisper listen, the event stream, an
// RPC call's events, … Read it with Next until io.EOF, and stop it with Close: until then its
// connection (and the agent's subscription) stays open. The stream also ends when the context
// it was opened with is done. The agent sends no heartbeat: put no read deadline on a stream.
//
// Next is not safe for concurrent use; Close may be called from another goroutine to stop a
// Next that waits.
type Stream[T any] struct {
	// Header is the answer's header.
	Header http.Header
	// Ready reports that the agent registered the subscription before answering
	// (Beam-Stream-Ready).
	Ready bool
	// Retained reports that the listen shares the agent's one subscription of the channel
	// (Beam-Listen-Retained).
	Retained bool
	// History reports that kept messages come first, then live ones, without gap or duplicate
	// (Beam-Listen-History).
	History bool

	ctx     context.Context
	cancel  context.CancelFunc
	body    io.ReadCloser
	scanner *bufio.Scanner
	code    string
	events  bool
	once    sync.Once
	stopped atomic.Bool
	ended   atomic.Bool
	done    bool
}

func newStream[T any](ctx context.Context, resp *http.Response, cancel context.CancelFunc, code string, events bool) *Stream[T] {
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64<<10), maxLineBytes+1)
	return &Stream[T]{
		Header:   resp.Header,
		Ready:    resp.Header.Get("Beam-Stream-Ready") == "true",
		Retained: resp.Header.Get("Beam-Listen-Retained") == "true",
		History:  resp.Header.Get("Beam-Listen-History") == "true",
		ctx:      ctx,
		cancel:   cancel,
		body:     resp.Body,
		scanner:  scanner,
		code:     code,
		events:   events,
	}
}

// EndedByAgent reports that the agent ended the stream without an error (it fell behind, the
// member lost access, the agent stopped): open it again to go on.
func (s *Stream[T]) EndedByAgent() bool {
	return s.ended.Load()
}

// Next is the stream's next line. It returns io.EOF once the stream ended (by the agent, or by
// Close), the context's error once the context is done, a retryable *UnavailableError when the
// connection broke, an *APIError for a line off the contract, and on the event stream a
// *StreamEndedError when the agent ended it for dropping events.
func (s *Stream[T]) Next() (*T, error) {
	for {
		if s.done || s.stopped.Load() {
			return nil, io.EOF
		}
		if !s.scanner.Scan() {
			err := s.scanner.Err()
			switch {
			case s.stopped.Load():
				return nil, io.EOF
			case err == nil:
				s.ended.Store(true)
				s.finish()
				return nil, io.EOF
			case s.ctx.Err() != nil:
				s.finish()
				return nil, s.ctx.Err()
			case errors.Is(err, bufio.ErrTooLong):
				s.finish()
				return nil, &APIError{StatusCode: 200, Message: "The local agent sent a stream line over 32 MiB."}
			}
			s.finish()
			return nil, brokenConnection("stream")
		}
		line := bytes.TrimSpace(s.scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		value, err := s.decode(line)
		if err != nil {
			s.finish()
			return nil, err
		}
		return value, nil
	}
}

func (s *Stream[T]) decode(line []byte) (*T, error) {
	if !json.Valid(line) {
		return nil, &APIError{StatusCode: 200, Message: "The local agent sent a stream line that is not JSON."}
	}
	if line[0] != '{' {
		return nil, &APIError{StatusCode: 200, Message: "The local agent sent a stream line that is not an object."}
	}
	if s.events {
		var fields map[string]json.RawMessage
		if json.Unmarshal(line, &fields) == nil {
			var kind string
			_ = json.Unmarshal(fields["type"], &kind)
			if kind == "stream.ended" {
				return nil, newStreamEnded(fields)
			}
		}
	}
	if err := checkValue(line, s.code, "$", false); err != nil {
		return nil, &APIError{StatusCode: 200, Message: "The local agent sent a stream line that does not match the contract: " + err.Error()}
	}
	out := new(T)
	if err := json.Unmarshal(line, out); err != nil {
		return nil, &APIError{StatusCode: 200, Message: "The local agent sent a stream line that does not match the contract: " + err.Error()}
	}
	return out, nil
}

func (s *Stream[T]) finish() {
	s.done = true
	s.release()
}

func (s *Stream[T]) release() {
	s.once.Do(func() {
		s.body.Close()
		s.cancel()
	})
}

// Close stops the stream and closes its connection.
func (s *Stream[T]) Close() error {
	s.stopped.Store(true)
	s.release()
	return nil
}

// halfCloser is a connection that can send end of stream and keep reading.
type halfCloser interface {
	CloseWrite() error
}

// RoomStream is a room stream or a port connection: the agent's connection, switched to the
// stream's bytes (beam-room-stream/1). It is an io.ReadWriteCloser: Read returns io.EOF once the
// other side ended the stream, CloseWrite sends end of stream (the other side reads its end) and
// keeps reading, Close cuts the stream. The stream also ends when the context it was opened with
// is done.
type RoomStream struct {
	// Header is the answer's header.
	Header http.Header
	// StreamID is the stream's ID (Beam-Stream-Id).
	StreamID string
	// MemberID is the other member (Beam-Stream-Member).
	MemberID string
	// ChannelID is the stream channel whose MLS group keys the link (Beam-Stream-Channel).
	ChannelID string
	// Lane is the stream's lane (Beam-Stream-Lane).
	Lane string
	// Carrier is peer-stream/v1 or relay-stream/v1 (Beam-Stream-Carrier).
	Carrier string

	rwc    io.ReadWriteCloser
	conn   halfCloser
	cancel context.CancelFunc
	stop   func() bool
	once   sync.Once
	closed atomic.Bool
}

func newRoomStream(ctx context.Context, resp *http.Response, conn any, cancel context.CancelFunc) *RoomStream {
	s := &RoomStream{
		Header:    resp.Header,
		StreamID:  resp.Header.Get("Beam-Stream-Id"),
		MemberID:  resp.Header.Get("Beam-Stream-Member"),
		ChannelID: resp.Header.Get("Beam-Stream-Channel"),
		Lane:      resp.Header.Get("Beam-Stream-Lane"),
		Carrier:   resp.Header.Get("Beam-Stream-Carrier"),
		rwc:       resp.Body.(io.ReadWriteCloser),
		cancel:    cancel,
	}
	if half, ok := conn.(halfCloser); ok {
		s.conn = half
	}
	s.stop = context.AfterFunc(ctx, func() { s.Close() })
	return s
}

// Read reads the stream's next bytes; io.EOF at its end.
func (s *RoomStream) Read(p []byte) (int, error) {
	if s.closed.Load() {
		return 0, io.EOF
	}
	n, err := s.rwc.Read(p)
	if err != nil && err != io.EOF {
		if s.closed.Load() {
			return n, io.EOF
		}
		return n, brokenConnection("stream")
	}
	return n, err
}

// Write sends bytes on the stream.
func (s *RoomStream) Write(p []byte) (int, error) {
	if s.closed.Load() {
		return 0, &UnavailableError{APIError{Message: "The stream is closed."}}
	}
	n, err := s.rwc.Write(p)
	if err != nil {
		return n, brokenConnection("stream")
	}
	return n, nil
}

// CloseWrite sends end of stream: the other side reads its end; this side keeps reading.
func (s *RoomStream) CloseWrite() error {
	if s.conn == nil {
		return errors.New("agentapi: this transport cannot half-close the stream")
	}
	return s.conn.CloseWrite()
}

// Close cuts the stream.
func (s *RoomStream) Close() error {
	s.closed.Store(true)
	var err error
	s.once.Do(func() {
		s.stop()
		err = s.rwc.Close()
		s.cancel()
	})
	return err
}

// ObjectDownload is an object of the agent's inbox being downloaded: an io.ReadCloser of its
// bytes. Close it once read: until then its connection stays open. The download also ends when
// the context it was opened with is done.
type ObjectDownload struct {
	// StatusCode is 200, or 206 for a range.
	StatusCode int
	// Header is the answer's header (Content-Length, Content-Range, Content-Type, …).
	Header http.Header

	body   io.ReadCloser
	cancel context.CancelFunc
	once   sync.Once
	closed atomic.Bool
}

// Read reads the object's next bytes; io.EOF at its end.
func (d *ObjectDownload) Read(p []byte) (int, error) {
	n, err := d.body.Read(p)
	if err != nil && err != io.EOF {
		if d.closed.Load() {
			return n, io.EOF
		}
		var timeout *TimeoutError
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.As(err, &timeout) {
			return n, err
		}
		return n, brokenConnection("download")
	}
	return n, err
}

// Bytes reads the rest of the object and closes the download.
func (d *ObjectDownload) Bytes() ([]byte, error) {
	defer d.Close()
	return io.ReadAll(d)
}

// Close stops the download and closes its connection.
func (d *ObjectDownload) Close() error {
	d.closed.Store(true)
	d.once.Do(func() {
		d.body.Close()
		d.cancel()
	})
	return nil
}
