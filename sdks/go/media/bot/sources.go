package bot

// Brick sources: media files, HTTP URLs, HLS and RTMP decoded to PCM by an ffmpeg subprocess
// (no cgo binding), with seek. Pause is the player's (the source is simply not read).
//
// Security: a URL that a command names makes the bot's host fetch it (server-side request
// forgery). Commands are signed by the customer's backend, and HostPolicy (PlayerCommandOptions
// .Hosts) refuses private, loopback and link-local addresses by default and can allow or deny
// hosts. ffmpeg follows HTTP redirects and fetches HLS segments itself: those are not checked
// again, so run bots on a network where internal services are not reachable, or allow only
// hosts you trust.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os/exec"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Source kinds.
const (
	SourceFile = "file"
	SourceURL  = "url"
	SourceHLS  = "hls"
	SourceRTMP = "rtmp"
)

// MediaSource is a media input decoded by ffmpeg.
type MediaSource struct {
	// Input is a file path, an http(s) URL, an HLS playlist URL (.m3u8) or an rtmp(s) URL.
	Input string
	// Kind is file, url, hls or rtmp (default: DetectSourceKind(Input)).
	Kind string
	// Seek starts this far into the input (files, URLs and VOD HLS).
	Seek time.Duration
	// FFmpeg is the ffmpeg binary (default "ffmpeg"; setting BEAM_BOT_FFMPEG).
	FFmpeg string
	// Title is shown in player state.
	Title string
}

// DetectSourceKind guesses the kind of an input: rtmp(s) URLs, .m3u8 URLs (HLS), other
// http(s) URLs, else a file.
func DetectSourceKind(input string) string {
	parsed, err := url.Parse(input)
	if err != nil || parsed.Scheme == "" || len(parsed.Scheme) == 1 { // C:\… on Windows
		return SourceFile
	}
	switch strings.ToLower(parsed.Scheme) {
	case "rtmp", "rtmps":
		return SourceRTMP
	case "http", "https":
		if strings.EqualFold(path.Ext(parsed.Path), ".m3u8") {
			return SourceHLS
		}
		return SourceURL
	case "file":
		return SourceFile
	}
	return SourceURL
}

// ffmpegArgs are the arguments decoding source to interleaved s16le PCM on stdout. Network
// protocols are limited to what the kind needs.
func (source MediaSource) ffmpegArgs(sampleRate, channels int) ([]string, error) {
	kind := source.Kind
	if kind == "" {
		kind = DetectSourceKind(source.Input)
	}
	input := source.Input
	args := []string{"-nostdin", "-hide_banner", "-loglevel", "error"}
	switch kind {
	case SourceFile:
		input = strings.TrimPrefix(input, "file://")
		args = append(args, "-protocol_whitelist", "file")
	case SourceURL:
		args = append(args, "-protocol_whitelist", "http,https,tcp,tls,crypto", "-reconnect", "1", "-reconnect_streamed", "1",
			"-reconnect_delay_max", "5")
	case SourceHLS:
		args = append(args, "-protocol_whitelist", "http,https,tcp,tls,crypto,hls")
	case SourceRTMP:
		args = append(args, "-protocol_whitelist", "rtmp,rtmps,tcp,tls", "-fflags", "nobuffer")
	default:
		return nil, fmt.Errorf("bot: unknown source kind %q", kind)
	}
	if source.Seek > 0 {
		if kind == SourceRTMP {
			return nil, errors.New("bot: a live RTMP source cannot seek")
		}
		args = append(args, "-ss", strconv.FormatFloat(source.Seek.Seconds(), 'f', 3, 64))
	}
	args = append(args, "-i", input, "-vn", "-f", "s16le", "-acodec", "pcm_s16le",
		"-ac", strconv.Itoa(channels), "-ar", strconv.Itoa(sampleRate), "pipe:1")
	return args, nil
}

// FFmpegStream is a running ffmpeg decoding a MediaSource to PCM; it implements PCMSource.
type FFmpegStream struct {
	source               MediaSource
	sampleRate, channels int

	mu       sync.Mutex
	cmd      *exec.Cmd
	reader   *bufio.Reader
	stderr   *bytes.Buffer
	position time.Duration // decoded so far, from the start of the input
	odd      []byte
	closed   bool
}

// OpenSource starts ffmpeg on source, producing interleaved PCM at sampleRate and channels.
func OpenSource(ctx context.Context, source MediaSource, sampleRate, channels int) (*FFmpegStream, error) {
	stream := &FFmpegStream{source: source, sampleRate: sampleRate, channels: channels}
	if err := stream.start(ctx, source.Seek); err != nil {
		return nil, err
	}
	return stream, nil
}

func (stream *FFmpegStream) start(ctx context.Context, seek time.Duration) error {
	source := stream.source
	source.Seek = seek
	args, err := source.ffmpegArgs(stream.sampleRate, stream.channels)
	if err != nil {
		return err
	}
	program := source.FFmpeg
	if program == "" {
		program = "ffmpeg"
	}
	cmd := exec.CommandContext(ctx, program, args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	stderr := &bytes.Buffer{}
	cmd.Stderr = &limitedWriter{buffer: stderr, limit: 4096}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("bot: cannot start ffmpeg: %w", err)
	}
	stream.cmd, stream.reader, stream.stderr, stream.position, stream.odd = cmd, bufio.NewReaderSize(stdout, 64<<10), stderr, seek, nil
	return nil
}

// Read fills samples with decoded PCM; io.EOF at the end of the input.
func (stream *FFmpegStream) Read(samples []int16) (int, error) {
	stream.mu.Lock()
	defer stream.mu.Unlock()
	if stream.closed {
		return 0, io.EOF
	}
	raw := make([]byte, len(samples)*2)
	copy(raw, stream.odd)
	n, err := stream.reader.Read(raw[len(stream.odd):])
	n += len(stream.odd)
	whole := n / (2 * stream.channels) * stream.channels // whole frames only
	stream.odd = append([]byte{}, raw[whole*2:n]...)
	for i := range whole {
		samples[i] = int16(binary.LittleEndian.Uint16(raw[2*i:]))
	}
	stream.position += time.Duration(whole/stream.channels) * time.Second / time.Duration(stream.sampleRate)
	if errors.Is(err, io.EOF) {
		if waitErr := stream.cmd.Wait(); waitErr != nil && stream.stderr.Len() > 0 {
			return whole, fmt.Errorf("bot: ffmpeg: %s", strings.TrimSpace(stream.stderr.String()))
		}
		return whole, io.EOF
	}
	return whole, err
}

// Position is how far into the input the stream has decoded.
func (stream *FFmpegStream) Position() time.Duration {
	stream.mu.Lock()
	defer stream.mu.Unlock()
	return stream.position
}

// Seek restarts decoding at position (not for RTMP).
func (stream *FFmpegStream) Seek(ctx context.Context, position time.Duration) error {
	stream.mu.Lock()
	defer stream.mu.Unlock()
	stream.stopLocked()
	return stream.start(ctx, position)
}

// Close stops ffmpeg.
func (stream *FFmpegStream) Close() error {
	stream.mu.Lock()
	defer stream.mu.Unlock()
	stream.closed = true
	stream.stopLocked()
	return nil
}

func (stream *FFmpegStream) stopLocked() {
	if stream.cmd != nil && stream.cmd.Process != nil {
		_ = stream.cmd.Process.Kill()
		_ = stream.cmd.Wait()
	}
}

// HostPolicy decides which hosts a URL source may reach.
type HostPolicy struct {
	// Allow, when not empty, lists the only hosts allowed; an entry matches the host and its
	// subdomains ("example.com" allows "cdn.example.com").
	Allow []string
	// Deny lists refused hosts (same matching), checked first.
	Deny []string
	// AllowPrivate lets URLs reach loopback, private (RFC 1918, fc00::/7), shared (100.64/10),
	// link-local and unspecified addresses; refused by default.
	AllowPrivate bool
	// LookupIP resolves host names (default net.DefaultResolver).
	LookupIP func(ctx context.Context, host string) ([]net.IP, error)
}

// HostPolicyFromSettings reads BEAM_BOT_SOURCE_ALLOW_HOSTS and BEAM_BOT_SOURCE_DENY_HOSTS
// (comma-separated) and BEAM_BOT_SOURCE_ALLOW_PRIVATE (true to allow private addresses).
func HostPolicyFromSettings(settings Settings) HostPolicy {
	return HostPolicy{Allow: settings.List("BEAM_BOT_SOURCE_ALLOW_HOSTS"), Deny: settings.List("BEAM_BOT_SOURCE_DENY_HOSTS"),
		AllowPrivate: settings.Get("BEAM_BOT_SOURCE_ALLOW_PRIVATE", "") == "true"}
}

func hostMatches(host string, entries []string) bool {
	for _, entry := range entries {
		entry = strings.ToLower(strings.TrimPrefix(strings.TrimSpace(entry), "."))
		if entry != "" && (host == entry || strings.HasSuffix(host, "."+entry)) {
			return true
		}
	}
	return false
}

var sharedAddressSpace = &net.IPNet{IP: net.IPv4(100, 64, 0, 0), Mask: net.CIDRMask(10, 32)}

func privateIP(ip net.IP) bool {
	return ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified() ||
		ip.IsInterfaceLocalMulticast() || sharedAddressSpace.Contains(ip)
}

// Check refuses a URL whose host the policy does not allow (resolving it to check addresses).
func (policy HostPolicy) Check(ctx context.Context, input string) error {
	parsed, err := url.Parse(input)
	if err != nil || parsed.Hostname() == "" {
		return errors.New("bot: the source URL has no host")
	}
	host := strings.ToLower(strings.TrimSuffix(parsed.Hostname(), "."))
	if hostMatches(host, policy.Deny) {
		return fmt.Errorf("bot: host %s is denied", host)
	}
	if len(policy.Allow) > 0 && !hostMatches(host, policy.Allow) {
		return fmt.Errorf("bot: host %s is not allowed", host)
	}
	if policy.AllowPrivate {
		return nil
	}
	ips := []net.IP{net.ParseIP(host)}
	if ips[0] == nil {
		lookup := policy.LookupIP
		if lookup == nil {
			lookup = func(ctx context.Context, host string) ([]net.IP, error) {
				return net.DefaultResolver.LookupIP(ctx, "ip", host)
			}
		}
		if ips, err = lookup(ctx, host); err != nil {
			return fmt.Errorf("bot: cannot resolve %s: %w", host, err)
		}
	}
	for _, ip := range ips {
		if privateIP(ip) {
			return fmt.Errorf("bot: host %s resolves to a private address", host)
		}
	}
	return nil
}

// MediaItem is a player item that opens source with ffmpeg in the player's format.
func MediaItem(id string, source MediaSource) Item {
	title := source.Title
	if title == "" {
		title = source.Input
	}
	return Item{ID: id, Title: title, Open: func(ctx context.Context, sampleRate, channels int) (PCMSource, error) {
		return OpenSource(ctx, source, sampleRate, channels)
	}}
}

type limitedWriter struct {
	buffer *bytes.Buffer
	limit  int
}

func (writer *limitedWriter) Write(data []byte) (int, error) {
	if room := writer.limit - writer.buffer.Len(); room > 0 {
		writer.buffer.Write(data[:min(room, len(data))])
	}
	return len(data), nil
}
