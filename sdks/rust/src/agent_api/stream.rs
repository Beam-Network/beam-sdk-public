//! What a call hands over instead of a JSON answer: an NDJSON stream, an inbox download, and a
//! room stream (the connection switched to the stream's bytes).

use std::collections::VecDeque;
use std::fmt;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use futures_util::Stream;
use http::HeaderMap;
use http_body_util::BodyExt;
use hyper::body::{Body as _, Incoming};
use hyper::upgrade::Upgraded;
use hyper_util::rt::TokioIo;
use serde_json::{Map, Value};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};

use super::error::AgentApiError;
use super::transport::Connection;

/// The longest stream line read (a message carries at most 1 MiB, base64).
const MAX_LINE_BYTES: usize = 32 * 1024 * 1024;

pub(crate) type LineParser<T> = fn(Map<String, Value>) -> Result<T, AgentApiError>;

fn header_flag(headers: &HeaderMap, name: &str) -> bool {
    headers.get(name).and_then(|value| value.to_str().ok()) == Some("true")
}

fn header_text<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

/// One NDJSON stream of the agent: a [`Stream`] of its lines, each read as `T`.
///
/// - [`ready`](Self::ready): the agent registered the subscription before answering
///   (`Beam-Stream-Ready`).
/// - [`retained`](Self::retained): the listen shares the agent's one subscription of the
///   channel (`Beam-Listen-Retained`).
/// - [`history`](Self::history): kept messages come first, then live ones, without gap or
///   duplicate (`Beam-Listen-History`).
/// - [`ended_by_agent`](Self::ended_by_agent): the agent ended the stream without an error (it
///   fell behind, the member lost access, the agent stopped): open it again to go on.
///
/// Dropping the stream, or [`close`](Self::close), closes its connection (and the agent's
/// subscription). A connection that breaks yields a retryable
/// [`AgentApiError::Unavailable`]; a line that does not match the contract an
/// [`AgentApiError::Api`], after which the stream ends. The agent sends no heartbeat: put no
/// read timeout on a stream.
pub struct AgentStream<T> {
    body: Option<Incoming>,
    connection: Option<Connection>,
    headers: HeaderMap,
    parse: LineParser<T>,
    pending: Vec<u8>,
    lines: VecDeque<Vec<u8>>,
    stopped: bool,
    ended_by_agent: bool,
}

impl<T> AgentStream<T> {
    pub(crate) fn new(
        headers: HeaderMap,
        body: Incoming,
        connection: Connection,
        parse: LineParser<T>,
    ) -> Self {
        AgentStream {
            body: Some(body),
            connection: Some(connection),
            headers,
            parse,
            pending: Vec::new(),
            lines: VecDeque::new(),
            stopped: false,
            ended_by_agent: false,
        }
    }

    /// The answer's headers.
    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// The agent registered the subscription before answering (`Beam-Stream-Ready`).
    pub fn ready(&self) -> bool {
        header_flag(&self.headers, "beam-stream-ready")
    }

    /// The listen shares the agent's one subscription of the channel (`Beam-Listen-Retained`).
    pub fn retained(&self) -> bool {
        header_flag(&self.headers, "beam-listen-retained")
    }

    /// Kept messages come first, then live ones (`Beam-Listen-History`).
    pub fn history(&self) -> bool {
        header_flag(&self.headers, "beam-listen-history")
    }

    /// The agent ended the stream without an error: open it again to go on.
    pub fn ended_by_agent(&self) -> bool {
        self.ended_by_agent
    }

    /// Stops the stream and closes its connection.
    pub fn close(&mut self) {
        self.stopped = true;
        self.release();
    }

    fn release(&mut self) {
        self.body = None;
        self.connection = None;
    }

    /// Cuts a chunk into lines; false when the line it continues grows past the limit.
    fn split(&mut self, chunk: &[u8]) -> bool {
        let mut rest = chunk;
        while let Some(end) = rest.iter().position(|byte| *byte == b'\n') {
            self.pending.extend_from_slice(&rest[..end]);
            let line = trimmed_line(std::mem::take(&mut self.pending));
            self.lines.push_back(line);
            rest = &rest[end + 1..];
        }
        self.pending.extend_from_slice(rest);
        self.pending.len() <= MAX_LINE_BYTES
    }

    fn parse_line(&mut self, line: &[u8]) -> Result<T, AgentApiError> {
        let value: Value = match serde_json::from_slice(line) {
            Ok(value) => value,
            Err(_) => {
                self.close();
                return Err(AgentApiError::api(
                    200,
                    "The local agent sent a stream line that is not JSON.",
                ));
            }
        };
        let Value::Object(object) = value else {
            self.close();
            return Err(AgentApiError::api(
                200,
                "The local agent sent a stream line that is not an object.",
            ));
        };
        let parsed = (self.parse)(object);
        if parsed.is_err() {
            self.close();
        }
        parsed
    }
}

fn trimmed_line(mut line: Vec<u8>) -> Vec<u8> {
    while line.last() == Some(&b'\r') {
        line.pop();
    }
    line
}

fn blank(line: &[u8]) -> bool {
    line.iter().all(u8::is_ascii_whitespace)
}

impl<T> Stream for AgentStream<T> {
    type Item = Result<T, AgentApiError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if this.stopped {
                return Poll::Ready(None);
            }
            if let Some(line) = this.lines.pop_front() {
                if blank(&line) {
                    continue;
                }
                return Poll::Ready(Some(this.parse_line(&line)));
            }
            let Some(body) = this.body.as_mut() else {
                return Poll::Ready(None);
            };
            match Pin::new(body).poll_frame(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    this.ended_by_agent = true;
                    this.release();
                    let rest = trimmed_line(std::mem::take(&mut this.pending));
                    if !blank(&rest) {
                        this.lines.push_back(rest);
                    }
                }
                Poll::Ready(Some(Err(_))) => {
                    this.close();
                    return Poll::Ready(Some(Err(AgentApiError::broken(
                        "The connection to the local Beam agent broke during the stream.",
                    ))));
                }
                Poll::Ready(Some(Ok(frame))) => {
                    if let Ok(data) = frame.into_data() {
                        if !this.split(&data) {
                            this.close();
                            return Poll::Ready(Some(Err(AgentApiError::api(
                                200,
                                "The local agent sent a stream line over 32 MiB.",
                            ))));
                        }
                    }
                }
            }
        }
    }
}

impl<T> fmt::Debug for AgentStream<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AgentStream")
            .field("ready", &self.ready())
            .field("open", &self.body.is_some())
            .field("ended_by_agent", &self.ended_by_agent)
            .finish()
    }
}

/// An object of the agent's inbox being downloaded: read it with [`bytes`](Self::bytes), chunk
/// by chunk with [`chunk`](Self::chunk), or as a [`Stream`]. Until it is read or dropped its
/// connection stays open.
pub struct ObjectDownload {
    status: u16,
    headers: HeaderMap,
    body: Option<Incoming>,
    connection: Option<Connection>,
}

impl ObjectDownload {
    pub(crate) fn new(
        status: u16,
        headers: HeaderMap,
        body: Incoming,
        connection: Connection,
    ) -> Self {
        ObjectDownload {
            status,
            headers,
            body: Some(body),
            connection: Some(connection),
        }
    }

    /// The answer's status: 200, or 206 for a range.
    pub fn status(&self) -> u16 {
        self.status
    }

    /// The answer's headers (`content-type`, `content-range`, …).
    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// One header of the answer, when it is text.
    pub fn header(&self, name: &str) -> Option<&str> {
        header_text(&self.headers, name)
    }

    /// The next bytes of the object; None at its end.
    pub async fn chunk(&mut self) -> Result<Option<Bytes>, AgentApiError> {
        loop {
            let Some(body) = self.body.as_mut() else {
                return Ok(None);
            };
            match body.frame().await {
                None => {
                    self.body = None;
                    self.connection = None;
                    return Ok(None);
                }
                Some(Err(_)) => {
                    self.body = None;
                    self.connection = None;
                    return Err(download_broken());
                }
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data() {
                        return Ok(Some(data));
                    }
                }
            }
        }
    }

    /// The whole object (or range).
    pub async fn bytes(mut self) -> Result<Vec<u8>, AgentApiError> {
        let mut out = Vec::new();
        while let Some(chunk) = self.chunk().await? {
            out.extend_from_slice(&chunk);
        }
        Ok(out)
    }
}

fn download_broken() -> AgentApiError {
    AgentApiError::broken("The connection to the local Beam agent broke during the download.")
}

impl Stream for ObjectDownload {
    type Item = Result<Bytes, AgentApiError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            let Some(body) = this.body.as_mut() else {
                return Poll::Ready(None);
            };
            match Pin::new(body).poll_frame(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    this.body = None;
                    this.connection = None;
                    return Poll::Ready(None);
                }
                Poll::Ready(Some(Err(_))) => {
                    this.body = None;
                    this.connection = None;
                    return Poll::Ready(Some(Err(download_broken())));
                }
                Poll::Ready(Some(Ok(frame))) => {
                    if let Ok(data) = frame.into_data() {
                        return Poll::Ready(Some(Ok(data)));
                    }
                }
            }
        }
    }
}

impl fmt::Debug for ObjectDownload {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ObjectDownload")
            .field("status", &self.status)
            .field("open", &self.body.is_some())
            .finish()
    }
}

/// A room stream or a port connection: the agent's connection, switched to the stream's bytes
/// (`beam-room-stream/1`). It is a tokio [`AsyncRead`] and [`AsyncWrite`].
///
/// - Reading returns the stream's bytes, then end of stream once the other side ended it.
/// - [`close_write`](Self::close_write) sends end of stream (the other side reads its end) and
///   keeps reading.
/// - Dropping it cuts the stream.
///
/// [`stream_id`](Self::stream_id), [`member_id`](Self::member_id) (the other member),
/// [`channel_id`](Self::channel_id) (the stream channel whose MLS group keys the link),
/// [`lane`](Self::lane) and [`carrier`](Self::carrier) (`peer-stream/v1` or
/// `relay-stream/v1`) come from the agent's answer.
pub struct RoomStream {
    io: TokioIo<Upgraded>,
    headers: HeaderMap,
    _connection: Connection,
}

impl RoomStream {
    pub(crate) fn new(io: Upgraded, headers: HeaderMap, connection: Connection) -> Self {
        RoomStream {
            io: TokioIo::new(io),
            headers,
            _connection: connection,
        }
    }

    /// The headers of the agent's `101 Switching Protocols`.
    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// `Beam-Stream-Id`.
    pub fn stream_id(&self) -> Option<&str> {
        header_text(&self.headers, "beam-stream-id")
    }

    /// `Beam-Stream-Member`: the other member.
    pub fn member_id(&self) -> Option<&str> {
        header_text(&self.headers, "beam-stream-member")
    }

    /// `Beam-Stream-Channel`: the stream channel whose MLS group keys the link.
    pub fn channel_id(&self) -> Option<&str> {
        header_text(&self.headers, "beam-stream-channel")
    }

    /// `Beam-Stream-Lane`.
    pub fn lane(&self) -> Option<&str> {
        header_text(&self.headers, "beam-stream-lane")
    }

    /// `Beam-Stream-Carrier`: `peer-stream/v1` or `relay-stream/v1`.
    pub fn carrier(&self) -> Option<&str> {
        header_text(&self.headers, "beam-stream-carrier")
    }

    /// Sends end of stream: the other side reads its end; this side keeps reading.
    pub async fn close_write(&mut self) -> io::Result<()> {
        self.io.shutdown().await
    }
}

impl AsyncRead for RoomStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().io).poll_read(cx, buf)
    }
}

impl AsyncWrite for RoomStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().io).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().io).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().io).poll_shutdown(cx)
    }
}

impl fmt::Debug for RoomStream {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RoomStream")
            .field("stream_id", &self.stream_id())
            .field("member_id", &self.member_id())
            .field("lane", &self.lane())
            .field("carrier", &self.carrier())
            .finish()
    }
}
