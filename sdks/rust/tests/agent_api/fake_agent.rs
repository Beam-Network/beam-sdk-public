//! A fake local agent on a temporary Unix socket (or a loopback TCP listener): it records each
//! request and answers it with the test's handler, over real HTTP/1.1.

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::task::JoinHandle;

pub const ROOM: &str = "btr_room_abc";
pub const CHANNEL: &str = "btr_channel_chat";
pub const MEMBER: &str = "btr_member_ada";
pub const TOKEN: &str = "beam_app_secret_token_value";

/// The capabilities the fake agent's status lists by default.
pub const EVERYTHING: &[&str] = &[
    "btr.rooms",
    "btr.message.listen",
    "btr.message.history",
    "btr.message.whisper",
    "btr.message.metadata.v1",
    "btr.events.v1",
    "btr.inbox.v1",
    "btr.whisper.history",
    "btr.room.keep",
    "btr.webhook.host",
    "btr.webhook.host.exec",
    "local.api.tokens",
];

/// The agent's status, listing `capabilities`.
pub fn status(capabilities: &[&str]) -> Value {
    json!({
        "ready": true,
        "daemon_version": "1.9.0",
        "protocol_version": 14,
        "protocol_min_version": 4,
        "capabilities": capabilities,
    })
}

/// One request the fake agent received.
#[derive(Debug, Clone)]
pub struct Request {
    pub method: String,
    pub target: String,
    pub path: String,
    pub query: String,
    /// The headers by lowercase name (the last of a repeated name).
    pub headers: BTreeMap<String, String>,
    /// Every header line, names lowercase, in order.
    pub header_list: Vec<(String, String)>,
    pub raw_body: Vec<u8>,
    /// The body as JSON, when there is one.
    pub body: Option<Value>,
}

impl Request {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(String::as_str)
    }

    pub fn headers_named(&self, name: &str) -> Vec<&str> {
        self.header_list
            .iter()
            .filter(|(other, _)| other == name)
            .map(|(_, value)| value.as_str())
            .collect()
    }
}

trait Io: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Io for T {}

/// How the fake agent answers one request: its connection.
pub struct Answer {
    io: Box<dyn Io>,
    /// Bytes read past the request.
    rest: Vec<u8>,
}

impl Answer {
    /// A JSON answer.
    pub async fn reply(&mut self, code: u16, body: Value) {
        self.reply_with(code, body, &[]).await;
    }

    /// A JSON answer with more headers.
    pub async fn reply_with(&mut self, code: u16, body: Value, headers: &[(&str, &str)]) {
        let content = serde_json::to_vec(&body).unwrap();
        let mut all = vec![("content-type", "application/json")];
        all.extend_from_slice(headers);
        self.raw(code, &content, &all).await;
    }

    /// An answer with a length.
    pub async fn raw(&mut self, code: u16, content: &[u8], headers: &[(&str, &str)]) {
        let mut head = format!(
            "HTTP/1.1 {code} X\r\ncontent-length: {}\r\nconnection: close\r\n",
            content.len()
        );
        for (name, value) in headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        head.push_str("\r\n");
        let _ = self.io.write_all(head.as_bytes()).await;
        let _ = self.io.write_all(content).await;
        let _ = self.io.flush().await;
    }

    /// A head whose body runs until the connection closes (a stream).
    pub async fn head(&mut self, code: u16, headers: &[(&str, &str)]) {
        let mut head = format!("HTTP/1.1 {code} X\r\nconnection: close\r\n");
        for (name, value) in headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        head.push_str("\r\n");
        let _ = self.io.write_all(head.as_bytes()).await;
        let _ = self.io.flush().await;
    }

    /// One NDJSON line.
    pub async fn line(&mut self, value: &Value) -> std::io::Result<()> {
        let mut text = serde_json::to_vec(value).unwrap();
        text.push(b'\n');
        self.io.write_all(&text).await?;
        self.io.flush().await
    }

    /// An NDJSON stream of `lines`, ready, with more headers.
    pub async fn ndjson(&mut self, lines: &[Value], headers: &[(&str, &str)]) {
        let mut all = vec![
            ("content-type", "application/x-ndjson"),
            ("beam-stream-ready", "true"),
        ];
        all.extend_from_slice(headers);
        self.head(200, &all).await;
        for line in lines {
            let _ = self.line(line).await;
        }
    }

    /// Writes bytes as they are.
    pub async fn write(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.io.write_all(bytes).await?;
        self.io.flush().await
    }

    /// Reads what the client sends after the request (an upgraded stream); empty at its end.
    pub async fn read(&mut self) -> Vec<u8> {
        if !self.rest.is_empty() {
            return std::mem::take(&mut self.rest);
        }
        let mut buffer = vec![0; 4096];
        match self.io.read(&mut buffer).await {
            Ok(read) => buffer[..read].to_vec(),
            Err(_) => Vec::new(),
        }
    }

    /// Closes the connection without an answer.
    pub fn cut(self) {}
}

type Handler = Arc<
    dyn Fn(Request, Answer) -> Pin<Box<dyn Future<Output = Option<Answer>> + Send>> + Send + Sync,
>;

/// A fake agent: each request goes to the handler; a handler that gives the answer back
/// (`Some(answer)`) gets the default one (the status, else a 404).
pub struct FakeAgent {
    pub socket_path: PathBuf,
    pub port: u16,
    directory: PathBuf,
    requests: Arc<Mutex<Vec<Request>>>,
    tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
    accept: Option<JoinHandle<()>>,
}

static NEXT: AtomicUsize = AtomicUsize::new(0);

impl FakeAgent {
    /// A fake agent on a temporary Unix socket.
    pub async fn start<F, Fut>(handler: F) -> FakeAgent
    where
        F: Fn(Request, Answer) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<Answer>> + Send + 'static,
    {
        Self::listen(handler, false).await
    }

    /// A fake agent on a loopback TCP listener (the app listener).
    pub async fn start_tcp<F, Fut>(handler: F) -> FakeAgent
    where
        F: Fn(Request, Answer) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<Answer>> + Send + 'static,
    {
        Self::listen(handler, true).await
    }

    async fn listen<F, Fut>(handler: F, tcp: bool) -> FakeAgent
    where
        F: Fn(Request, Answer) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Option<Answer>> + Send + 'static,
    {
        let handler: Handler = Arc::new(move |request, answer| Box::pin(handler(request, answer)));
        let directory = std::env::temp_dir().join(format!(
            "beam-agent-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let socket_path = directory.join("agent.sock");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let tasks = Arc::new(Mutex::new(Vec::new()));
        let (accept, port) = if tcp {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let requests = requests.clone();
            let tasks = tasks.clone();
            let accept = tokio::spawn(async move {
                while let Ok((stream, _)) = listener.accept().await {
                    let task =
                        tokio::spawn(serve(Box::new(stream), handler.clone(), requests.clone()));
                    tasks.lock().unwrap().push(task);
                }
            });
            (accept, port)
        } else {
            let listener = tokio::net::UnixListener::bind(&socket_path).unwrap();
            let requests = requests.clone();
            let tasks = tasks.clone();
            let accept = tokio::spawn(async move {
                while let Ok((stream, _)) = listener.accept().await {
                    let task =
                        tokio::spawn(serve(Box::new(stream), handler.clone(), requests.clone()));
                    tasks.lock().unwrap().push(task);
                }
            });
            (accept, 0)
        };
        FakeAgent {
            socket_path,
            port,
            directory,
            requests,
            tasks,
            accept: Some(accept),
        }
    }

    /// The requests received so far.
    pub fn requests(&self) -> Vec<Request> {
        self.requests.lock().unwrap().clone()
    }

    /// Forgets the requests received so far.
    pub fn clear(&self) {
        self.requests.lock().unwrap().clear();
    }

    /// Stops listening and closes every connection.
    pub fn stop(&mut self) {
        if let Some(accept) = self.accept.take() {
            accept.abort();
        }
        for task in self.tasks.lock().unwrap().drain(..) {
            task.abort();
        }
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

impl Drop for FakeAgent {
    fn drop(&mut self) {
        self.stop();
    }
}

async fn serve(mut io: Box<dyn Io>, handler: Handler, requests: Arc<Mutex<Vec<Request>>>) {
    let mut buffer = Vec::new();
    let mut chunk = vec![0; 8192];
    let end = loop {
        if let Some(end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break end;
        }
        match io.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(read) => buffer.extend_from_slice(&chunk[..read]),
        }
    };
    let head = String::from_utf8_lossy(&buffer[..end]).to_string();
    let mut lines = head.split("\r\n");
    let first: Vec<&str> = lines.next().unwrap_or("").splitn(3, ' ').collect();
    let (method, target) = (
        first[0].to_string(),
        first.get(1).unwrap_or(&"").to_string(),
    );
    let mut headers = BTreeMap::new();
    let mut header_list = Vec::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            let name = name.trim().to_ascii_lowercase();
            headers.insert(name.clone(), value.trim().to_string());
            header_list.push((name, value.trim().to_string()));
        }
    }
    let length: usize = headers
        .get("content-length")
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    let mut rest = buffer[end + 4..].to_vec();
    while rest.len() < length {
        match io.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(read) => rest.extend_from_slice(&chunk[..read]),
        }
    }
    let raw_body: Vec<u8> = rest.drain(..length).collect();
    let (path, query) = match target.split_once('?') {
        Some((path, query)) => (path.to_string(), query.to_string()),
        None => (target.clone(), String::new()),
    };
    let request = Request {
        method,
        target,
        path: path.clone(),
        query,
        headers,
        header_list,
        body: if raw_body.is_empty() {
            None
        } else {
            serde_json::from_slice(&raw_body).ok()
        },
        raw_body,
    };
    requests.lock().unwrap().push(request.clone());
    let answer = Answer { io, rest };
    if let Some(mut answer) = handler(request, answer).await {
        if path == "/v1/status" {
            answer.reply(200, status(EVERYTHING)).await;
        } else {
            answer
                .reply(
                    404,
                    json!({"error": {"code": "not_found", "message": "no route"}}),
                )
                .await;
        }
    }
}
