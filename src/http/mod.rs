use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub(crate) struct SearchRequest {
    pub(crate) query: String,
    #[serde(default)]
    pub(crate) mode: Option<String>,
    #[serde(default)]
    pub(crate) limit: Option<usize>,
    #[serde(default)]
    pub(crate) source: Option<String>,
}

use super::app::report_error;
use super::generation::{
    ActiveGeneration, IndexGeneration, LifecycleAction, PageQuery, SearchMode, read_pointer,
};
use super::observability::metrics::{self, Role};
use super::observability::{Events, start_exporter};
use super::storage::{new_run_id, sha256_hex};
use crate::cli::{Cli, Operation};
use crate::error::Error;
use chrono::Utc;
use serde_json::{Value, json};
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{
    Arc, Mutex,
    mpsc::{self, Receiver, SyncSender},
};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const SERVE_ACTIVE_WORKERS: usize = 1;
const SERVE_REQUEST_QUEUE_CAPACITY: usize = 1;
/// Connections being read, answered or written at once. Each has its own thread.
const SERVE_MAX_CONNECTIONS: usize = 64;
const SERVE_RESPONSE_WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const SERVE_OVERLOAD_REQUEST_READ_TIMEOUT: Duration = Duration::from_millis(250);

pub(crate) fn run_serve(cli: &Cli) -> i32 {
    let Operation::Serve { bind, access_log } = &cli.operation else {
        unreachable!("serve operation required")
    };
    let address = match bind.parse::<SocketAddr>() {
        Ok(address) => address,
        Err(error) => {
            let error = Error::invalid(format!("invalid bind address {bind:?}: {error}"));
            report_error(cli, &error);
            return error.exit_code;
        }
    };
    let listener = match TcpListener::bind(address) {
        Ok(listener) => listener,
        Err(error) => {
            let error = Error::storage(format!("bind {bind}: {error}"));
            report_error(cli, &error);
            return error.exit_code;
        }
    };
    let access = match access_log {
        Some(path) => match OpenOptions::new().create(true).append(true).open(path) {
            Ok(file) => Some(Arc::new(Mutex::new(Some(file)))),
            Err(error) => {
                let error = Error::storage(format!("open access log {}: {error}", path.display()));
                report_error(cli, &error);
                return error.exit_code;
            }
        },
        None => None,
    };
    // Held for the life of the process; the serve loop below never returns normally.
    let _metrics = match start_exporter(cli.metrics_bind.as_deref(), Role::Serve) {
        Ok(exporter) => exporter,
        Err(error) => {
            report_error(cli, &error);
            return error.exit_code;
        }
    };
    // The accept loop below never returns; SIGTERM/SIGINT end the process from this thread.
    if let Err(error) = crate::shutdown::exit_when_requested() {
        let error = Error::storage(format!("start shutdown handler: {error}"));
        report_error(cli, &error);
        return error.exit_code;
    }
    let run_id = new_run_id();
    let mut events = match Events::open(&cli.data_dir, &run_id, "serve") {
        Ok(events) => events,
        Err(error) => {
            report_error(cli, &error);
            return error.exit_code;
        }
    };
    let ready = IndexGeneration::at(&cli.data_dir)
        .lifecycle(LifecycleAction::Recover)
        .is_ok();
    let state = Arc::new(ServingState {
        data_dir: cli.data_dir.clone(),
        active_generation: Mutex::new(None),
    });
    events.emit(
        "serve.started",
        "success",
        json!({"bind": bind, "ready": ready, "data_dir": cli.data_dir}),
    );
    let bound = listener
        .local_addr()
        .map(|address| address.to_string())
        .unwrap_or_else(|_| bind.clone());
    println!("scout serve listening on http://{bound}");
    let worker_state = state.clone();
    let queue = match RequestQueue::start(move |request| worker_state.answer(request)) {
        Ok(queue) => queue,
        Err(error) => {
            let error = Error::storage(format!("start HTTP worker: {error}"));
            report_error(cli, &error);
            return error.exit_code;
        }
    };
    // Every connection thread holds a clone, so the count is right however a thread ends.
    let connections = Arc::new(());
    for incoming in listener.incoming() {
        let Ok(mut stream) = incoming else { continue };
        if Arc::strong_count(&connections) > SERVE_MAX_CONNECTIONS {
            // Consume a complete, promptly delivered request before closing the socket.
            // This keeps TCP from resetting a client that is still sending its small body.
            let _ =
                read_http_request_with_timeout(&mut stream, SERVE_OVERLOAD_REQUEST_READ_TIMEOUT);
            reject_overloaded(stream, "UNKNOWN", "-", &state.data_dir, access.clone());
            continue;
        }
        let connection = connections.clone();
        let (state, queue, access) = (state.clone(), queue.clone(), access.clone());
        // Without a thread for it, the connection is closed.
        let _ = thread::Builder::new()
            .name("scout-http-connection".into())
            .spawn(move || {
                let _connection = connection;
                handle_http_connection(stream, &state, &queue, access);
            });
    }
    0
}

struct HttpRequest {
    method: String,
    target: String,
    body: Vec<u8>,
}

impl HttpRequest {
    fn path(&self) -> &str {
        self.target.split('?').next().unwrap_or(&self.target)
    }

    /// Health checks say whether the process works, not whether it has capacity left.
    fn is_health_check(&self) -> bool {
        self.method == "GET" && matches!(self.path(), "/v1/healthz" | "/v1/readyz")
    }
}

/// The one worker that answers requests, and the bounded queue in front of it. It never touches a
/// socket, so a client that sends or reads slowly cannot hold it up.
#[derive(Clone)]
struct RequestQueue {
    requests: SyncSender<QueuedRequest>,
    worker: Arc<JoinHandle<()>>,
}

struct QueuedRequest {
    request: Arc<HttpRequest>,
    answer: mpsc::Sender<Result<Value, Error>>,
}

impl RequestQueue {
    fn start(
        answer: impl Fn(&HttpRequest) -> Result<Value, Error> + Send + 'static,
    ) -> io::Result<Self> {
        let (requests, queued) = mpsc::sync_channel::<QueuedRequest>(SERVE_REQUEST_QUEUE_CAPACITY);
        let worker = thread::Builder::new()
            .name("scout-http-worker-0".into())
            .spawn(move || {
                for next in queued {
                    let _ = next.answer.send(answer(&next.request));
                }
            })?;
        Ok(Self {
            requests,
            worker: Arc::new(worker),
        })
    }

    /// `None` when the worker and the queue are taken.
    fn submit(&self, request: &Arc<HttpRequest>) -> Option<Receiver<Result<Value, Error>>> {
        let (answer, answered) = mpsc::channel();
        let queued = QueuedRequest {
            request: request.clone(),
            answer,
        };
        self.requests.try_send(queued).ok().map(|()| answered)
    }
}

fn reject_overloaded(
    mut stream: TcpStream,
    method: &str,
    target: &str,
    data_dir: &std::path::Path,
    access_log: Option<Arc<Mutex<Option<File>>>>,
) {
    let peer = stream.peer_addr().ok();
    let request_id = new_run_id();
    let error = Error {
        code: "overloaded".into(),
        message: "serving capacity reached; retry later".into(),
        exit_code: 1,
    };
    let body =
        serde_json::to_vec(&error_envelope(&error, &request_id)).unwrap_or_else(|_| b"{}".to_vec());
    let _ = write_http_response(&mut stream, 503, &body, Duration::from_secs(1));
    metrics::HTTP_REQUESTS.inc(&["overloaded", "503"]);
    write_access_log(access_log, peer, method, target, 503, body.len());
    if let Ok(mut events) = Events::open(data_dir, &request_id, "serve") {
        events.emit(
            "serve.request_rejected",
            "failure",
            json!({
                "request_id": request_id,
                "reason": "capacity_reached",
                "status": 503,
                "active_workers": SERVE_ACTIVE_WORKERS,
                "queued_connections": SERVE_REQUEST_QUEUE_CAPACITY,
            }),
        );
    }
}

struct ServingState {
    data_dir: std::path::PathBuf,
    active_generation: Mutex<Option<CachedGeneration>>,
}

struct CachedGeneration {
    generation_id: String,
    manifest_sha256: String,
    generation: Arc<ActiveGeneration>,
}

impl ServingState {
    fn answer(&self, request: &HttpRequest) -> Result<Value, Error> {
        match (request.method.as_str(), request.path()) {
            ("GET", "/v1/healthz") => Ok(json!({"status": "ok"})),
            ("GET", "/v1/readyz") => ready_response(self),
            ("GET", "/v1/generation") => generation_response(self),
            ("POST", "/v1/search") => search_response(self, &request.body),
            _ => Err(Error {
                code: "not_found".into(),
                message: "route not found".into(),
                exit_code: 1,
            }),
        }
    }

    fn active_generation(&self) -> Result<Arc<ActiveGeneration>, Error> {
        let pointer = read_pointer(&self.data_dir, "CURRENT").ok().flatten();
        let mut cached = self
            .active_generation
            .lock()
            .map_err(|_| Error::storage("serving Generation lock poisoned"))?;
        if let (Some(pointer), Some(cached)) = (pointer.as_ref(), cached.as_ref())
            && pointer.generation_id == cached.generation_id
            && pointer.manifest_sha256 == cached.manifest_sha256
        {
            return Ok(cached.generation.clone());
        }

        let generation = Arc::new(IndexGeneration::at(&self.data_dir).open_active()?);
        if let Err(error) = crate::corpus::near_dup::publish_snapshot_gauges(
            &self.data_dir,
            &generation.info().corpus_snapshot_id,
        ) {
            eprintln!(
                "scout serve: Corpus duplicate gauges unavailable: {}",
                error.message
            );
        }
        let info = generation.info();
        *cached = Some(CachedGeneration {
            generation_id: info.generation_id,
            manifest_sha256: info.manifest_sha256,
            generation: generation.clone(),
        });
        Ok(generation)
    }
}

fn handle_http_connection(
    mut stream: TcpStream,
    state: &ServingState,
    queue: &RequestQueue,
    access_log: Option<Arc<Mutex<Option<File>>>>,
) {
    let peer = stream.peer_addr().ok();
    let request = match read_http_request(&mut stream) {
        Ok((method, target, body)) => Arc::new(HttpRequest {
            method,
            target,
            body,
        }),
        Err(_) => return,
    };
    let HttpRequest {
        method,
        target,
        body,
    } = request.as_ref();
    let path = request.path();
    let result = if request.is_health_check() {
        if queue.worker.is_finished() {
            // The worker only ends by a panic. Nothing but a restart brings it back.
            Err(Error::not_ready("the HTTP worker has stopped"))
        } else {
            state.answer(&request)
        }
    } else {
        let Some(answered) = queue.submit(&request) else {
            reject_overloaded(stream, method, target, &state.data_dir, access_log);
            return;
        };
        match answered.recv() {
            Ok(result) => result,
            Err(_) => return,
        }
    };
    let request_id = new_run_id();
    let (status, response_body) = match result {
        Ok(value) => (200, value),
        Err(error) => (
            http_status(&error.code),
            error_envelope(&error, &request_id),
        ),
    };
    let body_bytes = serde_json::to_vec(&response_body).unwrap_or_else(|_| b"{}".to_vec());
    let _ = write_http_response(
        &mut stream,
        status,
        &body_bytes,
        SERVE_RESPONSE_WRITE_TIMEOUT,
    );
    metrics::HTTP_REQUESTS.inc(&[route_label(method, path), &status.to_string()]);
    write_access_log(access_log, peer, method, target, status, body_bytes.len());
    if let Ok(mut events) = Events::open(&state.data_dir, &request_id, "serve") {
        let event = if path == "/v1/search" {
            "search.completed"
        } else {
            "http.completed"
        };
        events.emit(
            event,
            if status < 400 { "success" } else { "failure" },
            json!({
                "request_id": request_id,
                "method": method,
                "path": path,
                "status": status,
                "query_hash": if path == "/v1/search" { search_query_hash(body) } else { Value::Null },
                "query_length": if path == "/v1/search" { search_query_length(body) } else { 0 },
            }),
        );
    }
}

/// A bounded route label: unknown paths all count as `other`, never as their own series.
fn route_label(method: &str, path: &str) -> &'static str {
    match (method, path) {
        ("GET", "/v1/healthz") => "healthz",
        ("GET", "/v1/readyz") => "readyz",
        ("GET", "/v1/generation") => "generation",
        ("POST", "/v1/search") => "search",
        _ => "other",
    }
}

fn ready_response(state: &ServingState) -> Result<Value, Error> {
    let generation = state.active_generation()?;
    let info = generation.info();
    Ok(json!({"status": "ready", "generation_id": info.generation_id}))
}

fn generation_response(state: &ServingState) -> Result<Value, Error> {
    let generation = state.active_generation()?;
    let info = generation.info();
    Ok(json!({
        "status": "ready",
        "generation_id": info.generation_id,
        "manifest_sha256": info.manifest_sha256,
        "corpus_snapshot_id": info.corpus_snapshot_id,
        "page_count": info.page_count,
        "passage_count": info.passage_count,
        "keyword_count": info.keyword_count,
        "semantic_count": info.semantic_count,
    }))
}

fn search_response(state: &ServingState, body: &[u8]) -> Result<Value, Error> {
    let request: SearchRequest = serde_json::from_slice(body).map_err(|_| Error {
        code: "invalid_request".into(),
        message: "request body must be valid JSON".into(),
        exit_code: 2,
    })?;
    let query = request.query.trim();
    if query.is_empty() || query.chars().count() > 10_000 {
        return Err(Error {
            code: "invalid_request".into(),
            message: "query must be nonempty and at most 10000 characters".into(),
            exit_code: 2,
        });
    }
    let mode = request.mode.as_deref().unwrap_or("hybrid");
    let mode = SearchMode::parse(mode).map_err(|_| Error {
        code: "invalid_request".into(),
        message: "mode must be keyword, semantic, or hybrid".into(),
        exit_code: 2,
    })?;
    let limit = request.limit.unwrap_or(10);
    if !(1..=100).contains(&limit) {
        return Err(Error {
            code: "invalid_request".into(),
            message: "limit must be between 1 and 100".into(),
            exit_code: 2,
        });
    }
    let generation = state.active_generation()?;
    let started = Instant::now();
    let results = generation.search(PageQuery {
        query,
        mode,
        source: request.source.as_deref(),
        limit: Some(limit),
    });
    let mode_label = mode.as_str();
    metrics::SEARCH_DURATION.observe(&[mode_label], started.elapsed());
    metrics::SEARCH_REQUESTS.inc(&[mode_label, if results.is_ok() { "ok" } else { "error" }]);
    let results = results?;
    let info = results.generation;
    Ok(json!({
        "schema_version": "scout.search.v1",
        "generation": {
            "id": info.generation_id,
            "corpus_snapshot_id": info.corpus_snapshot_id,
            "manifest_sha256": info.manifest_sha256,
        },
        "generation_id": info.generation_id,
        "mode": results.mode.as_str(),
        "results": results.pages,
    }))
}

fn error_envelope(error: &Error, request_id: &str) -> Value {
    json!({"error": {"code": error.code, "message": error.message, "request_id": request_id}})
}

fn http_status(code: &str) -> u16 {
    match code {
        "invalid_request" => 400,
        "not_found" => 404,
        "not_ready" => 503,
        "overloaded" => 503,
        "conflict" => 409,
        "integrity_error" => 503,
        _ => 500,
    }
}

pub(crate) fn read_http_request(
    stream: &mut TcpStream,
) -> Result<(String, String, Vec<u8>), Error> {
    read_http_request_with_timeout(stream, Duration::from_secs(5))
}

fn read_http_request_with_timeout(
    stream: &mut TcpStream,
    timeout: Duration,
) -> Result<(String, String, Vec<u8>), Error> {
    let deadline = std::time::Instant::now() + timeout;
    let mut bytes = Vec::new();
    let mut header_end = None;
    let mut chunk = [0_u8; 8192];
    while header_end.is_none() && bytes.len() < 1_048_576 {
        let count = read_request_chunk(stream, &mut chunk, deadline)
            .map_err(|e| Error::fetch(e.to_string()))?;
        if count == 0 {
            break;
        }
        bytes.extend_from_slice(&chunk[..count]);
        header_end = bytes
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .map(|index| index + 4);
    }
    let header_end = header_end.ok_or_else(|| Error::invalid("malformed HTTP request"))?;
    let header = String::from_utf8(bytes[..header_end].to_vec())
        .map_err(|_| Error::invalid("HTTP headers must be UTF-8"))?;
    let mut lines = header.split("\r\n");
    let request_line = lines
        .next()
        .ok_or_else(|| Error::invalid("missing HTTP request line"))?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let target = parts.next().unwrap_or_default().to_string();
    let content_length = lines
        .find_map(|line| {
            line.split_once(':').and_then(|(name, value)| {
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().ok())
                    .flatten()
            })
        })
        .unwrap_or(0);
    if content_length > 1_048_576 {
        return Err(Error::invalid("request body too large"));
    }
    while bytes.len() < header_end + content_length {
        let count = read_request_chunk(stream, &mut chunk, deadline)
            .map_err(|e| Error::fetch(e.to_string()))?;
        if count == 0 {
            break;
        }
        bytes.extend_from_slice(&chunk[..count]);
    }
    if bytes.len() < header_end + content_length {
        return Err(Error::invalid("truncated HTTP request"));
    }
    Ok((
        method,
        target,
        bytes[header_end..header_end + content_length].to_vec(),
    ))
}

fn read_request_chunk(
    stream: &mut TcpStream,
    chunk: &mut [u8],
    deadline: std::time::Instant,
) -> io::Result<usize> {
    let remaining = deadline.saturating_duration_since(std::time::Instant::now());
    if remaining.is_zero() {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "HTTP request deadline exceeded",
        ));
    }
    stream.set_read_timeout(Some(remaining))?;
    stream.read(chunk)
}

/// Write the whole response within `timeout`, however slowly the client reads it.
fn write_http_response(
    stream: &mut TcpStream,
    status: u16,
    body: &[u8],
    timeout: Duration,
) -> io::Result<()> {
    let deadline = Instant::now() + timeout;
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        404 => "Not Found",
        503 => "Service Unavailable",
        _ => "Internal Server Error",
    };
    let mut response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    response.extend_from_slice(body);
    let mut pending = response.as_slice();
    while !pending.is_empty() {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "HTTP response deadline exceeded",
            ));
        }
        stream.set_write_timeout(Some(remaining))?;
        match stream.write(pending) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(written) => pending = &pending[written..],
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

fn write_access_log(
    access_log: Option<Arc<Mutex<Option<File>>>>,
    peer: Option<SocketAddr>,
    method: &str,
    target: &str,
    status: u16,
    bytes: usize,
) {
    let Some(access_log) = access_log else {
        return;
    };
    let Ok(mut guard) = access_log.lock() else {
        return;
    };
    let Some(file) = guard.as_mut() else {
        return;
    };
    let timestamp = Utc::now().format("%d/%b/%Y:%H:%M:%S %z");
    let peer = peer
        .map(|peer| peer.ip().to_string())
        .unwrap_or_else(|| "-".into());
    let _ = writeln!(
        file,
        "{peer} - - [{timestamp}] \"{method} {target} HTTP/1.1\" {status} {bytes} \"-\" \"-\""
    );
    let _ = file.flush();
}

fn search_query_hash(body: &[u8]) -> Value {
    serde_json::from_slice::<SearchRequest>(body)
        .ok()
        .map(|request| Value::String(sha256_hex(request.query.as_bytes())))
        .unwrap_or(Value::Null)
}

fn search_query_length(body: &[u8]) -> usize {
    serde_json::from_slice::<SearchRequest>(body)
        .map(|request| request.query.chars().count())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// More than the socket buffers of both ends can take.
    const LARGE_RESPONSE_BYTES: usize = 32 * 1024 * 1024;

    fn connected() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        (client, listener.accept().unwrap().0)
    }

    #[test]
    fn a_response_has_one_deadline_however_slowly_it_is_read() {
        let (mut client, mut server) = connected();
        let reader = thread::spawn(move || {
            let mut chunk = [0_u8; 64 * 1024];
            // Always some progress, so no single write ever times out.
            while client.read(&mut chunk).is_ok_and(|count| count > 0) {
                thread::sleep(Duration::from_millis(20));
            }
        });
        let started = Instant::now();

        let written = write_http_response(
            &mut server,
            200,
            &vec![b'x'; LARGE_RESPONSE_BYTES],
            Duration::from_millis(500),
        );

        assert!(written.is_err(), "the slow client got the whole response");
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "gave up after {:?}",
            started.elapsed()
        );
        server.shutdown(std::net::Shutdown::Both).unwrap();
        drop(server);
        reader.join().unwrap();
    }

    #[test]
    fn a_client_that_does_not_read_holds_up_nobody() {
        let data_dir = std::env::temp_dir().join(format!("scout-http-{}", new_run_id()));
        let state = Arc::new(ServingState {
            data_dir: data_dir.clone(),
            active_generation: Mutex::new(None),
        });
        let queue = RequestQueue::start(|_| Ok(json!("x".repeat(LARGE_RESPONSE_BYTES)))).unwrap();
        let search = || {
            let (mut client, server) = connected();
            client
                .write_all(b"POST /v1/search HTTP/1.1\r\n\r\n")
                .unwrap();
            let (state, queue) = (state.clone(), queue.clone());
            let connection =
                thread::spawn(move || handle_http_connection(server, &state, &queue, None));
            (client, connection)
        };
        let (stalled, stalled_connection) = search();
        // The response has started, so the server is now writing to a client that never reads.
        stalled.peek(&mut [0_u8]).unwrap();

        let (mut client, connection) = search();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut response = Vec::new();
        client.read_to_end(&mut response).unwrap();

        assert!(response.starts_with(b"HTTP/1.1 200 OK"));
        assert!(response.len() > LARGE_RESPONSE_BYTES);
        connection.join().unwrap();
        assert!(!stalled_connection.is_finished());
        drop(stalled);
        stalled_connection.join().unwrap();
        std::fs::remove_dir_all(data_dir).unwrap();
    }
}
