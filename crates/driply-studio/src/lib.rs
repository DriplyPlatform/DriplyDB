//! Driply Studio: a read-only web page for looking inside one Driply database file
//! (DRIP-017).
//!
//! `driply-studio <file>` opens the file read-only, serves a page on 127.0.0.1 and
//! prints a link that carries a random access token. Only that link works:
//!
//! * The server listens on the loopback address only, so other machines cannot
//!   connect.
//! * Every API call must carry the token (`Authorization: Bearer ...`). Other users
//!   of the same computer can connect to the port but do not know the token. The
//!   page keeps the token in the part of the link after `#`, which the browser
//!   never sends to any server.
//! * Web pages from other sites cannot read the data: there are no CORS headers,
//!   requests whose `Origin` is not Studio itself are refused, and a `Host` header
//!   other than `127.0.0.1:<port>` or `localhost:<port>` is refused (this stops
//!   "DNS rebinding", where a hostile site points its own name at 127.0.0.1).
//! * Only `GET` and `HEAD` exist. There is no write endpoint, and the file is opened
//!   through a storage backend that cannot write (see [`readonly`]).
//! * A strict Content-Security-Policy allows only Studio's own script and style, and
//!   the page inserts stored content as text, never as HTML.

#![forbid(unsafe_code)]

pub mod api;
mod catalog;
pub mod demo;
pub mod readonly;
pub mod values;

pub use api::Limits;
pub use readonly::{open_read_only, OpenOptions};

use axum::body::Body;
use axum::extract::{Query, Request, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::Response;
use axum::Router;
use driply_core::{Db, Encryption, Error, Result};
use serde_json::json;
use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::sync::Arc;

/// The only address Studio listens on.
pub const BIND_ADDR: Ipv4Addr = Ipv4Addr::LOCALHOST;

/// Sent with every response.
pub const CONTENT_SECURITY_POLICY: &str = "default-src 'none'; script-src 'self'; style-src 'self'; \
     img-src 'self'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";

const INDEX_HTML: &str = include_str!("../assets/index.html");
const APP_JS: &str = include_str!("../assets/app.js");
const APP_CSS: &str = include_str!("../assets/app.css");
const FAVICON: &str = include_str!("../assets/favicon.svg");

/// Most API requests worked on at the same time; more wait their turn.
const CONCURRENT_API_CALLS: usize = 4;

struct Shared {
    db: Db,
    token: String,
    limits: Limits,
    /// What the page shows as the file name.
    file: String,
    allowed_hosts: Vec<String>,
    allowed_origins: Vec<String>,
    slots: tokio::sync::Semaphore,
}

/// A running Studio. Dropping it stops the server.
pub struct Running {
    pub addr: SocketAddr,
    pub token: String,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Running {
    /// The link to open: the token rides in the fragment, which browsers never send.
    pub fn url(&self) -> String {
        format!("http://{}/#token={}", self.addr, self.token)
    }

    /// Stop serving and wait for the server thread to finish.
    pub fn stop(mut self) {
        self.shutdown();
    }

    /// Block until the server stops (it only stops when the process ends or `stop` is called).
    pub fn wait(mut self) {
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }

    fn shutdown(&mut self) {
        if let Some(tx) = self.stop.take() {
            let _ = tx.send(());
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// A fresh random access token: 32 bytes from the operating system, as 64 hex digits.
pub fn new_token() -> Result<String> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|e| Error::Io(format!("operating system random source failed: {e}")))?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

/// Serve `db` on 127.0.0.1:`port` (0 picks a free port) in a background thread.
pub fn start(db: Db, file: String, port: u16, limits: Limits) -> Result<Running> {
    start_with_token(db, file, port, limits, new_token()?)
}

/// Like [`start`] with a chosen token. For tests; a token must be unguessable.
#[doc(hidden)]
pub fn start_with_token(db: Db, file: String, port: u16, limits: Limits, token: String) -> Result<Running> {
    let listener = TcpListener::bind((BIND_ADDR, port))
        .map_err(|e| Error::Io(format!("cannot listen on {BIND_ADDR}:{port}: {e}")))?;
    listener.set_nonblocking(true)?;
    let addr = listener.local_addr()?;
    let shared = Arc::new(Shared {
        db,
        token: token.clone(),
        limits,
        file,
        allowed_hosts: vec![format!("127.0.0.1:{}", addr.port()), format!("localhost:{}", addr.port())],
        allowed_origins: vec![format!("http://127.0.0.1:{}", addr.port()), format!("http://localhost:{}", addr.port())],
        slots: tokio::sync::Semaphore::new(CONCURRENT_API_CALLS),
    });
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(CONCURRENT_API_CALLS * 2)
        .enable_io()
        .enable_time()
        .thread_name("driply-studio")
        .build()?;
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let (ready_tx, ready_rx) = std::sync::mpsc::channel::<Result<()>>();
    let thread = std::thread::Builder::new().name("driply-studio-server".into()).spawn(move || {
        runtime.block_on(async move {
            let listener = match tokio::net::TcpListener::from_std(listener) {
                Ok(l) => l,
                Err(e) => {
                    let _ = ready_tx.send(Err(e.into()));
                    return;
                }
            };
            let _ = ready_tx.send(Ok(()));
            let app = Router::new().fallback(handle).with_state(shared);
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = stop_rx.await;
                })
                .await;
        });
    })?;
    ready_rx.recv().map_err(|_| Error::Io("the server thread stopped while starting".into()))??;
    Ok(Running { addr, token, stop: Some(stop_tx), thread: Some(thread) })
}

/// Read a key file: 32 raw bytes or 64 hex characters (same format as `driply keygen`).
pub fn key_from_file(path: &str) -> Result<Encryption> {
    let bytes = std::fs::read(path).map_err(|e| Error::Io(format!("cannot read key file {path}: {e}")))?;
    let text = String::from_utf8_lossy(&bytes);
    let hex = text.trim();
    let key: [u8; 32] = if hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        let mut k = [0u8; 32];
        for (i, byte) in k.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap_or(0);
        }
        k
    } else if bytes.len() == 32 {
        bytes.as_slice().try_into().unwrap_or([0; 32])
    } else {
        return Err(Error::invalid(format!("key file {path} must hold 32 raw bytes or 64 hexadecimal characters")));
    };
    Ok(Encryption::raw_key(key))
}

/// Read a passphrase from an environment variable (never from the command line,
/// where other users could see it).
pub fn passphrase_from_env(var: &str) -> Result<Encryption> {
    match std::env::var(var) {
        Ok(p) if !p.is_empty() => Ok(Encryption::passphrase(p)),
        Ok(_) => Err(Error::invalid(format!("environment variable {var} is empty"))),
        Err(_) => Err(Error::invalid(format!("environment variable {var} is not set"))),
    }
}

// ---------------------------------------------------------------------------
// HTTP
// ---------------------------------------------------------------------------

fn security_headers(h: &mut HeaderMap) {
    let set = |h: &mut HeaderMap, name: &'static str, value: &'static str| {
        h.insert(name, HeaderValue::from_static(value));
    };
    set(h, "content-security-policy", CONTENT_SECURITY_POLICY);
    set(h, "x-content-type-options", "nosniff");
    set(h, "x-frame-options", "DENY");
    set(h, "referrer-policy", "no-referrer");
    set(h, "cache-control", "no-store");
    set(h, "cross-origin-opener-policy", "same-origin");
    set(h, "cross-origin-resource-policy", "same-origin");
    set(h, "permissions-policy", "camera=(), microphone=(), geolocation=()");
}

fn respond(status: StatusCode, content_type: &'static str, body: impl Into<Body>) -> Response {
    let mut r = Response::new(body.into());
    *r.status_mut() = status;
    r.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    r
}

fn error(status: StatusCode, code: &str, message: &str) -> Response {
    let body = json!({ "error": { "code": code, "message": message } }).to_string();
    respond(status, "application/json; charset=utf-8", body)
}

fn status_for(e: &Error) -> StatusCode {
    match e {
        Error::InvalidInput(_) => StatusCode::BAD_REQUEST,
        Error::Unauthorized(_) => StatusCode::FORBIDDEN,
        Error::Conflict(_) => StatusCode::CONFLICT,
        Error::QuotaExhausted(_) => StatusCode::UNPROCESSABLE_ENTITY,
        Error::Cancelled(_) => StatusCode::GATEWAY_TIMEOUT,
        Error::Corruption(_) | Error::Io(_) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

/// Compare without stopping at the first different byte, so response time does
/// not reveal how much of a guessed token was right.
fn same_secret(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

async fn handle(State(s): State<Arc<Shared>>, req: Request) -> Response {
    let mut resp = route(&s, req).await;
    security_headers(resp.headers_mut());
    resp
}

async fn route(s: &Arc<Shared>, req: Request) -> Response {
    if req.method() != Method::GET && req.method() != Method::HEAD {
        let mut r = error(StatusCode::METHOD_NOT_ALLOWED, "read_only", "Driply Studio is read-only: only GET exists");
        r.headers_mut().insert(header::ALLOW, HeaderValue::from_static("GET, HEAD"));
        return r;
    }
    let headers = req.headers();
    let host = headers.get(header::HOST).and_then(|v| v.to_str().ok()).unwrap_or("");
    if !s.allowed_hosts.iter().any(|h| h == host) {
        return error(StatusCode::MISDIRECTED_REQUEST, "bad_host", "unexpected Host header");
    }
    if let Some(origin) = headers.get(header::ORIGIN) {
        if !s.allowed_origins.iter().any(|o| o.as_bytes() == origin.as_bytes()) {
            return error(StatusCode::FORBIDDEN, "cross_origin", "requests from other sites are refused");
        }
    }
    if headers.get("sec-fetch-site").is_some_and(|v| v.as_bytes() == b"cross-site") {
        return error(StatusCode::FORBIDDEN, "cross_origin", "requests from other sites are refused");
    }

    let path = req.uri().path();
    let asset = |ct: &'static str, body: &'static str| respond(StatusCode::OK, ct, body);
    match path {
        "/" | "/index.html" => return asset("text/html; charset=utf-8", INDEX_HTML),
        "/app.js" => return asset("text/javascript; charset=utf-8", APP_JS),
        "/app.css" => return asset("text/css; charset=utf-8", APP_CSS),
        "/favicon.svg" => return asset("image/svg+xml", FAVICON),
        _ => {}
    }
    let Some(endpoint) = path.strip_prefix("/api/") else {
        return error(StatusCode::NOT_FOUND, "not_found", "no such page");
    };

    let presented = headers.get(header::AUTHORIZATION).map(|v| v.as_bytes()).unwrap_or(b"");
    let expected = format!("Bearer {}", s.token);
    if !same_secret(presented, expected.as_bytes()) {
        return error(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "missing or wrong access token; use the link Studio printed",
        );
    }
    if !api::ENDPOINTS.contains(&endpoint) {
        return error(StatusCode::NOT_FOUND, "not_found", "no such API endpoint");
    }
    let args: HashMap<String, String> = match Query::try_from_uri(req.uri()) {
        Ok(Query(a)) => a,
        Err(_) => return error(StatusCode::BAD_REQUEST, "invalid_input", "malformed query string"),
    };

    let limits = &s.limits;
    let Ok(Ok(_slot)) = tokio::time::timeout(limits.request_time, s.slots.acquire()).await else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "busy", "Studio is busy; try again");
    };
    let endpoint = endpoint.to_string();
    let work = {
        let s = Arc::clone(s);
        tokio::task::spawn_blocking(move || {
            let out = api::handle(&s.db, &endpoint, &args, &s.limits, &s.file)?;
            serde_json::to_vec(&out).map_err(|e| Error::Io(e.to_string()))
        })
    };
    match tokio::time::timeout(limits.request_time, work).await {
        Err(_) => error(StatusCode::SERVICE_UNAVAILABLE, "timeout", "the request took too long and was abandoned"),
        Ok(Err(_)) => error(StatusCode::INTERNAL_SERVER_ERROR, "internal", "the request failed unexpectedly"),
        Ok(Ok(Err(e))) => error(status_for(&e), e.code(), e.message()),
        Ok(Ok(Ok(body))) if body.len() > limits.response_bytes => error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "too_large",
            &format!("the answer is larger than {} bytes; ask for fewer rows", limits.response_bytes),
        ),
        Ok(Ok(Ok(body))) => respond(StatusCode::OK, "application/json; charset=utf-8", body),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_are_long_random_and_compared_whole() {
        let (a, b) = (new_token().unwrap(), new_token().unwrap());
        assert_eq!(a.len(), 64);
        assert_ne!(a, b);
        assert!(same_secret(a.as_bytes(), a.as_bytes()));
        assert!(!same_secret(a.as_bytes(), b.as_bytes()));
        assert!(!same_secret(a.as_bytes(), &a.as_bytes()[..63]));
        assert!(!same_secret(b"", a.as_bytes()));
    }
}
