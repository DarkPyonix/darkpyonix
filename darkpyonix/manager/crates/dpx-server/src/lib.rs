//! HTTP layer of the DarkPyonix manager (SPEC FR-M1..M4, FR-A2/A3, INTENT D10).
//!
//! [`serve`] answers every operation of `docs/api/manager.openapi.yaml` on top of any
//! [`KernelBackend`], plus three things outside the contract: the API reference page at
//! `/docs/`, the editor server under `/ide/<runtime>/` ([`editor`]), configured reverse-proxy
//! routes ([`ProxyRoute`]) and nothing else. It speaks
//! HTTP/1.1 and HTTP/2 (h2c, or ALPN over TLS), SSE and WebSocket (proxied), without nginx.
//!
//! Ephemeral managers (FR-M3) bind `127.0.0.1`, write no registry file (the process that started
//! them gets the address and token on stdout, FR-M3) and stop by themselves after `idle_timeout` without requests or open streams. Dedicated
//! managers (FR-M4) keep share tokens hashed in `<home>/manager.db`. Neither ever touches
//! kernels when it stops.

pub mod api;
pub mod auth;
pub mod docs;
pub mod editor;
pub mod error;
pub mod handoff;
#[cfg(windows)]
mod proctree;
pub mod proxy;
pub mod sse;
pub mod tls;
pub mod util;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::Uri;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use dpx_core::KernelBackend;
use http_body::{Body as HttpBody, Frame, SizeHint};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use hyper_util::service::TowerToHyperService;
use tokio::sync::watch;
use tower::ServiceExt;

pub use proxy::ProxyRoute;
pub use tls::TlsConfig;

use crate::api::AppState;
use crate::auth::{Auth, Principal, ShareStore};
use crate::error::ApiError;
use crate::proxy::{ConnInfo, Proxy};

/// Manager version reported by `/health`, and `getManager`.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(120);
pub const DEFAULT_DEDICATED_PORT: u16 = 46881;
pub const DEFAULT_SHARE_BASE: &str = "https://darkpyonix.dev/s";
const SSE_KEEPALIVE: Duration = Duration::from_secs(15);
/// `presence.update` heartbeat while a client's event stream is open (FR-S4; the kernel
/// expires a client 30 s after its last heartbeat).
pub const PRESENCE_HEARTBEAT: Duration = Duration::from_secs(10);
const MAX_BODY: usize = 64 * 1024 * 1024;
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const GRACEFUL_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Ephemeral,
    Dedicated,
}

impl Mode {
    pub fn as_str(self) -> &'static str {
        match self {
            Mode::Ephemeral => "ephemeral",
            Mode::Dedicated => "dedicated",
        }
    }
}

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub mode: Mode,
    /// Ignored for ephemeral managers, which always bind `127.0.0.1` (FR-M3).
    pub host: String,
    /// `0` picks a free port.
    pub port: u16,
    /// Ephemeral only; dedicated managers never idle out.
    pub idle_timeout: Option<Duration>,
    /// `DARKPYONIX_HOME` (`manager.db`).
    pub home: PathBuf,
    pub tls: Option<TlsConfig>,
    /// Share links are `<share_base>/<share_id>#<token>`.
    pub share_base: String,
    pub proxies: Vec<ProxyRoute>,
    /// Master token; random per process when `None`.
    pub master_token: Option<String>,
    /// Interval of SSE keep-alive comments (15 s).
    pub sse_keepalive: Duration,
    /// Interval of `presence.update` heartbeats for event streams opened with a client id (10 s).
    pub presence_heartbeat: Duration,
    /// Wrong passwords tolerated in a row before the lock starts (FR-A4, 3).
    pub password_free_attempts: u32,
    /// First lock length; it doubles with every further wrong password, up to 5 minutes (FR-A4, 1 s).
    pub password_delay_base: Duration,
    /// Serve the editor server on loopback TCP with a connection token instead of a Unix socket
    /// (SPEC FR-M9; the default on Windows).
    pub editor_loopback: bool,
}

impl ServerConfig {
    pub fn ephemeral(home: impl Into<PathBuf>) -> Self {
        Self {
            mode: Mode::Ephemeral,
            host: "127.0.0.1".into(),
            port: 0,
            idle_timeout: Some(DEFAULT_IDLE_TIMEOUT),
            home: home.into(),
            tls: None,
            share_base: DEFAULT_SHARE_BASE.into(),
            proxies: Vec::new(),
            master_token: None,
            sse_keepalive: SSE_KEEPALIVE,
            presence_heartbeat: PRESENCE_HEARTBEAT,
            password_free_attempts: auth::DEFAULT_FREE_ATTEMPTS,
            password_delay_base: auth::DEFAULT_DELAY_BASE,
            editor_loopback: cfg!(windows),
        }
    }

    pub fn dedicated(home: impl Into<PathBuf>, host: impl Into<String>, port: u16) -> Self {
        Self { mode: Mode::Dedicated, host: host.into(), port, idle_timeout: None, ..Self::ephemeral(home) }
    }
}

/// `$DARKPYONIX_HOME`, else `~/.darkpyonix`.
pub fn default_home() -> PathBuf {
    if let Some(h) = std::env::var_os("DARKPYONIX_HOME").filter(|h| !h.is_empty()) {
        return PathBuf::from(h);
    }
    let home = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE")).unwrap_or_default();
    PathBuf::from(home).join(".darkpyonix")
}

// ------------------------------------------------------------------ activity (FR-M3)

/// Open requests and streams, and when the last one ended (idle watchdog).
pub struct Activity {
    active: AtomicUsize,
    last: Mutex<Instant>,
}

impl Activity {
    fn new() -> Arc<Self> {
        Arc::new(Self { active: AtomicUsize::new(0), last: Mutex::new(Instant::now()) })
    }
    fn touch(&self) {
        *self.last.lock().unwrap_or_else(|p| p.into_inner()) = Instant::now();
    }
    pub fn enter(self: &Arc<Self>) -> ActivityGuard {
        self.active.fetch_add(1, Ordering::SeqCst);
        self.touch();
        ActivityGuard(self.clone())
    }
    /// Zero while anything is open, else the time since the last thing ended.
    pub fn idle_for(&self) -> Duration {
        if self.active.load(Ordering::SeqCst) > 0 {
            return Duration::ZERO;
        }
        self.last.lock().unwrap_or_else(|p| p.into_inner()).elapsed()
    }
}

pub struct ActivityGuard(Arc<Activity>);

impl Drop for ActivityGuard {
    fn drop(&mut self) {
        self.0.touch();
        self.0.active.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A response body that keeps its request counted as active until it is fully sent or dropped.
struct GuardedBody {
    inner: Body,
    _guard: ActivityGuard,
}

impl HttpBody for GuardedBody {
    type Data = axum::body::Bytes;
    type Error = axum::Error;
    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.inner).poll_frame(cx)
    }
    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }
    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

async fn track(State(activity): State<Arc<Activity>>, mut req: Request, next: Next) -> Response {
    let guard = activity.enter();
    req.extensions_mut().insert(activity.clone());
    let resp = next.run(req).await;
    if resp.extensions().get::<handoff::Handoff>().is_some() {
        // The kernel owns this stream (FR-M6); only HTTP requests keep an ephemeral manager alive.
        return resp;
    }
    resp.map(|inner| Body::new(GuardedBody { inner, _guard: guard }))
}

// ------------------------------------------------------------------ auth gate (FR-A2)

/// `/api/ws/kernels/{id}`: the browser WebSocket API cannot set headers either.
fn is_ws_path(path: &str) -> bool {
    let parts: Vec<&str> = path.split('/').collect();
    matches!(parts.as_slice(), ["", "api", "ws", "kernels", id] if !id.is_empty())
}

fn is_events_path(path: &str) -> bool {
    let mut parts = path.split('/');
    parts.next() == Some("")
        && parts.next() == Some("api")
        && parts.next() == Some("kernels")
        && parts.next().is_some_and(|k| !k.is_empty())
        && parts.next() == Some("events")
        && parts.next().is_none()
}

fn query_token(uri: &Uri) -> Option<String> {
    let pairs: Vec<(String, String)> = serde_urlencoded::from_str(uri.query()?).ok()?;
    pairs.into_iter().find(|(k, _)| k == "token").map(|(_, v)| v)
}

/// Paths that authenticate by themselves, without `Authorization: Bearer` (SPEC FR-A2): the
/// manager login and master token reset (password in `Authorization: Basic`), and a kernel's
/// initial token and login (FR-A6).
fn is_open_auth_path(method: &axum::http::Method, path: &str) -> bool {
    use axum::http::Method;
    let method = method.clone();
    if (method == Method::GET && path == "/api/auth") || (method == Method::PUT && path == "/api/auth/tokens/master") {
        return true;
    }
    let parts: Vec<&str> = path.split('/').collect();
    method == Method::POST
        && parts.len() == 6
        && parts[1] == "api"
        && parts[2] == "kernels"
        && parts[4] == "tokens"
        && (parts[5] == "initial" || parts[5] == "auth")
}

/// The kernel id in `/api/kernels/{id}/...` or `/api/ws/kernels/{id}`.
fn path_kernel_id(path: &str) -> Option<&str> {
    let parts: Vec<&str> = path.split('/').collect();
    let id = match parts.as_slice() {
        ["", "api", "kernels", id, ..] => *id,
        ["", "api", "ws", "kernels", id] => *id,
        _ => return None,
    };
    util::is_kernel_id(id).then_some(id)
}

/// Asks the kernel about a token it may hold (`tokens.verify`, PROTOCOL §6).
async fn kernel_principal(st: &AppState, kernel_id: &str, token: &str) -> Result<Option<Principal>, ApiError> {
    let Ok(v) = st.backend.request(kernel_id, "tokens.verify", serde_json::json!({ "token": token })).await else {
        return Ok(None);
    };
    if v["revoked"].as_bool() == Some(true) {
        return Err(ApiError::new(axum::http::StatusCode::UNAUTHORIZED, "token_revoked", "the token has been revoked"));
    }
    if v["valid"].as_bool() != Some(true) {
        return Ok(None);
    }
    let names: Vec<String> = v["capabilities"]
        .as_array()
        .map(|a| a.iter().filter_map(|c| c.as_str().map(String::from)).collect())
        .unwrap_or_default();
    let Some(caps) = auth::Caps::from_names(&names) else { return Ok(None) };
    Ok(Some(Principal {
        caps,
        kernel_id: Some(kernel_id.to_string()),
        share_id: v["share_id"].as_str().map(String::from),
        label: v["label"].as_str().map(String::from),
        master: false,
        initial: v["kind"].as_str() == Some("initial"),
    }))
}

/// Kernel access tokens start with this (SPEC FR-A6, owner decision 2026-11-23).
const KERNEL_TOKEN_PREFIX: &str = "dpk_";

/// Whether a running kernel other than `except` holds `token`. Only a token with the kernel
/// prefix is asked about, so a wrong token costs no kernel round trips.
async fn held_by_another_kernel(st: &AppState, except: Option<&str>, token: &str) -> bool {
    if !token.starts_with(KERNEL_TOKEN_PREFIX) {
        return false;
    }
    for k in st.backend.list(false).await.unwrap_or_default() {
        if Some(k.kernel_id.as_str()) == except {
            continue;
        }
        if let Ok(Some(_)) = kernel_principal(st, &k.kernel_id, token).await {
            return true;
        }
    }
    false
}

/// Authenticates before routing, so an anonymous caller always gets 401 (never 400/404).
async fn auth_gate(State(st): State<Arc<AppState>>, mut req: Request, next: Next) -> Response {
    let path = req.uri().path().to_string();
    if path == "/health" || path == "/docs" || path.starts_with("/docs/") || is_open_auth_path(req.method(), &path) {
        return next.run(req).await;
    }
    let bearer = req
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| {
            let (scheme, rest) = v.split_once(' ')?;
            scheme.eq_ignore_ascii_case("bearer").then(|| rest.trim().to_string())
        });
    // `?token=` only on the events stream (EventSource cannot set headers).
    let token = bearer.or_else(|| if is_events_path(&path) || is_ws_path(&path) { query_token(req.uri()) } else { None });
    let mut looked_up = st.auth.lookup(token.as_deref());
    // A revoked database share only speaks for its own kernel: on another kernel's route the token
    // is answered like an unknown one, so it does not tell that the token ever existed.
    if let auth::Lookup::Revoked(Some(owner)) = &looked_up {
        if path_kernel_id(&path).is_some_and(|k| k != owner) {
            looked_up = auth::Lookup::Unknown;
        }
    }
    let found = match looked_up {
        auth::Lookup::Found(p) => Some(p),
        auth::Lookup::Revoked(_) => {
            return ApiError::new(axum::http::StatusCode::UNAUTHORIZED, "token_revoked", "the token has been revoked")
                .into_response()
        }
        auth::Lookup::Unknown => match (token.as_deref().filter(|t| !t.is_empty()), path_kernel_id(&path)) {
            (Some(t), Some(kid)) => match kernel_principal(&st, kid, t).await {
                Ok(Some(p)) => Some(p),
                Ok(None) => {
                    // A kernel token of another kernel: answered as if this kernel did not
                    // exist, the FR-A6 rule for a token pointed at another kernel.
                    if held_by_another_kernel(&st, Some(kid), t).await {
                        return ApiError::not_found(format!("no such kernel: {kid}")).into_response();
                    }
                    None
                }
                Err(e) => return e.into_response(),
            },
            // The password path names no kernel: an initial token (FR-A4) is looked for among
            // the running kernels.
            (Some(t), None) if path == "/api/auth/password" => {
                let mut found = None;
                for k in st.backend.list(false).await.unwrap_or_default() {
                    if let Ok(Some(p)) = kernel_principal(&st, &k.kernel_id, t).await {
                        found = Some(p);
                        break;
                    }
                }
                found
            }
            // A path that names no kernel reaches beyond the token's kernel (K4).
            (Some(t), None) => {
                if held_by_another_kernel(&st, None, t).await {
                    return ApiError::forbidden("a kernel access token works only on its own kernel").into_response();
                }
                None
            }
            _ => None,
        },
    };
    match found {
        Some(p) => {
            req.extensions_mut().insert(p);
            next.run(req).await
        }
        None => ApiError::unauthorized().into_response(),
    }
}

async fn proxy_gate(State(proxy): State<Arc<Proxy>>, req: Request, next: Next) -> Response {
    match proxy.route_for(req.uri().path()) {
        Some(i) => proxy.forward(i, req).await,
        None => next.run(req).await,
    }
}

pub fn router(state: Arc<AppState>, proxy: Arc<Proxy>, activity: Arc<Activity>) -> Router {
    use axum::routing::{delete, patch, post, put};
    let api = Router::new()
        .route("/health", get(api::get_health))
        .route("/api/manager", get(api::get_manager))
        .route("/api/auth", get(api::login))
        .route("/api/auth/password", put(api::set_password))
        .route("/api/auth/tokens/master", put(api::reset_master_token))
        .route("/api/auth/tokens/shared/{token_type}", put(api::reset_shared_token))
        .route("/api/kernels/{kernel_id}/tokens/initial", post(api::create_initial_token))
        .route("/api/kernels/{kernel_id}/tokens/auth", post(api::kernel_login))
        .route("/api/kernels/{kernel_id}/tokens/{token}/verify", get(api::verify_token))
        .route("/api/kernels", get(api::list_kernels).post(api::start_kernel))
        .route("/api/kernels/{kernel_id}", get(api::get_kernel).delete(api::shutdown_kernel))
        .route("/api/kernels/{kernel_id}/interrupt", post(api::interrupt_kernel))
        .route("/api/kernels/{kernel_id}/restart", post(api::restart_kernel))
        .route("/api/kernels/{kernel_id}/namespace", get(api::get_namespace))
        .route("/api/kernels/{kernel_id}/document", get(api::get_kernel_document))
        .route("/api/documents", get(api::get_document))
        .route("/api/kernels/{kernel_id}/runs", get(api::list_runs).post(api::start_run))
        .route("/api/kernels/{kernel_id}/runs/{run_ref}", get(api::get_run).delete(api::cancel_run))
        .route("/api/kernels/{kernel_id}/events", get(api::stream_events))
        .route("/api/ws/kernels/{kernel_id}", get(api::sync_ws))
        .route("/api/kernels/{kernel_id}/tokens/share", post(api::create_share_token))
        .route("/api/kernels/{kernel_id}/shares", get(api::list_shares).post(api::create_share))
        .route("/api/kernels/{kernel_id}/shares/{share_id}", delete(api::revoke_share))
        .route("/api/kernels/{kernel_id}/cells", post(api::create_cell))
        .route("/api/kernels/{kernel_id}/cells/{cell_id}", patch(api::update_cell).delete(api::delete_cell))
        .route("/api/kernels/{kernel_id}/cells/{cell_id}/move", post(api::move_cell))
        .route("/api/kernels/{kernel_id}/cells/{cell_id}/lock", put(api::lock_cell).delete(api::unlock_cell))
        .route("/api/kernels/{kernel_id}/presence", put(api::update_presence).delete(api::leave_presence))
        .route("/api/kernels/{kernel_id}/runs/{run_ref}/wait", get(api::wait_run))
        .route("/api/editor", get(editor::get_editor))
        .route("/api/editor/{runtime}/launch", post(editor::launch_editor))
        .route("/api/editor/{runtime}/stop", post(editor::stop_editor))
        .route("/api/editor/{runtime}/extensions", post(editor::install_extension))
        .route("/api/editor/{runtime}/extensions/{extension_id}", delete(editor::delete_extension))
        .route("/api/editor/{runtime}/presets", put(editor::put_presets))
        .route("/api/editor/vsix/{sha256}", put(editor::put_vsix))
        .route("/docs", get(docs::redirect))
        .route("/docs/", get(docs::index))
        .route("/docs/{name}", get(docs::file))
        .fallback(api::not_found)
        .method_not_allowed_fallback(api::method_not_allowed)
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .layer(middleware::from_fn_with_state(state.clone(), auth_gate))
        // `/ide/<runtime>/` authenticates by itself (master token or launch ticket) and is
        // proxied to the editor server before the API's own gate (SPEC FR-M9).
        .layer(middleware::from_fn_with_state(state.clone(), editor::gate))
        .with_state(state);
    let api = if proxy.is_empty() { api } else { api.layer(middleware::from_fn_with_state(proxy, proxy_gate)) };
    api.layer(middleware::from_fn_with_state(activity, track))
}

// ------------------------------------------------------------------ serving

/// Why [`ServerHandle::wait`] returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitReason {
    /// [`ServerHandle::shutdown`] (or a [`ShutdownTrigger`]) was called.
    Shutdown,
    /// Ephemeral manager idle for `idle_timeout` (FR-M3).
    Idle,
}

/// Stops the server from anywhere (signal handlers, CLI).
#[derive(Clone)]
pub struct ShutdownTrigger(Arc<watch::Sender<bool>>);

impl ShutdownTrigger {
    pub fn shutdown(&self) {
        self.0.send_replace(true);
    }
}

pub struct ServerHandle {
    /// `http(s)://host:port` clients use (loopback when bound to a wildcard address).
    pub url: String,
    pub token: String,
    pub local_addr: SocketAddr,
    pub cert_store: Option<Arc<tls::CertStore>>,
    trigger: ShutdownTrigger,
    done: tokio::task::JoinHandle<ExitReason>,
}

impl ServerHandle {
    pub fn shutdown(&self) {
        self.trigger.shutdown();
    }
    pub fn trigger(&self) -> ShutdownTrigger {
        self.trigger.clone()
    }
    /// Resolves once the server has stopped.
    pub async fn wait(self) -> ExitReason {
        self.done.await.unwrap_or(ExitReason::Shutdown)
    }
}

fn bind(host: &str, port: u16) -> std::io::Result<tokio::net::TcpListener> {
    let ip: std::net::IpAddr = match host {
        "" | "localhost" => std::net::Ipv4Addr::LOCALHOST.into(),
        h => h.trim_start_matches('[').trim_end_matches(']').parse().map_err(|e| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("host {h:?}: {e}"))
        })?,
    };
    let addr = SocketAddr::new(ip, port);
    let sock = if ip.is_ipv4() { tokio::net::TcpSocket::new_v4()? } else { tokio::net::TcpSocket::new_v6()? };
    #[cfg(unix)]
    if port != 0 {
        sock.set_reuseaddr(true)?;
    }
    sock.bind(addr)?;
    sock.listen(1024)
}

/// Starts the manager's HTTP server and returns once it is accepting connections.
pub async fn serve(config: ServerConfig, backend: Arc<dyn KernelBackend>) -> std::io::Result<ServerHandle> {
    let mode = config.mode;
    let host = match mode {
        Mode::Ephemeral => "127.0.0.1".to_string(),
        Mode::Dedicated => config.host.clone(),
    };
    let idle_timeout = match mode {
        Mode::Ephemeral => config.idle_timeout,
        Mode::Dedicated => None,
    };
    let token = config.master_token.clone().unwrap_or_else(|| auth::random_hex(32));
    let shares = match mode {
        Mode::Dedicated => {
            util::ensure_private_dir(&config.home)?;
            Some(ShareStore::open(&config.home.join("manager.db"))?)
        }
        Mode::Ephemeral => None,
    };
    let (acceptor, cert_store) = match &config.tls {
        Some(t) => {
            let (a, s) = tls::acceptor(t)?;
            (Some(a), Some(s))
        }
        None => (None, None),
    };
    let proxy = Arc::new(Proxy::new(&config.proxies)?);
    let listener = bind(&host, config.port)?;
    let local_addr = listener.local_addr()?;
    let reach = if local_addr.ip().is_unspecified() {
        "127.0.0.1".to_string()
    } else if local_addr.is_ipv6() {
        format!("[{}]", local_addr.ip())
    } else {
        local_addr.ip().to_string()
    };
    let scheme = if acceptor.is_some() { "https" } else { "http" };
    let url = format!("{scheme}://{reach}:{}", local_addr.port());

    let pid = std::process::id();
    let started_at = util::now_iso();
    let (tx, rx) = watch::channel(false);
    let trigger = ShutdownTrigger(Arc::new(tx));
    let activity = Activity::new();
    let state = Arc::new(AppState {
        backend,
        auth: Auth::new(&token, shares, config.password_free_attempts, config.password_delay_base),
        mode,
        pid,
        started_at: started_at.clone(),
        host: gethostname::gethostname().to_string_lossy().into_owned(),
        idle_timeout,
        share_base: config.share_base.clone(),
        sse_keepalive: config.sse_keepalive,
        presence_heartbeat: config.presence_heartbeat,
        os_user: util::os_user(),
        avatars: Mutex::new(std::collections::HashMap::new()),
        shutdown: rx.clone(),
        editors: editor::Editors::new(config.home.clone(), mode == Mode::Dedicated, config.editor_loopback),
    });
    // A dedicated manager starts the installed editor servers (SPEC FR-M9).
    state.editors.autostart();
    let app = router(state.clone(), proxy, activity.clone());

    let idle = Arc::new(std::sync::atomic::AtomicBool::new(false));
    if let Some(limit) = idle_timeout {
        let activity = activity.clone();
        let trigger = trigger.clone();
        let idle = idle.clone();
        let mut rx = rx.clone();
        tokio::spawn(async move {
            let tick = (limit / 4).clamp(Duration::from_millis(50), Duration::from_secs(1));
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(tick) => {}
                    _ = rx.changed() => return,
                }
                if activity.idle_for() >= limit {
                    idle.store(true, Ordering::SeqCst);
                    trigger.shutdown();
                    return;
                }
            }
        });
    }

    let tls_on = acceptor.is_some();
    let done = tokio::spawn(async move {
        let graceful = hyper_util::server::graceful::GracefulShutdown::new();
        let mut rx = rx;
        loop {
            let accepted = tokio::select! {
                a = listener.accept() => a,
                _ = rx.wait_for(|v| *v) => break,
            };
            let Ok((stream, peer)) = accepted else { continue };
            let _ = stream.set_nodelay(true);
            let info = ConnInfo { peer, tls: tls_on };
            let svc = app.clone().map_request(move |mut r: Request<hyper::body::Incoming>| {
                r.extensions_mut().insert(info);
                r.map(Body::new)
            });
            let svc = TowerToHyperService::new(svc);
            let watcher = graceful.watcher();
            let acceptor = acceptor.clone();
            #[cfg(any(unix, windows))]
            let (hand_state, hand_activity) = (state.clone(), activity.clone());
            tokio::spawn(async move {
                let builder = auto::Builder::new(TokioExecutor::new());
                match acceptor {
                    Some(acc) => {
                        let Ok(Ok(tls)) = tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, acc.accept(stream)).await else {
                            return;
                        };
                        let conn = builder.serve_connection_with_upgrades(TokioIo::new(tls), svc);
                        let _ = watcher.watch(conn.into_owned()).await;
                    }
                    None => {
                        // FR-M6: stream requests on plain TCP go to the kernel by descriptor.
                        #[cfg(any(unix, windows))]
                        let Some(stream) = handoff::intercept(stream, &hand_state, &hand_activity).await else {
                            return;
                        };
                        let conn = builder.serve_connection_with_upgrades(TokioIo::new(stream), svc);
                        let _ = watcher.watch(conn.into_owned()).await;
                    }
                }
            });
        }
        drop(listener);
        let _ = tokio::time::timeout(GRACEFUL_TIMEOUT, graceful.shutdown()).await;
        // The editor servers end with the manager (SPEC FR-M9, owner 2026-11-25).
        state.editors.shutdown().await;
        if idle.load(Ordering::SeqCst) {
            ExitReason::Idle
        } else {
            ExitReason::Shutdown
        }
    });

    Ok(ServerHandle { url, token, local_addr, cert_store, trigger, done })
}

/// Serves until SIGINT/SIGTERM (or idle exit) and returns why it stopped.
pub async fn run_until_signal(handle: ServerHandle) -> ExitReason {
    let trigger = handle.trigger();
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let mut term = signal(SignalKind::terminate()).ok();
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = async { match term.as_mut() { Some(t) => { t.recv().await; } None => std::future::pending().await } } => {}
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
        trigger.shutdown();
    });
    handle.wait().await
}
