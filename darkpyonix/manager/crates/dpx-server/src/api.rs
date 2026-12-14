//! Every operation of `docs/api/manager.openapi.yaml` (SPEC FR-M1) with the per-operation
//! required capability of SPEC FR-A3 / FR-S8.
//!
//! Collaborative operations (SPEC §10a, PROTOCOL §4) are thin: the kernel holds the shared
//! document, locks and presence; the manager checks the capability, builds the `client`
//! object from the token and the `X-DarkPyonix-Client` / `X-DarkPyonix-Nickname` headers,
//! and forwards.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{FromRequest, Path, Request, State};
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use dpx_core::{KernelBackend, KernelInfo, StartKernel};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tokio::sync::watch;

use crate::auth::{self, Auth, Capability, Caps, PasswordCheck, Principal};
use crate::error::{ApiError, ApiResult};
use crate::{sse, util, Mode, VERSION};

/// Everything the handlers share.
pub struct AppState {
    pub backend: Arc<dyn KernelBackend>,
    pub auth: Auth,
    pub mode: Mode,
    pub pid: u32,
    pub started_at: String,
    pub host: String,
    pub idle_timeout: Option<Duration>,
    pub share_base: String,
    pub sse_keepalive: Duration,
    /// Interval of `presence.update` heartbeats while a client's event stream is open.
    pub presence_heartbeat: Duration,
    /// User name of master-token clients (FR-S4).
    pub os_user: String,
    /// Avatars given with `updatePresence`, per (kernel id, client id), so that heartbeats and
    /// later requests of that client carry the same `client` object.
    pub avatars: Mutex<HashMap<(String, String), String>>,
    pub shutdown: watch::Receiver<bool>,
    /// The editor servers (SPEC FR-M9, FR-M10).
    pub editors: Arc<crate::editor::Editors>,
}

type St = State<Arc<AppState>>;

// Documented status codes per operation (NFR-M3). Anything else becomes 500 internal.
const OP_GET_MANAGER: &[u16] = &[200, 401, 500];
const OP_LIST_KERNELS: &[u16] = &[200, 400, 401, 403, 500];
const OP_START_KERNEL: &[u16] = &[200, 201, 400, 401, 403, 500, 504];
const OP_GET_KERNEL: &[u16] = &[200, 401, 403, 404, 500, 502];
const OP_SHUTDOWN: &[u16] = &[202, 400, 401, 403, 404, 500, 502];
const OP_INTERRUPT: &[u16] = &[200, 400, 401, 403, 404, 500, 502];
const OP_RESTART: &[u16] = &[200, 400, 401, 403, 404, 500, 502];
const OP_NAMESPACE: &[u16] = &[200, 400, 401, 403, 404, 500, 502];
const OP_KERNEL_DOCUMENT: &[u16] = &[200, 401, 403, 404, 500, 502];
const OP_DOCUMENT: &[u16] = &[200, 400, 401, 403, 404, 500];
const OP_LIST_RUNS: &[u16] = &[200, 400, 401, 403, 404, 500, 502];
const OP_START_RUN: &[u16] = &[202, 400, 401, 403, 404, 409, 500, 502];
const OP_GET_RUN: &[u16] = &[200, 400, 401, 403, 404, 500, 502];
const OP_CANCEL_RUN: &[u16] = &[200, 400, 401, 403, 404, 500, 502];
const OP_EVENTS: &[u16] = &[200, 400, 401, 403, 404, 500, 502];
const OP_LIST_SHARES: &[u16] = &[200, 401, 403, 404, 500, 502];
const OP_CREATE_SHARE: &[u16] = &[201, 400, 401, 403, 404, 500, 502];
const OP_CREATE_SHARE_TOKEN: &[u16] = &[201, 400, 401, 403, 404, 500, 502, 504];
const OP_SYNC_WS: &[u16] = &[101, 400, 401, 403, 404, 500, 502];
const OP_REVOKE_SHARE: &[u16] = &[204, 401, 403, 404, 500, 502];
const OP_CREATE_CELL: &[u16] = &[201, 400, 401, 403, 404, 500, 502];
const OP_UPDATE_CELL: &[u16] = &[200, 400, 401, 403, 404, 409, 500, 502];
const OP_DELETE_CELL: &[u16] = &[204, 400, 401, 403, 404, 409, 500, 502];
const OP_MOVE_CELL: &[u16] = &[200, 400, 401, 403, 404, 409, 500, 502];
const OP_LOCK_CELL: &[u16] = &[200, 400, 401, 403, 404, 409, 500, 502];
const OP_UNLOCK_CELL: &[u16] = &[200, 400, 401, 403, 404, 409, 500, 502];
const OP_UPDATE_PRESENCE: &[u16] = &[200, 400, 401, 403, 404, 500, 502];
const OP_LEAVE_PRESENCE: &[u16] = &[204, 400, 401, 403, 404, 500, 502];
const OP_WAIT_RUN: &[u16] = &[200, 400, 401, 403, 404, 429, 500, 502];

fn finish(r: ApiResult<Response>, documented: &[u16]) -> Response {
    match r {
        Ok(resp) => resp,
        Err(e) => e.documented(documented).into_response(),
    }
}

// ------------------------------------------------------------------ request parsing

/// The raw request body; size-limit rejections keep the Error shape.
pub struct RawBody(pub Bytes);

impl<S: Send + Sync> FromRequest<S> for RawBody {
    type Rejection = ApiError;
    async fn from_request(req: Request, state: &S) -> Result<Self, ApiError> {
        Bytes::from_request(req, state)
            .await
            .map(RawBody)
            .map_err(|r| ApiError::new(StatusCode::BAD_REQUEST, "bad_request", r.body_text()))
    }
}

/// JSON body validation: any failure is `400 bad_request` with `data.errors` (never 422).
fn parse_json<T: DeserializeOwned>(body: &[u8]) -> ApiResult<T> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Err(ApiError::invalid("a JSON request body is required"));
    }
    serde_json::from_slice(body).map_err(|e| ApiError::invalid(e.to_string()))
}

fn query(uri: &Uri) -> ApiResult<BTreeMap<String, String>> {
    let q = uri.query().unwrap_or("");
    let pairs: Vec<(String, String)> =
        serde_urlencoded::from_str(q).map_err(|e| ApiError::invalid(format!("query string: {e}")))?;
    Ok(pairs.into_iter().collect())
}

fn flag(q: &BTreeMap<String, String>, name: &str) -> ApiResult<bool> {
    match q.get(name).map(|v| v.to_ascii_lowercase()) {
        None => Ok(false),
        Some(v) => match v.as_str() {
            "true" | "1" | "yes" | "on" => Ok(true),
            "false" | "0" | "no" | "off" => Ok(false),
            _ => Err(ApiError::invalid(format!("{name}: expected a boolean"))),
        },
    }
}

/// `limit`-style integers are lenient (prototype and pytest oracle): an unparsable value
/// falls back to the default and out-of-range values are clamped.
fn clamp(q: &BTreeMap<String, String>, name: &str, default: i64, lo: i64, hi: i64) -> i64 {
    q.get(name).and_then(|v| v.trim().parse::<i64>().ok()).unwrap_or(default).clamp(lo, hi)
}

// ------------------------------------------------------------------ access checks

fn check_id(p: &Principal, kernel_id: &str) -> ApiResult<()> {
    if util::is_kernel_id(kernel_id) && p.can_see(kernel_id) {
        Ok(())
    } else {
        Err(ApiError::not_found(format!("no such kernel: {kernel_id}")))
    }
}

fn require(p: &Principal, cap: Capability) -> ApiResult<()> {
    if p.has(cap) {
        Ok(())
    } else {
        Err(ApiError::forbidden(format!("capability {} required", cap.as_str())))
    }
}

/// The 2025 request argument `user_permission` (SPEC FR-A3): when given it names the capability
/// the operation needs. Any other value is `400`; the token's set decides allow or deny.
fn check_user_permission(given: Option<&str>, need: Capability) -> ApiResult<()> {
    match given {
        None => Ok(()),
        Some(g) if g == need.as_str() => Ok(()),
        Some(g) => Err(ApiError::invalid(format!(
            "user_permission: expected {} for this operation, got {g}",
            need.as_str()
        ))),
    }
}

/// `capabilities` of a request body: a non-empty list of the five names, nothing else.
fn parse_capabilities(names: &[String]) -> ApiResult<Caps> {
    Caps::from_names(names).ok_or_else(|| {
        ApiError::invalid("capabilities: expected a non-empty list of read, history, execute, edit, manage")
    })
}

/// `user_permission` from a JSON body that is optional as a whole (`null`, empty or not an
/// object counts as absent here; the operation's own parsing reports malformed bodies).
fn body_user_permission(body: &[u8]) -> Option<String> {
    serde_json::from_slice::<Value>(body).ok()?.get("user_permission")?.as_str().map(String::from)
}

async fn visible(st: &AppState, p: &Principal, kernel_id: &str) -> ApiResult<KernelInfo> {
    check_id(p, kernel_id)?;
    Ok(st.backend.get(kernel_id).await?)
}

async fn call(st: &AppState, kernel_id: &str, method: &str, params: Value) -> ApiResult<Value> {
    Ok(st.backend.request(kernel_id, method, params).await?)
}

/// The OpenAPI `Kernel` object.
pub fn kernel_json(k: &KernelInfo) -> Value {
    let mut v = serde_json::to_value(k).unwrap_or_else(|_| json!({}));
    if let Value::Object(m) = &mut v {
        m.entry("run_id").or_insert(Value::Null);
        let empty = m.get("runs_dir").and_then(Value::as_str).is_none_or(str::is_empty);
        if empty {
            m.insert("runs_dir".into(), Value::String(util::runs_dir_for(&k.path)));
        }
    }
    v
}

fn ok_json(status: StatusCode, v: Value) -> ApiResult<Response> {
    Ok((status, Json(v)).into_response())
}

// ------------------------------------------------------------------ client identity (FR-S4, FR-S6)

const CLIENT_HEADER: &str = "x-darkpyonix-client";
const NICKNAME_HEADER: &str = "x-darkpyonix-nickname";
const NICKNAME_MAX: usize = 64;

/// A header as UTF-8 (nicknames are device names and need not be ASCII), trimmed, non-empty.
fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get(name)
        .and_then(|v| std::str::from_utf8(v.as_bytes()).ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn check_client_id(id: &str) -> ApiResult<()> {
    if util::is_client_id(id) {
        Ok(())
    } else {
        Err(ApiError::invalid("client id: expected ^[A-Za-z0-9_-]{8,64}$"))
    }
}

fn check_nickname(nickname: Option<&str>) -> ApiResult<()> {
    match nickname {
        Some(n) if n.chars().count() > NICKNAME_MAX => Err(ApiError::invalid("nickname: at most 64 characters")),
        _ => Ok(()),
    }
}

/// The PROTOCOL §4 `client` object: `{client_id, nickname, user, avatar?, capabilities}`.
/// The user is the OS user for the master token and the share label (or `guest`) for a
/// share token; the avatar is the last one this client gave with `updatePresence`.
pub fn client_value(
    st: &AppState,
    p: &Principal,
    kernel_id: &str,
    client_id: Option<&str>,
    nickname: Option<&str>,
) -> Value {
    let user = match &p.share_id {
        None => st.os_user.clone(),
        Some(_) => p
            .label
            .as_deref()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .unwrap_or("guest")
            .to_string(),
    };
    let mut c = Map::new();
    if let Some(id) = client_id {
        c.insert("client_id".into(), Value::String(id.to_string()));
    }
    c.insert("nickname".into(), Value::String(nickname.unwrap_or("").to_string()));
    c.insert("user".into(), Value::String(user));
    if let Some(id) = client_id {
        let avatars = st.avatars.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(a) = avatars.get(&(kernel_id.to_string(), id.to_string())) {
            c.insert("avatar".into(), Value::String(a.clone()));
        }
    }
    c.insert("capabilities".into(), json!(p.caps.names()));
    Value::Object(c)
}

/// Client id and nickname from the headers of an operation that needs a client (edits,
/// locks, presence): `400` without a valid client id.
fn client_ident(headers: &HeaderMap) -> ApiResult<(String, Option<String>)> {
    let id = header_str(headers, CLIENT_HEADER)
        .ok_or_else(|| ApiError::invalid("X-DarkPyonix-Client: a client id is required for this operation"))?;
    check_client_id(id)?;
    let nickname = header_str(headers, NICKNAME_HEADER);
    check_nickname(nickname)?;
    Ok((id.to_string(), nickname.map(String::from)))
}

fn required_client(st: &AppState, p: &Principal, kernel_id: &str, headers: &HeaderMap) -> ApiResult<Value> {
    let (id, nickname) = client_ident(headers)?;
    Ok(client_value(st, p, kernel_id, Some(id.as_str()), nickname.as_deref()))
}

/// `client` for run attribution (`started_by` / `interrupted_by`, FR-S6). The client id is
/// optional here (the CLI and agents may not send one) and a malformed one is left out.
fn optional_client(st: &AppState, p: &Principal, kernel_id: &str, headers: &HeaderMap) -> Value {
    let id = header_str(headers, CLIENT_HEADER).filter(|id| util::is_client_id(id));
    let nickname: Option<String> = header_str(headers, NICKNAME_HEADER).map(|n| n.chars().take(NICKNAME_MAX).collect());
    client_value(st, p, kernel_id, id, nickname.as_deref())
}

/// `cell_id` path parameter (`^[A-Za-z0-9_.:-]{1,64}$`); anything else names no cell.
fn check_cell(cell_id: &str) -> ApiResult<()> {
    if util::is_cell_id(cell_id) {
        Ok(())
    } else {
        Err(ApiError::not_found(format!("no such cell: {cell_id}")))
    }
}

/// `result[name]` of a kernel answer.
fn field(res: Value, name: &str) -> ApiResult<Value> {
    match res {
        Value::Object(mut m) => m.remove(name).ok_or_else(|| ApiError::internal(format!("kernel answer has no {name}"))),
        _ => Err(ApiError::internal(format!("kernel answer has no {name}"))),
    }
}

// ------------------------------------------------------------------ System

pub async fn get_health() -> Response {
    Json(json!({"status": "ok", "version": VERSION})).into_response()
}

pub async fn get_manager(State(st): St, Extension(p): Extension<Principal>) -> Response {
    let idle = match st.mode {
        Mode::Ephemeral => st.idle_timeout.map(|d| json!(d.as_secs_f64().round() as u64)),
        Mode::Dedicated => None,
    };
    finish(
        ok_json(
            StatusCode::OK,
            json!({
                "version": VERSION,
                "mode": st.mode.as_str(),
                "pid": st.pid,
                "started_at": st.started_at,
                "idle_timeout": idle.unwrap_or(Value::Null),
                "capabilities": p.caps.names(),
                "host": st.host,
            }),
        ),
        OP_GET_MANAGER,
    )
}

// ------------------------------------------------------------------ Kernels

pub async fn list_kernels(State(st): St, Extension(p): Extension<Principal>, uri: Uri) -> Response {
    let r = async {
        require(&p, Capability::Read)?;
        let refresh = flag(&query(&uri)?, "refresh")?;
        let kernels = st.backend.list(refresh).await?;
        let out: Vec<Value> = kernels.iter().filter(|k| p.can_see(&k.kernel_id)).map(kernel_json).collect();
        ok_json(StatusCode::OK, json!({ "kernels": out }))
    };
    finish(r.await, OP_LIST_KERNELS)
}

#[derive(Deserialize)]
struct StartKernelBody {
    path: String,
    #[serde(default)]
    python: Option<String>,
    #[serde(default)]
    cwd: Option<String>,
    #[serde(default)]
    env: Option<BTreeMap<String, String>>,
}

pub async fn start_kernel(State(st): St, Extension(p): Extension<Principal>, RawBody(body): RawBody) -> Response {
    let r = async {
        require(&p, Capability::Execute)?;
        if p.kernel_id.is_some() {
            return Err(ApiError::forbidden("a token bound to one kernel cannot start kernels"));
        }
        let b: StartKernelBody = parse_json(&body)?;
        if b.path.is_empty() {
            return Err(ApiError::invalid("path: must not be empty"));
        }
        let req = StartKernel { path: b.path, python: b.python, cwd: b.cwd, env: b.env.unwrap_or_default() };
        let ensured = st.backend.ensure(req).await.map_err(|e| {
            // A missing or unusable file is a malformed request for this operation.
            if e.code == "not_found" {
                ApiError::bad_request(e.message)
            } else {
                ApiError::from(e)
            }
        })?;
        let status = if ensured.launched { StatusCode::CREATED } else { StatusCode::OK };
        ok_json(status, kernel_json(&ensured.kernel))
    };
    finish(r.await, OP_START_KERNEL)
}

pub async fn get_kernel(State(st): St, Extension(p): Extension<Principal>, Path(kid): Path<String>) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::Read)?;
        let k = visible(&st, &p, &kid).await?;
        ok_json(StatusCode::OK, kernel_json(&k))
    };
    finish(r.await, OP_GET_KERNEL)
}

/// `force=true`: grace period before the process is killed (contract: 5 seconds).
const FORCE_KILL_GRACE: Duration = Duration::from_secs(5);

pub async fn shutdown_kernel(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path(kid): Path<String>,
    uri: Uri,
) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::Execute)?;
        let force = flag(&query(&uri)?, "force")?;
        visible(&st, &p, &kid).await?;
        match call(&st, &kid, "shutdown", json!({})).await {
            Ok(_) => {}
            Err(e) if force && e.status == StatusCode::BAD_GATEWAY => {}
            Err(e) => return Err(e),
        }
        if force {
            let backend = st.backend.clone();
            let kid = kid.clone();
            tokio::spawn(async move {
                // The only place the manager kills a kernel (INTENT D9): after the grace
                // period, if the kernel is still there.
                let deadline = tokio::time::Instant::now() + FORCE_KILL_GRACE;
                while tokio::time::Instant::now() < deadline {
                    if matches!(backend.get(&kid).await, Err(e) if e.code == "not_found") {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                if let Err(e) = backend.kill(&kid).await {
                    tracing::warn!("force kill of {kid} failed: {e}");
                }
            });
        }
        ok_json(StatusCode::ACCEPTED, json!({"shutting_down": true}))
    };
    finish(r.await, OP_SHUTDOWN)
}

pub async fn interrupt_kernel(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path(kid): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::Execute)?;
        check_user_permission(query(&uri)?.get("user_permission").map(String::as_str), Capability::Execute)?;
        visible(&st, &p, &kid).await?;
        // `interrupted_by` (FR-S6).
        let client = optional_client(&st, &p, &kid, &headers);
        let res = call(&st, &kid, "interrupt", json!({ "client": client })).await?;
        let mut out = Map::new();
        out.insert("interrupted".into(), json!(res.get("interrupted").and_then(Value::as_bool).unwrap_or(false)));
        if let Some(run_id) = res.get("run_id").filter(|v| v.is_string()) {
            out.insert("run_id".into(), run_id.clone());
        }
        ok_json(StatusCode::OK, Value::Object(out))
    };
    finish(r.await, OP_INTERRUPT)
}

/// How long a hard restart waits for the re-executed process to be reachable again.
const RESTART_WAIT: Duration = Duration::from_secs(10);

pub async fn restart_kernel(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path(kid): Path<String>,
    RawBody(body): RawBody,
) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::Execute)?;
        check_user_permission(body_user_permission(&body).as_deref(), Capability::Execute)?;
        let hard = if body.iter().all(u8::is_ascii_whitespace) {
            false
        } else {
            #[derive(Deserialize)]
            struct RestartBody {
                #[serde(default)]
                hard: bool,
            }
            parse_json::<RestartBody>(&body)?.hard
        };
        visible(&st, &p, &kid).await?;
        call(&st, &kid, "restart", json!({ "hard": hard })).await?;
        let deadline = tokio::time::Instant::now() + RESTART_WAIT;
        loop {
            match st.backend.get(&kid).await {
                Ok(k) => return ok_json(StatusCode::OK, kernel_json(&k)),
                Err(e)
                    if hard
                        && matches!(e.code.as_str(), "not_found" | "kernel_unreachable" | "shutting_down")
                        && tokio::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
    };
    finish(r.await, OP_RESTART)
}

pub async fn get_namespace(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path(kid): Path<String>,
    uri: Uri,
) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::History)?;
        let limit = clamp(&query(&uri)?, "limit", 200, 1, 1000);
        visible(&st, &p, &kid).await?;
        let res = call(&st, &kid, "namespace", json!({ "limit": limit })).await?;
        let vars = res.get("variables").cloned().unwrap_or_else(|| json!([]));
        ok_json(StatusCode::OK, json!({ "variables": vars }))
    };
    finish(r.await, OP_NAMESPACE)
}

// ------------------------------------------------------------------ Documents

fn shape_document(mut doc: Value, kernel_id: Option<&str>, outputs: bool) -> Value {
    if let Value::Object(m) = &mut doc {
        if let Some(kid) = kernel_id {
            m.entry("kernel_id").or_insert_with(|| Value::String(kid.to_string()));
        }
        if !outputs {
            if let Some(Value::Array(cells)) = m.get_mut("cells") {
                for c in cells.iter_mut().filter_map(Value::as_object_mut) {
                    c.remove("outputs");
                }
            }
        }
    }
    doc
}

/// FR-S1: the kernel's live document (`doc.snapshot`: cell ids, versions, locks, conflicts,
/// presence, `doc_version`, `seq`) with the latest outputs of the FR-R4 document builder
/// mapped onto its cells. Cells are matched by index and `source_sha256`, then by
/// `source_sha256` anywhere, then by index. Outputs whose source differs from the live cell
/// are marked `stale`. Without a snapshot (a kernel older than PROTOCOL §4) cell ids come
/// from `# @id` or the position and every version is 1.
pub fn merge_snapshot(doc: Value, snap: Option<Value>) -> Value {
    let mut doc = match doc {
        Value::Object(m) => m,
        other => return other,
    };
    let built: Vec<Value> = match doc.remove("cells") {
        Some(Value::Array(c)) => c,
        _ => Vec::new(),
    };
    let Some(snap) = snap else {
        let cells: Vec<Value> = built
            .into_iter()
            .map(|mut c| {
                if let Value::Object(m) = &mut c {
                    let index = m.get("index").and_then(Value::as_u64).unwrap_or(0);
                    let id = m
                        .get("metadata")
                        .and_then(|md| md.get("id"))
                        .and_then(Value::as_str)
                        .map(String::from)
                        .unwrap_or_else(|| format!("i_{index}"));
                    m.entry("cell_id").or_insert(Value::String(id));
                    m.entry("version").or_insert(json!(1));
                    m.entry("lock").or_insert(Value::Null);
                    m.entry("conflict").or_insert(Value::Null);
                }
                c
            })
            .collect();
        doc.insert("cells".into(), Value::Array(cells));
        doc.entry("doc_version").or_insert(json!(0));
        doc.entry("seq").or_insert(json!(0));
        doc.entry("presence").or_insert(json!([]));
        return Value::Object(doc);
    };

    let sha_of = |c: &Value| c.get("source_sha256").and_then(Value::as_str).map(String::from);
    let mut used = vec![false; built.len()];
    let mut cells = Vec::new();
    let snap_cells: Vec<Value> = match snap.get("cells") {
        Some(Value::Array(c)) => c.clone(),
        _ => Vec::new(),
    };
    for (pos, sc) in snap_cells.into_iter().enumerate() {
        let Value::Object(mut cell) = sc else { continue };
        let index = cell.get("index").and_then(Value::as_u64).map(|i| i as usize).unwrap_or(pos);
        let want: Option<String> = cell.get("source_sha256").and_then(Value::as_str).map(String::from);
        let same_source = |j: usize| want.is_some() && sha_of(&built[j]) == want;
        let found = (index < built.len() && !used[index] && same_source(index))
            .then_some(index)
            .or_else(|| (0..built.len()).find(|&j| !used[j] && same_source(j)))
            .or_else(|| (index < built.len() && !used[index]).then_some(index));
        match found {
            Some(j) => {
                used[j] = true;
                let b = &built[j];
                for key in ["outputs", "execution_count", "status", "run_id"] {
                    if let Some(v) = b.get(key) {
                        cell.insert(key.to_string(), v.clone());
                    }
                }
                let built_stale = b.get("stale").and_then(Value::as_bool).unwrap_or(false);
                let has_run = b.get("run_id").is_some_and(|v| !v.is_null());
                let edited = sha_of(b) != want;
                cell.insert("stale".into(), Value::Bool(built_stale || (edited && has_run)));
            }
            None => {
                cell.insert("outputs".into(), json!([]));
                cell.insert("execution_count".into(), Value::Null);
                cell.insert("status".into(), Value::Null);
                cell.insert("stale".into(), Value::Bool(false));
                cell.insert("run_id".into(), Value::Null);
            }
        }
        cell.entry("lock").or_insert(Value::Null);
        cell.entry("conflict").or_insert(Value::Null);
        cells.push(Value::Object(cell));
    }
    doc.insert("cells".into(), Value::Array(cells));
    doc.insert("doc_version".into(), snap.get("doc_version").cloned().unwrap_or(json!(0)));
    doc.insert("seq".into(), snap.get("seq").cloned().unwrap_or(json!(0)));
    doc.insert("presence".into(), snap.get("presence").cloned().unwrap_or(json!([])));
    Value::Object(doc)
}

pub async fn get_kernel_document(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path(kid): Path<String>,
) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::Read)?;
        let k = visible(&st, &p, &kid).await?;
        let outputs = p.has(Capability::History);
        let (snap, doc) =
            tokio::join!(st.backend.request(&kid, "doc.snapshot", json!({})), st.backend.document(&k.path, outputs));
        let doc = doc?;
        let snap = match snap {
            Ok(v) => Some(v),
            // A kernel without the collaborative document (older than PROTOCOL §4).
            Err(e) if e.code == "unknown_method" => None,
            Err(e) => return Err(ApiError::from(e)),
        };
        ok_json(StatusCode::OK, shape_document(merge_snapshot(doc, snap), Some(&kid), outputs))
    };
    finish(r.await, OP_KERNEL_DOCUMENT)
}

pub async fn get_document(State(st): St, Extension(p): Extension<Principal>, uri: Uri) -> Response {
    let r = async {
        require(&p, Capability::Read)?;
        if p.kernel_id.is_some() {
            return Err(ApiError::forbidden("a token bound to one kernel cannot read files by path"));
        }
        let q = query(&uri)?;
        let path = q.get("path").filter(|s| !s.is_empty()).ok_or_else(|| ApiError::invalid("path: required"))?;
        if !(path.ends_with(".py") || path.ends_with(".pynb")) {
            return Err(ApiError::bad_request(format!("not a .py or .pynb file: {path}")));
        }
        if !std::path::Path::new(path).is_file() {
            return Err(ApiError::not_found(format!("no such file: {path}")));
        }
        let doc = st.backend.document(path, true).await?;
        // No kernel, so no live state: the Document fields of FR-S1 get their defaults.
        ok_json(StatusCode::OK, shape_document(merge_snapshot(doc, None), None, true))
    };
    finish(r.await, OP_DOCUMENT)
}

// ------------------------------------------------------------------ Runs

pub async fn list_runs(State(st): St, Extension(p): Extension<Principal>, Path(kid): Path<String>, uri: Uri) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::History)?;
        let limit = clamp(&query(&uri)?, "limit", 20, 1, 500);
        visible(&st, &p, &kid).await?;
        let res = call(&st, &kid, "runs.list", json!({ "limit": limit })).await?;
        let runs = res.get("runs").cloned().unwrap_or_else(|| json!([]));
        ok_json(StatusCode::OK, json!({ "runs": runs }))
    };
    finish(r.await, OP_LIST_RUNS)
}

#[derive(Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
enum RunMode {
    All,
    Cells,
}

#[derive(Deserialize, serde::Serialize, Default)]
#[serde(rename_all = "lowercase")]
enum OnBusy {
    #[default]
    Reject,
    Queue,
}

#[derive(Deserialize)]
struct RunBody {
    mode: RunMode,
    #[serde(default)]
    cells: Option<Vec<u64>>,
    #[serde(default)]
    source: Option<String>,
    #[serde(default)]
    params: Option<Map<String, Value>>,
    #[serde(default)]
    on_busy: Option<OnBusy>,
    /// Alternative to `cells` (FR-S6).
    #[serde(default)]
    cell_ids: Option<Vec<String>>,
}

pub async fn start_run(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path(kid): Path<String>,
    headers: HeaderMap,
    RawBody(body): RawBody,
) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::Execute)?;
        check_user_permission(body_user_permission(&body).as_deref(), Capability::Execute)?;
        let b: RunBody = parse_json(&body)?;
        if b.cells.is_some() && b.cell_ids.is_some() {
            return Err(ApiError::invalid("cells, cell_ids: give one of them, not both"));
        }
        let has_cells = b.cells.as_ref().is_some_and(|c| !c.is_empty()) || b.cell_ids.as_ref().is_some_and(|c| !c.is_empty());
        if matches!(b.mode, RunMode::Cells) && !has_cells {
            return Err(ApiError::invalid("cells: mode 'cells' needs a non-empty 'cells' or 'cell_ids' list"));
        }
        visible(&st, &p, &kid).await?;
        let mut params = Map::new();
        params.insert("mode".into(), serde_json::to_value(&b.mode).unwrap_or_default());
        if let Some(c) = b.cells {
            params.insert("cells".into(), json!(c));
        }
        if let Some(ids) = b.cell_ids {
            params.insert("cell_ids".into(), json!(ids));
        }
        if let Some(s) = b.source {
            params.insert("source".into(), Value::String(s));
        }
        if let Some(pm) = b.params {
            params.insert("params".into(), Value::Object(pm));
        }
        params.insert("on_busy".into(), serde_json::to_value(b.on_busy.unwrap_or_default()).unwrap_or_default());
        // `started_by` (FR-S6).
        params.insert("client".into(), optional_client(&st, &p, &kid, &headers));
        let res = call(&st, &kid, "run", Value::Object(params)).await?;
        ok_json(StatusCode::ACCEPTED, res)
    };
    finish(r.await, OP_START_RUN)
}

fn check_run_ref(run_ref: &str) -> ApiResult<()> {
    if util::is_run_id(run_ref) || run_ref == "latest" || run_ref == "current" {
        Ok(())
    } else {
        Err(ApiError::not_found(format!("no such run: {run_ref}")))
    }
}

/// `RunSummary` from a session record read as one run: `metadata.darkpyonix` (FR-R1).
pub fn run_summary(nb: &Value, runs_dir: &str) -> Value {
    let meta = nb.pointer("/metadata/darkpyonix").cloned().unwrap_or_else(|| json!({}));
    let mut out = Map::new();
    for k in ["run_id", "session_id", "status", "mode", "started_at"] {
        out.insert(k.into(), meta.get(k).cloned().unwrap_or(Value::Null));
    }
    for k in ["cells", "params", "ended_at", "duration"] {
        if let Some(v) = meta.get(k) {
            out.insert(k.into(), v.clone());
        }
    }
    if out.get("duration").is_none_or(Value::is_null) {
        let t = |k: &str| meta.get(k).and_then(Value::as_str).and_then(util::parse_datetime);
        if let (Some(t0), Some(t1)) = (t("started_at"), t("ended_at")) {
            out.insert("duration".into(), json!((t1 - t0).as_seconds_f64()));
        }
    }
    if let Some(session_id) = out.get("session_id").and_then(Value::as_str) {
        let path = std::path::Path::new(runs_dir).join(format!("{session_id}.ipynb"));
        out.insert("path".into(), Value::String(path.to_string_lossy().into_owned()));
    }
    Value::Object(out)
}

pub async fn get_run(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path((kid, run_ref)): Path<(String, String)>,
    uri: Uri,
) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::History)?;
        check_run_ref(&run_ref)?;
        let summary = match query(&uri)?.get("format").map(String::as_str) {
            None | Some("ipynb") => false,
            Some("summary") => true,
            Some(other) => return Err(ApiError::invalid(format!("format: expected ipynb or summary, got {other}"))),
        };
        let k = visible(&st, &p, &kid).await?;
        let nb = call(&st, &kid, "runs.get", json!({ "run_id": run_ref })).await?;
        if !nb.is_object() {
            return Err(ApiError::not_found(format!("no such run: {run_ref}")));
        }
        if summary {
            let runs_dir = if k.runs_dir.is_empty() { util::runs_dir_for(&k.path) } else { k.runs_dir.clone() };
            return ok_json(StatusCode::OK, run_summary(&nb, &runs_dir));
        }
        ok_json(StatusCode::OK, nb)
    };
    finish(r.await, OP_GET_RUN)
}

pub async fn cancel_run(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path((kid, run_ref)): Path<(String, String)>,
) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::Execute)?;
        check_run_ref(&run_ref)?;
        visible(&st, &p, &kid).await?;
        if !util::is_run_id(&run_ref) {
            // `latest` has finished and `current` is executing; neither is queued.
            return ok_json(StatusCode::OK, json!({"cancelled": false}));
        }
        let res = call(&st, &kid, "cancel", json!({ "run_id": run_ref })).await?;
        let cancelled = res.get("cancelled").and_then(Value::as_bool).unwrap_or(false);
        ok_json(StatusCode::OK, json!({ "cancelled": cancelled }))
    };
    finish(r.await, OP_CANCEL_RUN)
}

// ------------------------------------------------------------------ Events

pub async fn stream_events(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path(kid): Path<String>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::Read)?;
        let q = query(&uri)?;
        // Last-Event-ID takes precedence over ?since=.
        let from_header = headers
            .get("last-event-id")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.trim().parse::<u64>().ok());
        let since = match from_header {
            Some(s) => Some(s),
            None => match q.get("since") {
                None => None,
                Some(v) => Some(
                    v.trim().parse::<u64>().map_err(|_| ApiError::invalid("since: expected an integer >= 0"))?,
                ),
            },
        };
        // FR-S4: with a client id (query, since EventSource cannot set headers, or header)
        // the stream keeps the client present.
        let client_id = q
            .get("client_id")
            .map(|v| v.trim())
            .filter(|v| !v.is_empty())
            .or_else(|| header_str(&headers, CLIENT_HEADER))
            .map(String::from);
        let nickname = q
            .get("nickname")
            .map(|v| v.trim())
            .filter(|v| !v.is_empty())
            .or_else(|| header_str(&headers, NICKNAME_HEADER))
            .map(String::from);
        if let Some(id) = &client_id {
            check_client_id(id)?;
        }
        check_nickname(nickname.as_deref())?;
        if st.backend.supports_handoff() {
            // FR-M6: the kernel answers; this connection (TLS, HTTP/2, tunnel) is pumped.
            let plan = plan_handoff(&st, &p, HandoffKind::Events, &kid, None, &uri, &headers).await?;
            return crate::handoff::pump_response(&st, plan, &uri, &headers, None).await;
        }
        let events = st.backend.subscribe(&kid, since).await?;
        let hide_outputs = !p.has(Capability::History);
        let guard = client_id.map(|id| {
            let task = tokio::spawn(presence_heartbeat(st.clone(), p.clone(), kid.clone(), id, nickname));
            sse::AbortOnDrop(task.abort_handle())
        });
        Ok(sse::response(events, &kid, hide_outputs, st.sse_keepalive, st.shutdown.clone(), guard))
    };
    finish(r.await, OP_EVENTS)
}

/// The 2025 WebSocket sync (SPEC FR-S9): the kernel answers the upgrade. Plain TCP connections
/// are handed off before they get here (handoff.rs); this handler serves TLS, HTTP/2 and tunnels
/// through the socket pair pump.
pub async fn sync_ws(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path(kid): Path<String>,
    headers: HeaderMap,
    uri: Uri,
    mut req: axum::extract::Request,
) -> Response {
    let upgrade = req.extensions_mut().remove::<hyper::upgrade::OnUpgrade>();
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::Read)?;
        let wants_ws = headers
            .get(axum::http::header::UPGRADE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
        if !wants_ws || !headers.contains_key("sec-websocket-key") {
            return Err(ApiError::invalid("a WebSocket upgrade request is required (Upgrade, Sec-WebSocket-Key)"));
        }
        if !st.backend.supports_handoff() {
            return Err(ApiError::internal("the WebSocket sync needs a backend that can hand off streams"));
        }
        let plan = plan_handoff(&st, &p, HandoffKind::Ws, &kid, None, &uri, &headers).await?;
        crate::handoff::pump_response(&st, plan, &uri, &headers, upgrade).await
    };
    finish(r.await, OP_SYNC_WS)
}

/// `presence.update {client}` now and every `presence_heartbeat` until aborted (the event
/// stream closed). The kernel lets the client leave 30 s after the last one (FR-S4).
async fn presence_heartbeat(st: Arc<AppState>, p: Principal, kid: String, client_id: String, nickname: Option<String>) {
    loop {
        // Rebuilt each time so an avatar set later with updatePresence is kept.
        let client = client_value(&st, &p, &kid, Some(client_id.as_str()), nickname.as_deref());
        if let Err(e) = st.backend.request(&kid, "presence.update", json!({ "client": client })).await {
            tracing::debug!("presence heartbeat of {client_id} on {kid} failed: {e}");
        }
        tokio::time::sleep(st.presence_heartbeat).await;
    }
}

// ------------------------------------------------------------------ Manager password and tokens (FR-A4, FR-A6)

const OP_LOGIN: &[u16] = &[200, 400, 401, 403, 429, 500];
const OP_SET_PASSWORD: &[u16] = &[200, 400, 401, 403, 500];
const OP_RESET_MASTER: &[u16] = &[200, 400, 401, 403, 429, 500];
const OP_RESET_SHARED: &[u16] = &[200, 400, 401, 403, 500];
const OP_INITIAL_TOKEN: &[u16] = &[201, 400, 404, 500, 502, 504];
const OP_KERNEL_LOGIN: &[u16] = &[200, 400, 401, 403, 404, 429, 500, 502, 504];
const OP_VERIFY_TOKEN: &[u16] = &[200, 401, 403, 404, 500, 502, 504];

fn base64_decode(s: &str) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let mut acc: u32 = 0;
    let mut bits: u32 = 0;
    for c in s.trim_end_matches('=').bytes() {
        let v: u32 = match c {
            b'A'..=b'Z' => u32::from(c - b'A'),
            b'a'..=b'z' => u32::from(c - b'a') + 26,
            b'0'..=b'9' => u32::from(c - b'0') + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        acc = ((acc << 6) | v) & 0xffff;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((acc >> bits) & 0xff) as u8);
        }
    }
    Some(out)
}

/// The password of `Authorization: Basic base64(user:password)`; the user name is ignored.
fn basic_password(headers: &HeaderMap) -> Option<String> {
    let v = headers.get(axum::http::header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, rest) = v.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("basic") {
        return None;
    }
    let raw = String::from_utf8(base64_decode(rest.trim())?).ok()?;
    raw.split_once(':').map(|(_, password)| password.to_string())
}

fn ephemeral_forbidden() -> ApiError {
    ApiError::forbidden("an ephemeral manager has no password; use a dedicated manager (FR-A4)")
}

fn password_not_set() -> ApiError {
    ApiError::new(StatusCode::BAD_REQUEST, "password_not_set", "this manager has no password yet")
}

/// Checks `password` against the manager's. PBKDF2 is slow, so it runs off the async threads.
/// Wrong passwords are delayed exponentially (FR-A4): while locked the answer is `429` and no hash runs.
async fn check_pw(st: &Arc<AppState>, password: String) -> ApiResult<()> {
    st.auth.limiter.begin().map_err(ApiError::too_many_attempts)?;
    let st2 = st.clone();
    let check = tokio::task::spawn_blocking(move || st2.auth.check_password(&password))
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    match check {
        PasswordCheck::Ok => {
            st.auth.limiter.reset();
            Ok(())
        }
        PasswordCheck::NotSet => {
            st.auth.limiter.reset();
            Err(password_not_set())
        }
        PasswordCheck::Wrong => {
            st.auth.limiter.failed();
            Err(ApiError::unauthorized())
        }
    }
}

/// `Authorization: Basic` with the manager's password (login and master token reset).
async fn check_basic(st: &Arc<AppState>, headers: &HeaderMap) -> ApiResult<()> {
    let Some(password) = basic_password(headers) else { return Err(ApiError::unauthorized()) };
    if st.mode == Mode::Ephemeral {
        return Err(ephemeral_forbidden());
    }
    check_pw(st, password).await
}

pub async fn login(State(st): St, headers: HeaderMap) -> Response {
    let r = async {
        check_basic(&st, &headers).await?;
        let token = st.auth.login_master().map_err(|e| ApiError::internal(e.to_string()))?;
        ok_json(StatusCode::OK, json!({ "token": token }))
    };
    finish(r.await, OP_LOGIN)
}

#[derive(Deserialize)]
struct PasswordBody {
    password: String,
}

pub async fn set_password(State(st): St, Extension(p): Extension<Principal>, RawBody(body): RawBody) -> Response {
    let r = async {
        if st.mode == Mode::Ephemeral {
            return Err(ephemeral_forbidden());
        }
        // The master token always; an initial token only for the first password (FR-A4).
        if !(p.master || (p.initial && !st.auth.password_set())) {
            return Err(ApiError::forbidden("the master token sets the password; an initial token only the first one"));
        }
        let b: PasswordBody = parse_json(&body)?;
        if b.password.is_empty() {
            return Err(ApiError::invalid("password: must not be empty"));
        }
        let st2 = st.clone();
        tokio::task::spawn_blocking(move || st2.auth.set_password(&b.password))
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?
            .map_err(|e| ApiError::internal(e.to_string()))?;
        ok_json(StatusCode::OK, json!({ "message": "Password set successfully" }))
    };
    finish(r.await, OP_SET_PASSWORD)
}

pub async fn reset_master_token(State(st): St, headers: HeaderMap) -> Response {
    let r = async {
        check_basic(&st, &headers).await?;
        let token = st.auth.rotate_master().map_err(|e| ApiError::internal(e.to_string()))?;
        ok_json(StatusCode::OK, json!({ "token": token }))
    };
    finish(r.await, OP_RESET_MASTER)
}

pub async fn reset_shared_token(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path(token_type): Path<String>,
) -> Response {
    let r = async {
        if st.mode == Mode::Ephemeral {
            return Err(ephemeral_forbidden());
        }
        if !p.master {
            return Err(ApiError::forbidden("the master token resets shared tokens"));
        }
        let caps = auth::parse_token_type(&token_type).ok_or_else(|| {
            ApiError::invalid("token_type: capability names joined by +, in the order read, history, execute, edit, manage")
        })?;
        let store = st.auth.shares.as_ref().ok_or_else(ephemeral_forbidden)?;
        let old_ids = store.active_shared_ids(&token_type).map_err(|e| ApiError::internal(e.to_string()))?;
        let (share_id, token, created_at) =
            store.reset_shared(&token_type).map_err(|e| ApiError::internal(e.to_string()))?;
        // FR-M6: streams opened with the replaced token close, on every kernel (PROTOCOL §3.7.4).
        if st.backend.supports_handoff() && !old_ids.is_empty() {
            for k in st.backend.list(false).await.unwrap_or_default() {
                for old in &old_ids {
                    close_share_streams(&st, &k.kernel_id, old).await;
                }
            }
        }
        ok_json(
            StatusCode::OK,
            json!({
                "share_id": share_id,
                "token_type": token_type,
                "capabilities": caps,
                "token": token,
                "created_at": created_at,
            }),
        )
    };
    finish(r.await, OP_RESET_SHARED)
}

#[derive(Deserialize)]
struct InitialBody {
    #[serde(default)]
    kernel_id: Option<String>,
}

fn issued_token(v: &Value) -> ApiResult<String> {
    v["token"].as_str().map(String::from).ok_or_else(|| ApiError::internal("kernel answer has no token"))
}

pub async fn create_initial_token(State(st): St, Path(kid): Path<String>, RawBody(body): RawBody) -> Response {
    let r = async {
        if !util::is_kernel_id(&kid) {
            return Err(ApiError::bad_request(format!("invalid kernel id: {kid}")));
        }
        if !body.iter().all(u8::is_ascii_whitespace) {
            let b: InitialBody = parse_json(&body)?;
            if b.kernel_id.is_some_and(|k| k != kid) {
                return Err(ApiError::invalid("kernel_id: must equal the path parameter"));
            }
        }
        st.backend.get(&kid).await?;
        let v = call(&st, &kid, "tokens.issue", json!({ "kind": "initial", "capabilities": auth::CAPABILITIES })).await?;
        ok_json(
            StatusCode::CREATED,
            json!({ "token": issued_token(&v)?, "capabilities": auth::CAPABILITIES, "password_required": true }),
        )
    };
    finish(r.await, OP_INITIAL_TOKEN)
}

pub async fn kernel_login(State(st): St, Path(kid): Path<String>, RawBody(body): RawBody) -> Response {
    let r = async {
        if !util::is_kernel_id(&kid) {
            return Err(ApiError::not_found(format!("no such kernel: {kid}")));
        }
        let b: PasswordBody = parse_json(&body)?;
        if st.mode == Mode::Ephemeral {
            return Err(ephemeral_forbidden());
        }
        check_pw(&st, b.password).await?;
        st.backend.get(&kid).await?;
        let v = call(&st, &kid, "tokens.issue", json!({ "kind": "login", "capabilities": auth::CAPABILITIES })).await?;
        ok_json(
            StatusCode::OK,
            json!({ "token": issued_token(&v)?, "kernel_id": kid, "capabilities": auth::CAPABILITIES }),
        )
    };
    finish(r.await, OP_KERNEL_LOGIN)
}

pub async fn verify_token(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path((kid, token)): Path<(String, String)>,
) -> Response {
    let r = async {
        visible(&st, &p, &kid).await?;
        // A share made with `POST /shares` is a manager database record the kernel knows nothing
        // about, so it is checked here. A token of another kernel answers like an unknown one so
        // that it does not reveal that the token exists.
        if let Some(store) = st.auth.shares.as_ref() {
            match store.db_row(&token) {
                auth::DbShare::Live(sp) => {
                    if sp.kernel_id.as_deref() != Some(kid.as_str()) {
                        return Err(ApiError::unauthorized());
                    }
                    return ok_json(
                        StatusCode::OK,
                        json!({
                            "valid": true,
                            "kernel_id": kid,
                            "capabilities": sp.caps.names(),
                            "blacklisted": false,
                            "password_set": st.auth.password_set(),
                        }),
                    );
                }
                auth::DbShare::Revoked { kernel_id } => {
                    if kernel_id != kid {
                        return Err(ApiError::unauthorized());
                    }
                    return Err(ApiError::new(StatusCode::UNAUTHORIZED, "token_revoked", "the token has been revoked"));
                }
                auth::DbShare::Unknown => {}
            }
        }
        let v = call(&st, &kid, "tokens.verify", json!({ "token": token })).await?;
        if v["revoked"].as_bool() == Some(true) {
            return Err(ApiError::new(StatusCode::UNAUTHORIZED, "token_revoked", "the token has been revoked"));
        }
        if v["valid"].as_bool() != Some(true) {
            return Err(ApiError::unauthorized());
        }
        ok_json(
            StatusCode::OK,
            json!({
                "valid": true,
                "kernel_id": kid,
                "capabilities": v["capabilities"],
                "blacklisted": false,
                "password_set": st.auth.password_set(),
            }),
        )
    };
    finish(r.await, OP_VERIFY_TOKEN)
}

// ------------------------------------------------------------------ Sharing

/// A kernel-held share (`tokens.list`) as an OpenAPI `Share`.
fn kernel_share(kid: &str, v: &Value) -> Value {
    json!({
        "share_id": v["share_id"],
        "kernel_id": kid,
        "capabilities": v["capabilities"],
        "label": v["label"],
        "created_at": v["created_at"],
        "expires_at": v["expires_at"],
    })
}

pub async fn list_shares(State(st): St, Extension(p): Extension<Principal>, Path(kid): Path<String>) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::Manage)?;
        let mut shares: Vec<Value> = match &st.auth.shares {
            None => Vec::new(),
            Some(store) => store
                .list(&kid)
                .map_err(|e| ApiError::internal(e.to_string()))?
                .iter()
                .map(|s| serde_json::to_value(s).unwrap_or_default())
                .collect(),
        };
        if st.auth.shares.is_some() {
            // Kernel-held shares (tokens/share, PROTOCOL §6); a kernel that cannot answer adds none.
            if let Ok(v) = st.backend.request(&kid, "tokens.list", json!({})).await {
                if let Some(list) = v["shares"].as_array() {
                    shares.extend(list.iter().filter(|t| t["revoked_at"].is_null()).map(|t| kernel_share(&kid, t)));
                }
            }
        }
        ok_json(StatusCode::OK, json!({ "shares": shares }))
    };
    finish(r.await, OP_LIST_SHARES)
}

#[derive(Deserialize)]
struct ShareBody {
    capabilities: Vec<String>,
    #[serde(default)]
    label: Option<String>,
    #[serde(default)]
    expires_at: Option<String>,
    #[serde(default)]
    user_permission: Option<String>,
    /// `tokens/share` only: the 2025 body field, must equal the path parameter.
    #[serde(default)]
    kernel_id: Option<String>,
}

pub async fn create_share(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path(kid): Path<String>,
    RawBody(body): RawBody,
) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::Manage)?;
        let Some(store) = &st.auth.shares else {
            return Err(ApiError::forbidden("share tokens need a dedicated manager (FR-A3)"));
        };
        let b: ShareBody = parse_json(&body)?;
        check_user_permission(b.user_permission.as_deref(), Capability::Manage)?;
        let caps = parse_capabilities(&b.capabilities)?;
        if b.label.as_ref().is_some_and(|l| l.chars().count() > 120) {
            return Err(ApiError::invalid("label: at most 120 characters"));
        }
        let expires = match &b.expires_at {
            None => None,
            Some(s) => Some(util::parse_datetime(s).ok_or_else(|| ApiError::invalid("expires_at: expected RFC 3339 date-time"))?),
        };
        visible(&st, &p, &kid).await?;
        let (share, token) =
            store.create(&kid, caps, b.label, expires).map_err(|e| ApiError::internal(e.to_string()))?;
        let mut v = serde_json::to_value(&share).unwrap_or_default();
        if let Value::Object(m) = &mut v {
            let url = format!("{}/{}#{}", st.share_base.trim_end_matches('/'), share.share_id, token);
            m.insert("token".into(), Value::String(token));
            m.insert("url".into(), Value::String(url));
        }
        ok_json(StatusCode::CREATED, v)
    };
    finish(r.await, OP_CREATE_SHARE)
}

/// The 2025 `POST /kernels/{kernel_id}/tokens/share`: the kernel issues and holds the token, so
/// it works through any manager (SPEC FR-A6, PROTOCOL §6).
pub async fn create_share_token(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path(kid): Path<String>,
    RawBody(body): RawBody,
) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::Manage)?;
        if st.auth.shares.is_none() {
            return Err(ApiError::forbidden("share tokens need a dedicated manager (FR-A3)"));
        }
        let b: ShareBody = parse_json(&body)?;
        check_user_permission(b.user_permission.as_deref(), Capability::Manage)?;
        if b.kernel_id.as_deref().is_some_and(|k| k != kid) {
            return Err(ApiError::invalid("kernel_id: must equal the kernel in the path"));
        }
        let caps = parse_capabilities(&b.capabilities)?;
        if b.label.as_ref().is_some_and(|l| l.chars().count() > 120) {
            return Err(ApiError::invalid("label: at most 120 characters"));
        }
        if let Some(s) = &b.expires_at {
            util::parse_datetime(s).ok_or_else(|| ApiError::invalid("expires_at: expected RFC 3339 date-time"))?;
        }
        visible(&st, &p, &kid).await?;
        let mut params = Map::new();
        params.insert("kind".into(), json!("share"));
        params.insert("capabilities".into(), json!(caps.names()));
        if let Some(l) = &b.label {
            params.insert("label".into(), Value::String(l.clone()));
        }
        if let Some(e) = &b.expires_at {
            params.insert("expires_at".into(), Value::String(e.clone()));
        }
        let v = call(&st, &kid, "tokens.issue", Value::Object(params)).await?;
        let token = issued_token(&v)?;
        let share_id = v["share_id"]
            .as_str()
            .ok_or_else(|| ApiError::internal("kernel answer has no share_id"))?
            .to_string();
        let url = format!("{}/{}#{}", st.share_base.trim_end_matches('/'), share_id, token);
        ok_json(
            StatusCode::CREATED,
            json!({
                "share_id": share_id,
                "share_token": token,
                "capabilities": caps.names(),
                "share_url": url,
            }),
        )
    };
    finish(r.await, OP_CREATE_SHARE_TOKEN)
}

pub async fn revoke_share(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path((kid, share_id)): Path<(String, String)>,
) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::Manage)?;
        let gone = ApiError::not_found(format!("no such share: {share_id}"));
        let Some(store) = &st.auth.shares else { return Err(gone) };
        if !util::is_share_id(&share_id) {
            return Err(gone);
        }
        if !store.revoke(&kid, &share_id).map_err(|e| ApiError::internal(e.to_string()))? {
            // Not a manager share: maybe one the kernel holds (tokens/share). The kernel closes
            // its streams itself when it revokes.
            let v = call(&st, &kid, "tokens.revoke", json!({ "share_id": share_id })).await.map_err(|_| {
                ApiError::not_found(format!("no such share: {share_id}"))
            })?;
            if v["revoked"].as_u64().unwrap_or(0) == 0 {
                return Err(gone);
            }
            return Ok(StatusCode::NO_CONTENT.into_response());
        }
        close_share_streams(&st, &kid, &share_id).await;
        Ok(StatusCode::NO_CONTENT.into_response())
    };
    finish(r.await, OP_REVOKE_SHARE)
}

// ------------------------------------------------------------------ Collaborative document (FR-S1..S5, S8)

/// `CellEdit` plus `after`/`before` (createCell) and `base_version` (updateCell).
#[derive(Deserialize)]
struct CellEditBody {
    #[serde(default, rename = "type")]
    kind: Option<String>,
    #[serde(default)]
    source: Option<String>,
    #[serde(default)]
    metadata: Option<Map<String, Value>>,
    #[serde(default)]
    after: Option<String>,
    #[serde(default)]
    before: Option<String>,
    #[serde(default)]
    base_version: Option<i64>,
    /// Absent = unchanged, `null` = clear (PROTOCOL §4); hence the double Option.
    #[serde(default, deserialize_with = "present")]
    title: Option<Option<String>>,
}

/// Deserialize a field that is present (possibly `null`) into `Some(..)`.
fn present<'de, D, T>(d: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(d).map(Some)
}

const REQUEST_HEADER: &str = "x-darkpyonix-request";

/// Copy `X-DarkPyonix-Request` into the kernel params as `request_id` (PROTOCOL §4).
fn with_rid(mut v: Value, headers: &HeaderMap) -> Value {
    if let (Some(rid), Value::Object(m)) = (headers.get(REQUEST_HEADER).and_then(|h| h.to_str().ok()), &mut v) {
        if !rid.is_empty() {
            m.insert("request_id".into(), Value::String(rid.to_string()));
        }
    }
    v
}

/// `{client, type?, source?, metadata?}` for `doc.cell.create` / `doc.cell.update`.
fn edit_params(client: Value, b: &CellEditBody) -> Map<String, Value> {
    let mut m = Map::new();
    m.insert("client".into(), client);
    if let Some(t) = &b.kind {
        m.insert("type".into(), Value::String(t.clone()));
    }
    if let Some(src) = &b.source {
        m.insert("source".into(), Value::String(src.clone()));
    }
    if let Some(md) = &b.metadata {
        m.insert("metadata".into(), Value::Object(md.clone()));
    }
    if let Some(t) = &b.title {
        m.insert("title".into(), t.clone().map(Value::String).unwrap_or(Value::Null));
    }
    m
}

pub async fn create_cell(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path(kid): Path<String>,
    headers: HeaderMap,
    RawBody(body): RawBody,
) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::Edit)?;
        check_user_permission(body_user_permission(&body).as_deref(), Capability::Edit)?;
        let client = required_client(&st, &p, &kid, &headers)?;
        let b: CellEditBody = parse_json(&body)?;
        if b.after.is_some() && b.before.is_some() {
            return Err(ApiError::invalid("after, before: give one of them, not both"));
        }
        visible(&st, &p, &kid).await?;
        let mut params = edit_params(client, &b);
        if let Some(a) = &b.after {
            params.insert("after".into(), Value::String(a.clone()));
        }
        if let Some(bf) = &b.before {
            params.insert("before".into(), Value::String(bf.clone()));
        }
        let res = call(&st, &kid, "doc.cell.create", with_rid(Value::Object(params), &headers)).await?;
        ok_json(StatusCode::CREATED, field(res, "cell")?)
    };
    finish(r.await, OP_CREATE_CELL)
}

pub async fn update_cell(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path((kid, cell_id)): Path<(String, String)>,
    headers: HeaderMap,
    RawBody(body): RawBody,
) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::Edit)?;
        check_user_permission(body_user_permission(&body).as_deref(), Capability::Edit)?;
        check_cell(&cell_id)?;
        let client = required_client(&st, &p, &kid, &headers)?;
        let b: CellEditBody = parse_json(&body)?;
        let base = b.base_version.ok_or_else(|| ApiError::invalid("base_version: required"))?;
        visible(&st, &p, &kid).await?;
        let mut params = edit_params(client, &b);
        params.insert("cell_id".into(), Value::String(cell_id.clone()));
        params.insert("base_version".into(), json!(base));
        let res = call(&st, &kid, "doc.cell.update", with_rid(Value::Object(params), &headers)).await?;
        ok_json(StatusCode::OK, field(res, "cell")?)
    };
    finish(r.await, OP_UPDATE_CELL)
}

pub async fn delete_cell(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path((kid, cell_id)): Path<(String, String)>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::Edit)?;
        check_cell(&cell_id)?;
        let client = required_client(&st, &p, &kid, &headers)?;
        let base = query(&uri)?
            .get("base_version")
            .ok_or_else(|| ApiError::invalid("base_version: required"))?
            .trim()
            .parse::<i64>()
            .map_err(|_| ApiError::invalid("base_version: expected an integer"))?;
        visible(&st, &p, &kid).await?;
        call(
            &st,
            &kid,
            "doc.cell.delete",
            with_rid(json!({ "client": client, "cell_id": cell_id, "base_version": base }), &headers),
        )
        .await?;
        Ok(StatusCode::NO_CONTENT.into_response())
    };
    finish(r.await, OP_DELETE_CELL)
}

pub async fn move_cell(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path((kid, cell_id)): Path<(String, String)>,
    headers: HeaderMap,
    RawBody(body): RawBody,
) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::Edit)?;
        check_user_permission(body_user_permission(&body).as_deref(), Capability::Edit)?;
        check_cell(&cell_id)?;
        let client = required_client(&st, &p, &kid, &headers)?;
        #[derive(Deserialize)]
        struct MoveBody {
            to_index: i64,
        }
        let b: MoveBody = parse_json(&body)?;
        if b.to_index < 1 {
            return Err(ApiError::invalid("to_index: must be >= 1 (the preamble stays first)"));
        }
        visible(&st, &p, &kid).await?;
        let res = call(
            &st,
            &kid,
            "doc.cell.move",
            with_rid(json!({ "client": client, "cell_id": cell_id, "to_index": b.to_index }), &headers),
        )
        .await?;
        ok_json(StatusCode::OK, field(res, "cell")?)
    };
    finish(r.await, OP_MOVE_CELL)
}

pub async fn lock_cell(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path((kid, cell_id)): Path<(String, String)>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::Edit)?;
        check_user_permission(query(&uri)?.get("user_permission").map(String::as_str), Capability::Edit)?;
        check_cell(&cell_id)?;
        let client = required_client(&st, &p, &kid, &headers)?;
        visible(&st, &p, &kid).await?;
        let res = call(&st, &kid, "doc.lock", with_rid(json!({ "client": client, "cell_id": cell_id }), &headers)).await?;
        ok_json(StatusCode::OK, field(res, "lock")?)
    };
    finish(r.await, OP_LOCK_CELL)
}

pub async fn unlock_cell(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path((kid, cell_id)): Path<(String, String)>,
    headers: HeaderMap,
    RawBody(body): RawBody,
) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::Edit)?;
        check_user_permission(body_user_permission(&body).as_deref(), Capability::Edit)?;
        check_cell(&cell_id)?;
        let client = required_client(&st, &p, &kid, &headers)?;
        #[derive(Deserialize, Default)]
        struct UnlockBody {
            #[serde(default)]
            source: Option<String>,
            #[serde(default)]
            base_version: Option<i64>,
        }
        // The body is optional.
        let b = if body.iter().all(u8::is_ascii_whitespace) {
            UnlockBody::default()
        } else {
            parse_json::<UnlockBody>(&body)?
        };
        visible(&st, &p, &kid).await?;
        let mut params = Map::new();
        params.insert("client".into(), client);
        params.insert("cell_id".into(), Value::String(cell_id.clone()));
        if let Some(src) = b.source {
            params.insert("source".into(), Value::String(src));
        }
        if let Some(base) = b.base_version {
            params.insert("base_version".into(), json!(base));
        }
        let res = call(&st, &kid, "doc.unlock", with_rid(Value::Object(params), &headers)).await?;
        ok_json(StatusCode::OK, field(res, "cell")?)
    };
    finish(r.await, OP_UNLOCK_CELL)
}

fn is_index(v: &Value) -> bool {
    v.as_u64().is_some()
}

/// `Cursor` (`{cell_id, line, column, selection?: [[l, c], [l, c]]}`) or null.
fn check_cursor(v: &Value) -> ApiResult<()> {
    if v.is_null() {
        return Ok(());
    }
    let bad = || ApiError::invalid("cursor: expected {cell_id, line, column, selection?} or null");
    let m = v.as_object().ok_or_else(bad)?;
    if !m.get("cell_id").is_some_and(Value::is_string) {
        return Err(bad());
    }
    if !m.get("line").is_some_and(is_index) || !m.get("column").is_some_and(is_index) {
        return Err(bad());
    }
    match m.get("selection") {
        None | Some(Value::Null) => Ok(()),
        Some(Value::Array(points)) => {
            let ok = points.len() == 2
                && points.iter().all(|pt| pt.as_array().is_some_and(|xy| xy.len() == 2 && xy.iter().all(is_index)));
            if ok {
                Ok(())
            } else {
                Err(bad())
            }
        }
        Some(_) => Err(bad()),
    }
}

pub async fn update_presence(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path(kid): Path<String>,
    headers: HeaderMap,
    RawBody(body): RawBody,
) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::Read)?;
        let (client_id, nickname) = client_ident(&headers)?;
        let b: Map<String, Value> = parse_json(&body)?;
        if b.get("focused_cell_id").is_some_and(|v| !(v.is_null() || v.is_string())) {
            return Err(ApiError::invalid("focused_cell_id: expected a string or null"));
        }
        if let Some(c) = b.get("cursor") {
            check_cursor(c)?;
        }
        let avatar = match b.get("avatar") {
            None => None,
            Some(Value::Null) => Some(None),
            Some(Value::String(a)) => Some(Some(a.clone())),
            Some(_) => return Err(ApiError::invalid("avatar: expected a string or null")),
        };
        visible(&st, &p, &kid).await?;
        if let Some(avatar) = avatar {
            let mut avatars = st.avatars.lock().unwrap_or_else(|e| e.into_inner());
            let key = (kid.clone(), client_id.clone());
            match avatar {
                Some(a) => {
                    avatars.insert(key, a);
                }
                None => {
                    avatars.remove(&key);
                }
            }
        }
        let client = client_value(&st, &p, &kid, Some(client_id.as_str()), nickname.as_deref());
        let mut params = Map::new();
        params.insert("client".into(), client);
        // Present keys only: an absent key leaves focus/cursor as they are, null clears them.
        for key in ["focused_cell_id", "cursor"] {
            if let Some(v) = b.get(key) {
                params.insert(key.to_string(), v.clone());
            }
        }
        call(&st, &kid, "presence.update", with_rid(Value::Object(params), &headers)).await?;
        let snap = call(&st, &kid, "doc.snapshot", json!({})).await?;
        let presence = snap.get("presence").cloned().unwrap_or_else(|| json!([]));
        ok_json(StatusCode::OK, json!({ "presence": presence }))
    };
    finish(r.await, OP_UPDATE_PRESENCE)
}

pub async fn leave_presence(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path(kid): Path<String>,
    headers: HeaderMap,
) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::Read)?;
        let client = required_client(&st, &p, &kid, &headers)?;
        visible(&st, &p, &kid).await?;
        call(&st, &kid, "presence.leave", with_rid(json!({ "client": client.clone() }), &headers)).await?;
        if let Some(id) = client.get("client_id").and_then(Value::as_str) {
            st.avatars.lock().unwrap_or_else(|e| e.into_inner()).remove(&(kid.clone(), id.to_string()));
        }
        Ok(StatusCode::NO_CONTENT.into_response())
    };
    finish(r.await, OP_LEAVE_PRESENCE)
}

// ------------------------------------------------------------------ Alarm (FR-S7)

/// waitRun `timeout` bounds (seconds) and default.
const WAIT_DEFAULT: i64 = 60;
const WAIT_MAX: i64 = 300;
const FINISHED: [&str; 5] = ["ok", "error", "interrupted", "cancelled", "crashed"];

/// 2025 alarm limits (SPEC FR-S7): `poll_sequence` above `POLL_MAX` is `429`.
const POLL_MAX: i64 = 100;
const POLL_DELAY: u64 = 5;

/// `poll_sequence` (integer >= 1, default 1) and the optional `client_id` of a wait request.
fn poll_params(q: &BTreeMap<String, String>) -> ApiResult<(i64, Option<String>)> {
    let seq = match q.get("poll_sequence") {
        None => 1,
        Some(v) => v
            .trim()
            .parse::<i64>()
            .ok()
            .filter(|n| *n >= 1)
            .ok_or_else(|| ApiError::invalid("poll_sequence: expected an integer >= 1"))?,
    };
    let client_id = q.get("client_id").map(|v| v.trim()).filter(|v| !v.is_empty()).map(String::from);
    if let Some(id) = &client_id {
        check_client_id(id)?;
    }
    if seq > POLL_MAX {
        return Err(ApiError::new(
            StatusCode::TOO_MANY_REQUESTS,
            "poll_limit_exceeded",
            format!("poll_sequence {seq} is above {POLL_MAX}"),
        ));
    }
    Ok((seq, client_id))
}

pub async fn wait_run(
    State(st): St,
    Extension(p): Extension<Principal>,
    Path((kid, run_ref)): Path<(String, String)>,
    headers: HeaderMap,
    uri: Uri,
) -> Response {
    let r = async {
        check_id(&p, &kid)?;
        require(&p, Capability::History)?;
        check_run_ref(&run_ref)?;
        let (poll_seq, poll_client) = poll_params(&query(&uri)?)?;
        let timeout = match query(&uri)?.get("timeout") {
            None => WAIT_DEFAULT,
            Some(v) => v
                .trim()
                .parse::<i64>()
                .map_err(|_| ApiError::invalid("timeout: expected an integer number of seconds"))?
                .clamp(1, WAIT_MAX),
        };
        if st.backend.supports_handoff() {
            // FR-M6: the kernel answers the wait. Plain connections were handed off before
            // routing; this one (TLS, HTTP/2, tunnel) is pumped and holds no idle timer.
            let plan = plan_handoff(&st, &p, HandoffKind::Wait, &kid, Some(run_ref.as_str()), &uri, &headers).await?;
            return crate::handoff::pump_response(&st, plan, &uri, &headers, None).await;
        }
        visible(&st, &p, &kid).await?;
        // The backend allows this request `timeout` plus a margin (not its usual 30 s).
        let res = call(&st, &kid, "runs.wait", json!({ "run_id": run_ref, "timeout": timeout })).await?;
        let Value::Object(mut out) = res else {
            return Err(ApiError::internal("runs.wait answered with a non-object"));
        };
        let status = out.get("status").and_then(Value::as_str).unwrap_or("running").to_string();
        let run_id = out.get("run_id").and_then(Value::as_str).map(String::from).unwrap_or_else(|| run_ref.clone());
        let next = if FINISHED.contains(&status.as_str()) {
            Value::Null
        } else {
            Value::String(format!("/api/kernels/{kid}/runs/{run_id}/wait?timeout={timeout}"))
        };
        let (next_seq, auto_repoll) = match &next {
            Value::String(url) => {
                let mut repoll = format!("{url}&poll_sequence={}", poll_seq + 1);
                if let Some(id) = &poll_client {
                    repoll.push_str(&format!("&client_id={id}"));
                }
                (
                    json!(poll_seq + 1),
                    json!({
                        // The poll after `POLL_MAX` is refused (429): do not ask for it.
                        "enabled": poll_seq < POLL_MAX,
                        "next_poll_url": repoll,
                        "recommended_delay": POLL_DELAY,
                        "max_polls": POLL_MAX,
                    }),
                )
            }
            _ => (Value::Null, Value::Null),
        };
        out.insert("status".into(), Value::String(status));
        out.insert("run_id".into(), Value::String(run_id));
        out.entry("run").or_insert(Value::Null);
        out.insert("next".into(), next);
        out.insert("poll_sequence".into(), json!(poll_seq));
        out.insert("next_poll_sequence".into(), next_seq);
        out.insert("auto_repoll".into(), auto_repoll);
        ok_json(StatusCode::OK, Value::Object(out))
    };
    finish(r.await, OP_WAIT_RUN)
}

// ------------------------------------------------------------------ Stream handoff (FR-M6)

/// The three streams a manager hands to the kernel (PROTOCOL §3.7).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandoffKind {
    Events,
    Ws,
    Wait,
}

impl HandoffKind {
    pub fn as_str(self) -> &'static str {
        match self {
            HandoffKind::Events => "events",
            HandoffKind::Ws => "ws",
            HandoffKind::Wait => "wait",
        }
    }
}

/// What the kernel gets besides the request bytes.
pub struct HandoffPlan {
    pub kind: HandoffKind,
    pub kernel_id: String,
    /// `{capabilities, client_id, user, nickname, share_id}` (PROTOCOL §3.7.1).
    pub label: Value,
}

/// FR-A3 capability names of a principal; the kernel only filters by these names (FR-K9).
pub fn capabilities(p: &Principal) -> Vec<&'static str> {
    p.caps.names()
}

/// The checks the three stream operations make, without touching the kernel's stream: who may
/// see which kernel, the required capability, valid parameters. An `Err` is the HTTP answer.
pub async fn plan_handoff(
    st: &AppState,
    p: &Principal,
    kind: HandoffKind,
    kid: &str,
    run_ref: Option<&str>,
    uri: &Uri,
    headers: &HeaderMap,
) -> ApiResult<HandoffPlan> {
    check_id(p, kid)?;
    let q = query(uri)?;
    match kind {
        HandoffKind::Events => {
            require(p, Capability::Read)?;
            if let Some(v) = q.get("since") {
                v.trim().parse::<u64>().map_err(|_| ApiError::invalid("since: expected an integer >= 0"))?;
            }
        }
        HandoffKind::Wait => {
            require(p, Capability::History)?;
            check_run_ref(run_ref.unwrap_or(""))?;
            poll_params(&q)?;
            if let Some(v) = q.get("timeout") {
                v.trim()
                    .parse::<i64>()
                    .map_err(|_| ApiError::invalid("timeout: expected an integer number of seconds"))?;
            }
        }
        HandoffKind::Ws => require(p, Capability::Read)?,
    }
    let client_id = q
        .get("client_id")
        .map(|v| v.trim())
        .filter(|v| !v.is_empty())
        .or_else(|| header_str(headers, CLIENT_HEADER))
        .map(String::from);
    let nickname = q
        .get("nickname")
        .map(|v| v.trim())
        .filter(|v| !v.is_empty())
        .or_else(|| header_str(headers, NICKNAME_HEADER))
        .map(String::from);
    if let Some(id) = &client_id {
        check_client_id(id)?;
    }
    check_nickname(nickname.as_deref())?;
    visible(st, p, kid).await?;
    let who = client_value(st, p, kid, client_id.as_deref(), nickname.as_deref());
    let label = json!({
        "capabilities": capabilities(p),
        "client_id": client_id,
        "user": who["user"],
        "nickname": nickname.unwrap_or_default(),
        "share_id": p.share_id,
    });
    Ok(HandoffPlan { kind, kernel_id: kid.to_string(), label })
}

/// A share was revoked: the kernel closes the streams it adopted for that share (PROTOCOL §3.7.4).
async fn close_share_streams(st: &AppState, kid: &str, share_id: &str) {
    if !st.backend.supports_handoff() {
        return;
    }
    if let Err(e) = st.backend.request(kid, "streams.close", json!({ "share_id": share_id })).await {
        tracing::debug!("streams.close for {share_id} on {kid} failed: {e}");
    }
}

// ------------------------------------------------------------------ fallbacks

pub async fn not_found(uri: Uri) -> Response {
    ApiError::not_found(format!("no such path: {}", uri.path())).into_response()
}

pub async fn method_not_allowed() -> Response {
    ApiError::new(StatusCode::METHOD_NOT_ALLOWED, "bad_request", "method not allowed").into_response()
}
