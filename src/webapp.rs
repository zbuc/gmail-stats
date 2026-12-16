//! Local web viewer for gmail-stats (issue #11 Phase 1, issue #28 Phase B,
//! issue #30 Phase C).
//!
//! Serves the embedded UI plus JSON endpoints over `./stats.db`, bound to
//! 127.0.0.1 unless the operator opts in to a reverse-proxy deployment (see
//! [`PublicOrigin`] and `GMAIL_STATS_WEB_BIND`). Phase B added observe-only
//! ingestion state: `GET /api/status` (db readiness, active/last run, flock
//! probe, viewer-side rate/ETA, CSRF token) and `GET /api/runs` (run
//! history). Phase C adds the state-changing surface:
//! `POST /api/runs` (spawn the ingester as a
//! supervised child), `POST /api/runs/{id}/cancel` (SIGTERM the owned child,
//! SIGKILL escalation), and `GET /api/runs/{id}/log` (in-memory stderr ring
//! buffer of owned children).
//!
//! The viewer still performs no database writes of any kind: every durable
//! state change happens inside the spawned `gmail_stats` ingester process.
//! The only files the viewer touches are the ingest lockfile (probed without
//! truncation via open + try-lock + release) — its new powers are exactly
//! spawn, signal-own-child, and hold a stderr ring buffer in memory.
//!
//! Every mutating route sits behind the full CSRF stack from issue #26:
//! strict `Content-Type: application/json` (415 otherwise), the per-process
//! `X-Gmail-Stats-Csrf` token served by `/api/status`, and Origin /
//! Sec-Fetch-Site validation when those headers are present. No CORS headers
//! are ever emitted.
//!
//! This module is the whole application; `src/bin/web.rs` is a thin `main`.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::{
    extract::{Path as UrlPath, Query, Request, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde_json::json;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions, SqliteRow};
use sqlx::{Row, SqlitePool};
use tokio::io::AsyncBufReadExt;
use tokio::sync::mpsc;

use crate::ingest;

// CSS/JS are separate same-origin assets, not inline blocks: under the
// `default-src 'self'` CSP below, `'self'` only allowlists same-origin URLs —
// inline <style>/<script> would be refused by the browser.
const INDEX_HTML: &str = include_str!("../web/index.html");
const APP_CSS: &str = include_str!("../web/app.css");
const APP_JS: &str = include_str!("../web/app.js");
const DEFAULT_PORT: u16 = 7878;

/// How far back the in-memory rate window looks. Old observations age out so
/// the displayed rate tracks the recent pace, not the whole run's average.
const RATE_WINDOW: Duration = Duration::from_secs(30);
/// Minimum span between oldest and newest observation before a rate is
/// reported at all; two samples a few ms apart would just be noise.
const RATE_MIN_SPAN: Duration = Duration::from_millis(500);

/// The custom header carrying the per-process CSRF token. Custom headers
/// force a CORS preflight from cross-origin JS, which fails because this
/// server never emits CORS headers; the random value holds even under
/// degraded fetch-metadata support.
const CSRF_HEADER: &str = "x-gmail-stats-csrf";
/// Cap on the in-memory stderr ring buffer of a spawned child.
const LOG_RING_LINES: usize = 200;
/// Cap on a single retained stderr line (bytes), so a pathological child
/// cannot balloon viewer memory through 200 giant lines.
const LOG_LINE_MAX: usize = 4096;
/// How long POST /api/runs waits for the spawned child to write its run row
/// before giving up with spawn_failed.
const ROW_WAIT: Duration = Duration::from_secs(10);
/// Grace period between SIGTERM and SIGKILL on cancel.
const TERM_GRACE: Duration = Duration::from_secs(10);

/// Bind address override for the viewer (default: loopback). Only meant for
/// running behind an authenticating reverse proxy — the viewer has no login.
const BIND_ENV: &str = "GMAIL_STATS_WEB_BIND";
/// The one extra origin the viewer answers for, e.g.
/// `https://gmail-stats.example.com`. See [`PublicOrigin`].
const PUBLIC_ORIGIN_ENV: &str = "GMAIL_STATS_WEB_PUBLIC_ORIGIN";

/// The single non-loopback origin the viewer is published at when it sits
/// behind a reverse proxy (`GMAIL_STATS_WEB_PUBLIC_ORIGIN`).
///
/// It widens the two loopback-only guards by exactly one name, and nothing
/// else: the Host guard additionally accepts this origin's authority, and the
/// CSRF Origin check additionally accepts this exact origin. Every other
/// layer (JSON content type, per-process token, Sec-Fetch-Site, no CORS) is
/// unchanged. Unset, the viewer behaves exactly as before: loopback only.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublicOrigin {
    /// Canonical serialized origin, as a browser sends it in `Origin`:
    /// lowercase `scheme://host[:port]`, default port omitted.
    origin: String,
    /// Lowercase host name, without port.
    host: String,
    /// The port a `Host` header may carry: the explicit one, else the
    /// scheme's default (which browsers omit but some proxies add).
    port: u16,
    /// Whether `port` is the scheme default, i.e. a bare `Host: name` (no
    /// port) also refers to this origin.
    default_port: bool,
}

impl PublicOrigin {
    /// Parse `scheme://host[:port]`. Deliberately strict — this value decides
    /// what the Host and Origin guards let through, so anything that is not
    /// plainly an origin (path, query, userinfo, wildcard, IP literal in
    /// brackets) is an error rather than a guess.
    pub fn parse(raw: &str) -> Result<Self, String> {
        let bad = |why: &str| {
            format!("{PUBLIC_ORIGIN_ENV} must look like https://host[:port] ({why}), got {raw:?}")
        };
        let (scheme, default_port, rest) = if let Some(rest) = raw.strip_prefix("https://") {
            ("https", 443u16, rest)
        } else if let Some(rest) = raw.strip_prefix("http://") {
            ("http", 80u16, rest)
        } else {
            return Err(bad("the scheme must be http or https"));
        };
        let (host, port) = match rest.split_once(':') {
            Some((host, port)) => {
                let digits = !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit());
                match port.parse::<u16>() {
                    Ok(port) if digits && port != 0 => (host, port),
                    _ => return Err(bad("the port must be 1-65535")),
                }
            }
            None => (rest, default_port),
        };
        let label_ok = |label: &str| {
            !label.is_empty()
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        };
        if host.is_empty() || !host.split('.').all(label_ok) {
            return Err(bad(
                "the host must be a plain DNS name or IPv4 address, with no path, \
                 query, userinfo or trailing slash",
            ));
        }
        let host = host.to_ascii_lowercase();
        let is_default = port == default_port;
        let origin = if is_default {
            format!("{scheme}://{host}")
        } else {
            format!("{scheme}://{host}:{port}")
        };
        Ok(PublicOrigin {
            origin,
            host,
            port,
            default_port: is_default,
        })
    }

    /// The canonical origin string (`scheme://host[:port]`).
    pub fn as_str(&self) -> &str {
        &self.origin
    }

    /// Does this `Host` header value name the public origin? Host names are
    /// case-insensitive; the port must match, and may be omitted only when it
    /// is the scheme default.
    fn matches_host(&self, host_header: &str) -> bool {
        let (name, port) = match host_header.rsplit_once(':') {
            Some((name, port)) => (name, Some(port)),
            None => (host_header, None),
        };
        if !name.eq_ignore_ascii_case(&self.host) {
            return false;
        }
        match port {
            None => self.default_port,
            Some(port) => {
                port.bytes().all(|b| b.is_ascii_digit()) && port.parse::<u16>() == Ok(self.port)
            }
        }
    }

    /// Does this `Origin` header value equal the public origin? Browsers
    /// serialize origins in lowercase with the default port omitted, which is
    /// exactly the canonical form, so this is a plain comparison.
    fn matches_origin(&self, origin_header: &str) -> bool {
        origin_header == self.origin
    }
}

/// Shared state for the router. Everything is read-only against the database;
/// the rate window, CSRF token, child handles, and stderr ring buffers live
/// purely in viewer memory and are never persisted.
pub struct AppState {
    pool: SqlitePool,
    db_path: PathBuf,
    /// Per-process CSRF token (32 bytes of CSPRNG output, hex-encoded),
    /// minted at startup and obtainable only via the same-origin
    /// `GET /api/status`. Required in the CSRF_HEADER of every mutating
    /// request.
    csrf_token: String,
    rate: Mutex<RateWindow>,
    /// Where the ingester binary lives: GMAIL_STATS_INGEST_BIN, or a sibling
    /// of current_exe() named `gmail_stats`.
    ingester_bin: PathBuf,
    /// SIGTERM → SIGKILL escalation window (only tests shrink it).
    term_grace: Duration,
    /// The reverse-proxy origin this viewer additionally answers for, if the
    /// operator configured one. `None` (the default) keeps both the Host
    /// guard and the CSRF Origin check loopback-only.
    public_origin: Option<PublicOrigin>,
    /// Runs this viewer process spawned, by run_id. Entries persist after the
    /// child exits so the log stays readable; they are memory-only and gone on
    /// viewer restart (the child itself survives — kill_on_drop is false).
    children: Mutex<HashMap<i64, Arc<OwnedRun>>>,
    /// Serializes spawn attempts from this viewer so two racing POSTs don't
    /// both pass the friendly pre-check. The child's own flock acquisition
    /// remains the authoritative cross-process gate.
    spawn_lock: tokio::sync::Mutex<()>,
}

/// The in-memory handle to a child this viewer spawned. The pid is captured
/// from our own child handle at spawn time — never read back from the
/// database (PID reuse) — and signals only ever travel through the supervisor
/// task that owns the `tokio::process::Child`.
struct OwnedRun {
    pid: u32,
    ring: Arc<Mutex<VecDeque<String>>>,
    cancel_tx: mpsc::Sender<()>,
    exited: Arc<AtomicBool>,
}

/// Entry point used by the `web` binary: parse the port argument, bind (to
/// loopback unless `GMAIL_STATS_WEB_BIND` says otherwise), serve.
pub async fn serve() -> anyhow::Result<()> {
    let port: u16 = match std::env::args().nth(1) {
        Some(arg) => arg
            .parse()
            .map_err(|_| anyhow::anyhow!("invalid port: {arg}"))?,
        None => DEFAULT_PORT,
    };
    let db_path =
        PathBuf::from(std::env::var("GMAIL_STATS_DB").unwrap_or_else(|_| "./stats.db".to_string()));

    let env = |name: &str| std::env::var(name).ok().filter(|value| !value.is_empty());
    let bind_addr = parse_bind_addr(env(BIND_ENV).as_deref()).map_err(anyhow::Error::msg)?;
    let public_origin = env(PUBLIC_ORIGIN_ENV)
        .map(|raw| PublicOrigin::parse(&raw))
        .transpose()
        .map_err(anyhow::Error::msg)?;

    let state = AppState::new(&db_path).with_public_origin(public_origin.clone());
    let app = build_router(Arc::new(state));

    // Loopback by default. A non-loopback bind is an explicit opt-in for
    // running behind a reverse proxy; the Host guard still rejects every
    // name except loopback and the configured public origin.
    let listener = tokio::net::TcpListener::bind((bind_addr, port)).await?;
    // Report the bound address, not the requested port: with port 0 the OS
    // picks an ephemeral port, and the printed URL must be the real one.
    let local_addr = listener.local_addr()?;
    println!("gmail-stats web viewer listening on http://{local_addr}/");
    if let Some(origin) = &public_origin {
        println!(
            "also answering for the reverse-proxy origin {}",
            origin.as_str()
        );
    }
    if !bind_addr.is_loopback() {
        eprintln!(
            "warning: {BIND_ENV}={bind_addr} exposes the viewer beyond this machine. It has \
             no login of its own and can start ingest runs: only do this behind a reverse \
             proxy that authenticates every request."
        );
        if public_origin.is_none() {
            eprintln!(
                "warning: {PUBLIC_ORIGIN_ENV} is not set, so requests for any host name \
                 other than localhost/127.0.0.1 will be answered 403."
            );
        }
    }
    axum::serve(listener, app).await?;
    Ok(())
}

/// Resolve the listen address: `GMAIL_STATS_WEB_BIND` if set, else loopback.
/// Only literal IP addresses are accepted (no names, no ports — the port is
/// the positional argument).
fn parse_bind_addr(raw: Option<&str>) -> Result<std::net::IpAddr, String> {
    match raw {
        None => Ok(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)),
        Some(raw) => raw.parse().map_err(|_| {
            format!("{BIND_ENV} must be an IP address such as 127.0.0.1 or 0.0.0.0, got {raw:?}")
        }),
    }
}

/// Resolve the ingester binary: env override first, then a sibling of the
/// current executable (both binaries come out of the same `cargo build`).
fn default_ingester_bin() -> PathBuf {
    if let Ok(path) = std::env::var("GMAIL_STATS_INGEST_BIN") {
        return PathBuf::from(path);
    }
    std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(|dir| dir.join("gmail_stats")))
        .unwrap_or_else(|| PathBuf::from("gmail_stats"))
}

impl AppState {
    pub fn new(db_path: &Path) -> Self {
        Self::configured(db_path, default_ingester_bin(), TERM_GRACE)
    }

    /// Full-control constructor for tests: a custom ingester binary (fake
    /// ingester) and a shortened SIGTERM→SIGKILL grace.
    pub fn configured(db_path: &Path, ingester_bin: PathBuf, term_grace: Duration) -> Self {
        // Read-only at the connection level, not by convention: the viewer
        // must not be able to touch a mid-scan DB even via a bug.
        let options = SqliteConnectOptions::new()
            .filename(db_path)
            .read_only(true)
            .pragma("query_only", "ON")
            .create_if_missing(false)
            .busy_timeout(Duration::from_secs(5));

        // Lazy connect so the server still starts (and can serve the friendly
        // onboarding page) when stats.db doesn't exist yet.
        let pool = SqlitePoolOptions::new()
            .max_connections(2)
            .connect_lazy_with(options);

        let mut token_bytes = [0u8; 32];
        getrandom::fill(&mut token_bytes).expect("operating system CSPRNG unavailable");
        let csrf_token: String = token_bytes.iter().map(|b| format!("{b:02x}")).collect();

        AppState {
            pool,
            db_path: db_path.to_path_buf(),
            csrf_token,
            rate: Mutex::new(RateWindow::default()),
            ingester_bin,
            term_grace,
            public_origin: None,
            children: Mutex::new(HashMap::new()),
            spawn_lock: tokio::sync::Mutex::new(()),
        }
    }

    /// Additionally answer for one reverse-proxy origin (see
    /// [`PublicOrigin`]). `None` restores the loopback-only default.
    pub fn with_public_origin(mut self, public_origin: Option<PublicOrigin>) -> Self {
        self.public_origin = public_origin;
        self
    }
}

pub fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/app.css", get(app_css))
        .route("/app.js", get(app_js))
        .route("/api/summary", get(summary))
        .route("/api/status", get(status))
        .route("/api/runs", get(runs).post(start_run))
        .route("/api/runs/{id}/cancel", post(cancel_run))
        .route("/api/runs/{id}/log", get(run_log))
        .fallback(not_found)
        .layer(middleware::from_fn_with_state(
            state.clone(),
            host_guard_and_security_headers,
        ))
        .with_state(state)
}

/// Is this `Host` header value one the viewer answers for? Loopback names
/// always (any port); plus the configured reverse-proxy origin's authority,
/// if there is one.
fn host_allowed(host: &str, public_origin: Option<&PublicOrigin>) -> bool {
    let name = host.rsplit_once(':').map_or(host, |(name, _port)| name);
    name == "127.0.0.1"
        || name == "localhost"
        || public_origin.is_some_and(|origin| origin.matches_host(host))
}

/// DNS-rebinding guard plus defense-in-depth headers on every response.
async fn host_guard_and_security_headers(
    State(state): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> Response {
    let host_allowed = req
        .headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .map(|host| host_allowed(host, state.public_origin.as_ref()))
        .unwrap_or(false);
    if !host_allowed {
        return (StatusCode::FORBIDDEN, "forbidden").into_response();
    }

    let mut response = next.run(req).await;
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static("default-src 'self'"),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    response
}

async fn index() -> Html<&'static str> {
    Html(INDEX_HTML)
}

async fn app_css() -> ([(header::HeaderName, &'static str); 1], &'static str) {
    ([(header::CONTENT_TYPE, "text/css; charset=utf-8")], APP_CSS)
}

async fn app_js() -> ([(header::HeaderName, &'static str); 1], &'static str) {
    (
        [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
        APP_JS,
    )
}

async fn not_found() -> StatusCode {
    StatusCode::NOT_FOUND
}

async fn summary(State(state): State<Arc<AppState>>) -> Response {
    match build_summary(&state.pool).await {
        Ok(body) => Json(body).into_response(),
        Err(err) => error_response(&err),
    }
}

async fn build_summary(pool: &SqlitePool) -> Result<serde_json::Value, sqlx::Error> {
    // seen_mails has no PK/unique constraint, so count distinct (matches the
    // README's own query).
    let total_messages: i64 = sqlx::query_scalar("SELECT COUNT(DISTINCT mail_id) FROM seen_mails")
        .fetch_one(pool)
        .await?;

    // The app assumes one row per sender but nothing enforces it, so merge
    // here. COALESCE folds NULL senders into '' *before* grouping so they
    // merge with literal-'' rows instead of forming a separate group. Both
    // columns need CAST against the schema's loose types: `sender string`
    // matches none of SQLite's affinity keywords, so the column has NUMERIC
    // affinity and a numeric-looking From header (e.g. an SMS shortcode like
    // `40404`) is stored as INTEGER/REAL, which sqlx's String decoder
    // rejects. CAST ... AS TEXT normalizes the storage class (and merges an
    // INTEGER 12345 row with a TEXT '12345' row) so decoding — and thus the
    // whole viewer — survives such rows; the mails_sent CAST likewise guards
    // against stray TEXT values.
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT CAST(COALESCE(sender, '') AS TEXT) AS sender, \
                COALESCE(SUM(CAST(mails_sent AS INTEGER)), 0) AS mails_sent \
         FROM senders GROUP BY CAST(COALESCE(sender, '') AS TEXT) \
         ORDER BY mails_sent DESC",
    )
    .fetch_all(pool)
    .await?;

    let unsubscribe = fetch_unsubscribe_map(pool).await?;

    let senders: Vec<serde_json::Value> = rows
        .into_iter()
        .map(|(sender, mails_sent)| {
            let mut row = json!({ "sender": sender, "mails_sent": mails_sent });
            if let Some(unsub) = unsubscribe.get(&sender) {
                row["unsubscribe"] = unsub.clone();
            }
            row
        })
        .collect();

    Ok(json!({
        "total_messages": total_messages,
        "senders": senders,
        "generated_at_unix": now_unix(),
    }))
}

/// Per-sender unsubscribe objects for the summary (issue #41): `{url?,
/// mailto?, one_click}`, keyed by the same TEXT-cast sender string the summary
/// groups by. Rows with no usable target are dropped so the summary field can
/// simply be omitted. A database from before migration 3 has no
/// sender_unsubscribe table — treated as "nothing captured", exactly like
/// earlier phases handle pre-migration databases, so the viewer never 5xxs
/// over it.
async fn fetch_unsubscribe_map(
    pool: &SqlitePool,
) -> Result<HashMap<String, serde_json::Value>, sqlx::Error> {
    let rows: Vec<(String, Option<String>, Option<String>, i64)> = match sqlx::query_as(
        "SELECT CAST(sender AS TEXT) AS sender, https_url, mailto, one_click \
         FROM sender_unsubscribe",
    )
    .fetch_all(pool)
    .await
    {
        Ok(rows) => rows,
        Err(err) => {
            return match classify_db_error(&err) {
                DbErrorKind::MissingTable | DbErrorKind::MissingColumn => Ok(HashMap::new()),
                _ => Err(err),
            }
        }
    };
    let mut map = HashMap::new();
    for (sender, https_url, mailto, one_click) in rows {
        let mut unsub = serde_json::Map::new();
        if let Some(url) = https_url {
            unsub.insert("url".into(), json!(url));
        }
        if let Some(mailto) = mailto {
            unsub.insert("mailto".into(), json!(mailto));
        }
        if unsub.is_empty() {
            continue;
        }
        // one_click is only meaningful with an https target (RFC 8058).
        unsub.insert(
            "one_click".into(),
            json!(one_click != 0 && unsub.contains_key("url")),
        );
        map.insert(sender, serde_json::Value::Object(unsub));
    }
    Ok(map)
}

// ---------------------------------------------------------------------------
// GET /api/status — the single cheap poll target for "watch from the browser"
// ---------------------------------------------------------------------------

/// How a database-level error should be interpreted.
enum DbErrorKind {
    /// The file (or a table the query needs) doesn't exist.
    MissingFile,
    MissingTable,
    /// A column this viewer knows about is missing: the database predates a
    /// schema migration the ingester hasn't run yet.
    MissingColumn,
    Busy,
    Other,
}

fn classify_db_error(err: &sqlx::Error) -> DbErrorKind {
    let lower = err.to_string().to_lowercase();
    if lower.contains("unable to open database file") {
        DbErrorKind::MissingFile
    } else if lower.contains("no such table") {
        DbErrorKind::MissingTable
    } else if lower.contains("no such column") {
        DbErrorKind::MissingColumn
    } else if lower.contains("database is locked") || lower.contains("database is busy") {
        DbErrorKind::Busy
    } else {
        DbErrorKind::Other
    }
}

async fn status(State(state): State<Arc<AppState>>) -> Response {
    match build_status(&state).await {
        Ok(body) => Json(body).into_response(),
        Err(err) => error_response(&err),
    }
}

/// Assemble the status document. Missing database, missing tables, and empty
/// tables are all *data* here (they drive onboarding), never errors; only
/// busy/unexpected failures propagate to the caller as HTTP errors.
async fn build_status(state: &AppState) -> Result<serde_json::Value, sqlx::Error> {
    let lock_held = probe_ingest_lock(&state.db_path);

    // Database readiness. `unable to open` ⇒ the file is missing (the pool is
    // read-only and never creates it); `no such table` ⇒ the file exists but
    // was never initialized — both are onboarding states, not errors.
    let db: &str =
        match sqlx::query_scalar::<_, i64>("SELECT COUNT(DISTINCT mail_id) FROM seen_mails")
            .fetch_one(&state.pool)
            .await
        {
            Ok(0) => "empty",
            Ok(_) => "ready",
            Err(err) => match classify_db_error(&err) {
                DbErrorKind::MissingFile => {
                    return Ok(status_document(
                        state,
                        "missing",
                        None,
                        None,
                        MixedSources::default(),
                        lock_held,
                    ));
                }
                DbErrorKind::MissingTable | DbErrorKind::MissingColumn => "empty",
                DbErrorKind::Busy | DbErrorKind::Other => return Err(err),
            },
        };

    // Run rows. An old database without ingest_runs simply has no runs; the
    // ingester creates the table on its next start.
    let (active_run, last_run) = match fetch_runs_view(&state.pool).await {
        Ok(view) => view,
        Err(err) => match classify_db_error(&err) {
            DbErrorKind::MissingFile | DbErrorKind::MissingTable | DbErrorKind::MissingColumn => {
                (None, None)
            }
            DbErrorKind::Busy | DbErrorKind::Other => return Err(err),
        },
    };

    let mixed = match fetch_mixed_sources(&state.pool).await {
        Ok(mixed) => mixed,
        Err(err) => match classify_db_error(&err) {
            DbErrorKind::MissingFile | DbErrorKind::MissingTable => MixedSources::default(),
            DbErrorKind::MissingColumn | DbErrorKind::Busy | DbErrorKind::Other => return Err(err),
        },
    };

    Ok(status_document(
        state, db, active_run, last_run, mixed, lock_held,
    ))
}

async fn fetch_runs_view(
    pool: &SqlitePool,
) -> Result<(Option<SqliteRow>, Option<SqliteRow>), sqlx::Error> {
    let active = sqlx::query(
        "SELECT * FROM ingest_runs \
         WHERE state NOT IN ('done', 'failed', 'cancelled', 'abandoned') \
         ORDER BY run_id DESC LIMIT 1",
    )
    .fetch_optional(pool)
    .await?;
    let last = sqlx::query(
        "SELECT * FROM ingest_runs \
         WHERE state IN ('done', 'failed', 'cancelled', 'abandoned') \
         ORDER BY run_id DESC LIMIT 1",
    )
    .fetch_optional(pool)
    .await?;
    Ok((active, last))
}

/// The cross-source dedupe repair state (issue #26 Phase D).
#[derive(Debug, Default, PartialEq, Eq)]
struct MixedSources {
    /// True when both seen_mails keyspaces are present (bare Gmail ids from
    /// API scans and `mid:` rows from mbox imports) AND at least one scan row
    /// has no recorded Message-ID — i.e. counts may still contain
    /// cross-source duplicates that `scan --backfill-message-ids` would
    /// collapse. Once the backfill has repaired every scan row this turns
    /// false and the UI banner disappears.
    mixed_unrepaired: bool,
    /// How many API-scan rows still lack a Message-ID (the rows the backfill
    /// would fetch). Reported for UI copy; 0 once repaired.
    unrepaired_count: i64,
}

async fn fetch_mixed_sources(pool: &SqlitePool) -> Result<MixedSources, sqlx::Error> {
    let result = sqlx::query(
        "SELECT \
           EXISTS(SELECT 1 FROM seen_mails WHERE mail_id LIKE 'mid:%') AS has_mid, \
           EXISTS(SELECT 1 FROM seen_mails WHERE mail_id NOT LIKE 'mid:%') AS has_bare, \
           (SELECT count(1) FROM seen_mails \
            WHERE mail_id NOT LIKE 'mid:%' AND rfc_message_id IS NULL) AS unrepaired",
    )
    .fetch_one(pool)
    .await;
    let (has_mid, has_bare, unrepaired) = match result {
        Ok(row) => (
            row.try_get::<i64, _>("has_mid").unwrap_or(0) != 0,
            row.try_get::<i64, _>("has_bare").unwrap_or(0) != 0,
            row.try_get::<i64, _>("unrepaired").unwrap_or(0),
        ),
        // A pre-Phase-D database has no rfc_message_id column yet, so every
        // scan row counts as unrepaired: running the (new) ingester binary
        // migrates the schema, and its backfill performs the repair.
        Err(err) if matches!(classify_db_error(&err), DbErrorKind::MissingColumn) => {
            let row = sqlx::query(
                "SELECT \
                   EXISTS(SELECT 1 FROM seen_mails WHERE mail_id LIKE 'mid:%') AS has_mid, \
                   EXISTS(SELECT 1 FROM seen_mails WHERE mail_id NOT LIKE 'mid:%') AS has_bare, \
                   (SELECT count(1) FROM seen_mails \
                    WHERE mail_id NOT LIKE 'mid:%') AS unrepaired",
            )
            .fetch_one(pool)
            .await?;
            (
                row.try_get::<i64, _>("has_mid").unwrap_or(0) != 0,
                row.try_get::<i64, _>("has_bare").unwrap_or(0) != 0,
                row.try_get::<i64, _>("unrepaired").unwrap_or(0),
            )
        }
        Err(err) => return Err(err),
    };
    if has_mid && has_bare && unrepaired > 0 {
        Ok(MixedSources {
            mixed_unrepaired: true,
            unrepaired_count: unrepaired,
        })
    } else {
        Ok(MixedSources::default())
    }
}

fn status_document(
    state: &AppState,
    db: &str,
    active_run: Option<SqliteRow>,
    last_run: Option<SqliteRow>,
    mixed: MixedSources,
    lock_held: Option<bool>,
) -> serde_json::Value {
    // Viewer-derived rate/ETA from successive observations of the active
    // run's counters. Pure viewer memory: nothing here is written anywhere.
    let mut rate_per_sec = None;
    let mut eta_seconds = None;
    {
        let mut window = state.rate.lock().unwrap_or_else(|e| e.into_inner());
        match &active_run {
            Some(row) => {
                let run_id: i64 = row.try_get("run_id").unwrap_or(0);
                let messages_seen: i64 = row.try_get("messages_seen").unwrap_or(0);
                let bytes_done: Option<i64> = row.try_get("bytes_done").unwrap_or(None);
                let (msg_rate, byte_rate) =
                    window.observe(Instant::now(), run_id, messages_seen, bytes_done);
                rate_per_sec = msg_rate.map(|r| (r * 10.0).round() / 10.0);
                let bytes_total: Option<i64> = row.try_get("bytes_total").unwrap_or(None);
                let total_estimate: Option<i64> = row.try_get("total_estimate").unwrap_or(None);
                eta_seconds = compute_eta(
                    messages_seen,
                    bytes_done,
                    bytes_total,
                    total_estimate,
                    msg_rate,
                    byte_rate,
                );
            }
            None => window.reset(),
        }
    }

    // A run is "owned" when this viewer process spawned it and still holds
    // the in-memory child handle: only then are Cancel and Log available.
    let owns_active_run = active_run
        .as_ref()
        .and_then(|row| row.try_get::<i64, _>("run_id").ok())
        .map(|run_id| {
            state
                .children
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key(&run_id)
        })
        .unwrap_or(false);

    json!({
        "db": db,
        "now_unix": now_unix(),
        "ingest_lock_held": lock_held,
        "active_run": active_run.as_ref().map(run_to_json),
        "last_run": last_run.as_ref().map(run_to_json),
        "owns_active_run": owns_active_run,
        "mixed_sources": mixed.mixed_unrepaired,
        "unrepaired_count": mixed.unrepaired_count,
        "rate_per_sec": rate_per_sec,
        "eta_seconds": eta_seconds,
        "csrf_token": state.csrf_token,
    })
}

/// Serialize one ingest_runs row for the API. resume_token and
/// mbox_fingerprint are internal resume bookkeeping and stay out of the
/// payload; everything else is display data (rendered via textContent only on
/// the client — error text, paths, and auth_url are not trusted; the client
/// refuses to hyperlink auth_url unless it parses as
/// https://accounts.google.com/...).
fn run_to_json(row: &SqliteRow) -> serde_json::Value {
    fn i(row: &SqliteRow, col: &str) -> Option<i64> {
        row.try_get::<Option<i64>, _>(col).unwrap_or(None)
    }
    fn s(row: &SqliteRow, col: &str) -> Option<String> {
        row.try_get::<Option<String>, _>(col).unwrap_or(None)
    }
    json!({
        "run_id": i(row, "run_id"),
        "source": s(row, "source"),
        "state": s(row, "state"),
        "pid": i(row, "pid"),
        "started_at_unix": i(row, "started_at_unix"),
        "updated_at_unix": i(row, "updated_at_unix"),
        "finished_at_unix": i(row, "finished_at_unix"),
        "messages_seen": i(row, "messages_seen").unwrap_or(0),
        "messages_new": i(row, "messages_new").unwrap_or(0),
        "total_estimate": i(row, "total_estimate"),
        "bytes_total": i(row, "bytes_total"),
        "bytes_done": i(row, "bytes_done"),
        "mbox_path": s(row, "mbox_path"),
        "error_kind": s(row, "error_kind"),
        "error": s(row, "error"),
        "auth_url": s(row, "auth_url"),
    })
}

/// Probe the ingest lock without disturbing it: open the lockfile exactly the
/// way the ingester does (create-if-missing, never truncate — see
/// `ingest::acquire_ingest_lock`), try a non-blocking exclusive flock, and
/// release immediately. Held ⇒ an ingester is alive right now, whoever
/// started it. Returns None if the probe itself failed (e.g. permissions),
/// which the client treats as "unknown".
fn probe_ingest_lock(db_path: &Path) -> Option<bool> {
    let lock_path = ingest::ingest_lock_path(db_path);
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&lock_path)
        .ok()?;
    match rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive) {
        Ok(()) => {
            // Explicit unlock before the fd drops, so the probe's hold time
            // is as close to zero as possible.
            let _ = rustix::fs::flock(&file, rustix::fs::FlockOperation::Unlock);
            Some(false)
        }
        Err(rustix::io::Errno::WOULDBLOCK) => Some(true),
        Err(_) => None,
    }
}

/// Sliding window of (time, counters) observations for the active run, kept
/// only in viewer memory. Rates come from the span between the oldest and
/// newest sample still inside RATE_WINDOW.
#[derive(Default)]
struct RateWindow {
    run_id: Option<i64>,
    samples: VecDeque<(Instant, i64, Option<i64>)>,
}

impl RateWindow {
    fn reset(&mut self) {
        self.run_id = None;
        self.samples.clear();
    }

    /// Record an observation and return (messages/sec, bytes/sec) over the
    /// current window, if enough history exists to be meaningful.
    fn observe(
        &mut self,
        now: Instant,
        run_id: i64,
        messages_seen: i64,
        bytes_done: Option<i64>,
    ) -> (Option<f64>, Option<f64>) {
        if self.run_id != Some(run_id) {
            self.reset();
            self.run_id = Some(run_id);
        }
        self.samples.push_back((now, messages_seen, bytes_done));
        while let Some(&(t, _, _)) = self.samples.front() {
            if now.duration_since(t) > RATE_WINDOW && self.samples.len() > 2 {
                self.samples.pop_front();
            } else {
                break;
            }
        }

        let (first_t, first_msgs, first_bytes) = *self.samples.front().unwrap();
        let span = now.duration_since(first_t);
        if span < RATE_MIN_SPAN {
            return (None, None);
        }
        let secs = span.as_secs_f64();
        let msg_rate = ((messages_seen - first_msgs).max(0) as f64) / secs;
        let byte_rate = match (bytes_done, first_bytes) {
            (Some(b), Some(fb)) => Some(((b - fb).max(0) as f64) / secs),
            _ => None,
        };
        (Some(msg_rate), byte_rate)
    }
}

/// Estimated seconds to completion. Prefers byte progress (exact for imports)
/// and falls back to the message-count estimate (scans). None when there is
/// no total or no forward progress in the window.
fn compute_eta(
    messages_seen: i64,
    bytes_done: Option<i64>,
    bytes_total: Option<i64>,
    total_estimate: Option<i64>,
    msg_rate: Option<f64>,
    byte_rate: Option<f64>,
) -> Option<i64> {
    if let (Some(done), Some(total), Some(rate)) = (bytes_done, bytes_total, byte_rate) {
        if rate > 0.0 {
            return Some((((total - done).max(0)) as f64 / rate).ceil() as i64);
        }
    }
    if let (Some(total), Some(rate)) = (total_estimate, msg_rate) {
        if rate > 0.0 {
            return Some((((total - messages_seen).max(0)) as f64 / rate).ceil() as i64);
        }
    }
    None
}

// ---------------------------------------------------------------------------
// GET /api/runs — run history
// ---------------------------------------------------------------------------

async fn runs(
    State(state): State<Arc<AppState>>,
    Query(params): Query<std::collections::HashMap<String, String>>,
) -> Response {
    let limit: i64 = params
        .get("limit")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(20)
        .clamp(1, 100);
    match build_runs(&state.pool, limit).await {
        Ok(body) => Json(body).into_response(),
        Err(err) => error_response(&err),
    }
}

async fn build_runs(pool: &SqlitePool, limit: i64) -> Result<serde_json::Value, sqlx::Error> {
    let rows = match sqlx::query("SELECT * FROM ingest_runs ORDER BY run_id DESC LIMIT ?")
        .bind(limit)
        .fetch_all(pool)
        .await
    {
        Ok(rows) => rows,
        // A database that predates ingest_runs (or doesn't exist yet) simply
        // has no run history; this endpoint powers a strip, not a diagnosis.
        Err(err) => match classify_db_error(&err) {
            DbErrorKind::MissingFile | DbErrorKind::MissingTable => Vec::new(),
            DbErrorKind::MissingColumn | DbErrorKind::Busy | DbErrorKind::Other => return Err(err),
        },
    };
    let runs: Vec<serde_json::Value> = rows.iter().map(run_to_json).collect();
    Ok(json!({ "runs": runs, "now_unix": now_unix() }))
}

// ---------------------------------------------------------------------------
// Phase C: mutating routes (POST /api/runs, POST /api/runs/{id}/cancel) and
// the owned-child log (GET /api/runs/{id}/log)
// ---------------------------------------------------------------------------

fn json_error(status: StatusCode, kind: &str, message: &str) -> Response {
    (status, Json(json!({ "error": kind, "message": message }))).into_response()
}

/// Constant-time byte comparison for the CSRF token, so the check leaks no
/// prefix-length timing signal.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Is this Origin header value an allowed origin? `http://127.0.0.1[:port]`
/// and `http://localhost[:port]` always qualify — the port is not pinned
/// (mirroring the Host guard: any loopback-origin page served to this browser
/// is the same local user, and the token check is the unforgeable layer).
/// With a reverse-proxy origin configured, that exact origin qualifies too.
fn origin_allowed(origin: &str, public_origin: Option<&PublicOrigin>) -> bool {
    loopback_origin(origin) || public_origin.is_some_and(|public| public.matches_origin(origin))
}

/// Is this Origin header value a loopback http origin?
fn loopback_origin(origin: &str) -> bool {
    let Some(rest) = origin.strip_prefix("http://") else {
        return false;
    };
    let (host, port) = match rest.split_once(':') {
        Some((host, port)) => (host, Some(port)),
        None => (rest, None),
    };
    if host != "127.0.0.1" && host != "localhost" {
        return false;
    }
    match port {
        None => true,
        Some(port) => !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()),
    }
}

/// The three-layer CSRF gate from issue #26, applied to every mutating route
/// (all three layers required):
///
/// 1. Strict `Content-Type: application/json`, else 415. HTML forms cannot
///    produce it, and cross-origin JS that sets it triggers a CORS preflight
///    that fails because this server never emits CORS headers.
/// 2. `X-Gmail-Stats-Csrf` must equal the per-process CSPRNG token, which is
///    obtainable only via the same-origin `GET /api/status`.
/// 3. If `Origin` is present it must be a loopback http origin (or the
///    configured reverse-proxy origin, exactly); if
///    `Sec-Fetch-Site` is present it must be `same-origin` or `none`. Absent
///    headers pass: curl is the same local user, who can already run the CLI.
// The Err variant is a full HTTP Response by design (it is sent as-is);
// boxing it would just add noise on a cold path.
#[allow(clippy::result_large_err)]
fn check_csrf(state: &AppState, headers: &HeaderMap) -> Result<(), Response> {
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    let essence = content_type.split(';').next().unwrap_or("").trim();
    if !essence.eq_ignore_ascii_case("application/json") {
        return Err(json_error(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "content_type",
            "Content-Type must be application/json",
        ));
    }

    let presented = headers
        .get(CSRF_HEADER)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    if !constant_time_eq(presented.as_bytes(), state.csrf_token.as_bytes()) {
        return Err(json_error(
            StatusCode::FORBIDDEN,
            "csrf",
            "missing or invalid X-Gmail-Stats-Csrf token (fetch it from GET /api/status)",
        ));
    }

    if let Some(origin) = headers.get(header::ORIGIN) {
        let allowed = origin
            .to_str()
            .is_ok_and(|origin| origin_allowed(origin, state.public_origin.as_ref()));
        if !allowed {
            return Err(json_error(
                StatusCode::FORBIDDEN,
                "csrf",
                "cross-origin requests are not allowed",
            ));
        }
    }
    if let Some(site) = headers.get("sec-fetch-site") {
        let allowed = matches!(site.to_str(), Ok("same-origin") | Ok("none"));
        if !allowed {
            return Err(json_error(
                StatusCode::FORBIDDEN,
                "csrf",
                "cross-site requests are not allowed",
            ));
        }
    }
    Ok(())
}

/// What POST /api/runs decided to launch. Argv is assembled from these fields
/// as a fixed array — never a shell — and the only user-influenced element is
/// a single already-validated path argument.
enum SpawnPlan {
    Scan { resume: Option<i64> },
    Import { path: PathBuf, resume: Option<i64> },
}

/// Stat-level mbox validation (UX, not a security boundary): absolute,
/// regular, readable, and starting with the mbox `From ` magic so a confused
/// click can't slurp an arbitrary file into sender stats.
fn validate_mbox_path(raw: &str) -> Result<PathBuf, String> {
    use std::io::Read;
    let path = PathBuf::from(raw);
    if !path.is_absolute() {
        return Err(
            "path must be absolute (browsers do not reveal picked-file paths; \
                    paste the full path)"
                .to_string(),
        );
    }
    let meta = match std::fs::metadata(&path) {
        Ok(meta) => meta,
        Err(e) => return Err(format!("cannot read {}: {e}", path.display())),
    };
    if !meta.is_file() {
        return Err(format!("{} is not a regular file", path.display()));
    }
    let mut file = match std::fs::File::open(&path) {
        Ok(file) => file,
        Err(e) => return Err(format!("cannot open {}: {e}", path.display())),
    };
    let mut magic = [0u8; 5];
    if file.read_exact(&mut magic).is_err() || &magic != b"From " {
        return Err(format!(
            "{} does not look like an mbox file (expected it to start with a `From ` separator)",
            path.display()
        ));
    }
    Ok(path)
}

async fn start_run(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    if let Err(response) = check_csrf(&state, &headers) {
        return response;
    }
    let parsed: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(_) => return json_error(StatusCode::BAD_REQUEST, "bad_request", "body must be JSON"),
    };
    let resume_run_id = parsed["resume_run_id"].as_i64();
    let plan = match parsed["source"].as_str() {
        Some("gmail_api") => {
            if let Some(run_id) = resume_run_id {
                // The scanner enforces this too; checking here turns a typo
                // into a friendly 422 instead of a failed spawn.
                match run_source(&state.pool, run_id).await {
                    Some(source) if source == "gmail_api" => {}
                    Some(source) => {
                        return json_error(
                            StatusCode::UNPROCESSABLE_ENTITY,
                            "bad_resume",
                            &format!("run {run_id} is a {source} run, not a Gmail API scan"),
                        )
                    }
                    None => {
                        return json_error(
                            StatusCode::UNPROCESSABLE_ENTITY,
                            "bad_resume",
                            &format!("no ingest run {run_id} to resume"),
                        )
                    }
                }
            }
            SpawnPlan::Scan {
                resume: resume_run_id,
            }
        }
        Some("mbox") => {
            let raw_path = match (parsed["path"].as_str(), resume_run_id) {
                (Some(path), _) => path.to_string(),
                (None, Some(run_id)) => match run_mbox_path(&state.pool, run_id).await {
                    Some(path) => path,
                    None => {
                        return json_error(
                            StatusCode::UNPROCESSABLE_ENTITY,
                            "bad_resume",
                            &format!("run {run_id} is not a resumable mbox import"),
                        )
                    }
                },
                (None, None) => {
                    return json_error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "bad_path",
                        "mbox imports need a \"path\" (or a \"resume_run_id\")",
                    )
                }
            };
            match validate_mbox_path(&raw_path) {
                Ok(path) => SpawnPlan::Import {
                    path,
                    resume: resume_run_id,
                },
                Err(message) => {
                    return json_error(StatusCode::UNPROCESSABLE_ENTITY, "bad_path", &message)
                }
            }
        }
        _ => {
            return json_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "bad_source",
                "source must be \"gmail_api\" or \"mbox\"",
            )
        }
    };

    // Serialize spawns from this viewer; then the friendly pre-check. The
    // child's own flock acquisition is the authoritative gate, so the
    // remaining TOCTOU window is harmless (it surfaces as run_active below).
    let _guard = state.spawn_lock.lock().await;
    if probe_ingest_lock(&state.db_path) == Some(true) {
        return json_error(
            StatusCode::CONFLICT,
            "run_active",
            "an ingester is already running against this database",
        );
    }
    if !state.ingester_bin.is_file() {
        return json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "spawn_failed",
            &format!(
                "ingester binary not found at {} — build it with `cargo build`, \
                 or point GMAIL_STATS_INGEST_BIN at it",
                state.ingester_bin.display()
            ),
        );
    }

    match spawn_and_register(&state, &plan).await {
        Ok(run_id) => (StatusCode::ACCEPTED, Json(json!({ "run_id": run_id }))).into_response(),
        Err(response) => response,
    }
}

async fn run_source(pool: &SqlitePool, run_id: i64) -> Option<String> {
    sqlx::query_scalar::<_, String>("SELECT source FROM ingest_runs WHERE run_id = ?")
        .bind(run_id)
        .fetch_optional(pool)
        .await
        .ok()
        .flatten()
}

async fn run_mbox_path(pool: &SqlitePool, run_id: i64) -> Option<String> {
    sqlx::query_scalar::<_, Option<String>>(
        "SELECT mbox_path FROM ingest_runs WHERE run_id = ? AND source = 'mbox'",
    )
    .bind(run_id)
    .fetch_optional(pool)
    .await
    .ok()
    .flatten()
    .flatten()
}

async fn max_run_id(pool: &SqlitePool) -> i64 {
    sqlx::query_scalar::<_, Option<i64>>("SELECT MAX(run_id) FROM ingest_runs")
        .fetch_one(pool)
        .await
        .ok()
        .flatten()
        .unwrap_or(0)
}

async fn find_new_run(pool: &SqlitePool, after: i64, pid: u32) -> Option<i64> {
    sqlx::query_scalar::<_, i64>(
        "SELECT run_id FROM ingest_runs WHERE run_id > ? AND pid = ? \
         ORDER BY run_id DESC LIMIT 1",
    )
    .bind(after)
    .bind(pid as i64)
    .fetch_optional(pool)
    .await
    .ok()
    .flatten()
}

fn push_log_line(ring: &Mutex<VecDeque<String>>, mut line: String) {
    if line.len() > LOG_LINE_MAX {
        let mut cut = LOG_LINE_MAX;
        while !line.is_char_boundary(cut) {
            cut -= 1;
        }
        line.truncate(cut);
    }
    let mut ring = ring.lock().unwrap_or_else(|e| e.into_inner());
    if ring.len() == LOG_RING_LINES {
        ring.pop_front();
    }
    ring.push_back(line);
}

/// Spawn the ingester with a fixed argv (never a shell), wire up stderr
/// capture and the supervisor, wait for the child to write its run row, and
/// register ownership. Returns the run_id for the 202 body.
#[allow(clippy::result_large_err)] // the Err is the HTTP response, sent as-is
async fn spawn_and_register(state: &AppState, plan: &SpawnPlan) -> Result<i64, Response> {
    let before = max_run_id(&state.pool).await;
    // Absolute db path: the child inherits our cwd today, but the argv should
    // not depend on that staying true.
    let db_abs = std::path::absolute(&state.db_path).unwrap_or_else(|_| state.db_path.clone());

    let mut cmd = tokio::process::Command::new(&state.ingester_bin);
    match plan {
        SpawnPlan::Scan { resume } => {
            cmd.arg("scan");
            if let Some(run_id) = resume {
                cmd.arg("--resume").arg(run_id.to_string());
            }
        }
        SpawnPlan::Import { path, resume } => {
            cmd.arg("import").arg(path);
            if let Some(run_id) = resume {
                cmd.arg("--resume").arg(run_id.to_string());
            }
        }
    }
    cmd.arg("--quiet")
        .arg("--db")
        .arg(&db_abs)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        // The run must survive a viewer restart: the child is reparented and
        // keeps writing; only Cancel and Log are lost.
        .kill_on_drop(false);

    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(e) => {
            return Err(json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "spawn_failed",
                &format!(
                    "could not launch {}: {e} — build it with `cargo build`",
                    state.ingester_bin.display()
                ),
            ))
        }
    };
    let Some(pid) = child.id() else {
        return Err(json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "spawn_failed",
            "child exited before it could be observed",
        ));
    };

    let ring = Arc::new(Mutex::new(VecDeque::new()));
    let exited = Arc::new(AtomicBool::new(false));
    let (cancel_tx, cancel_rx) = mpsc::channel::<()>(1);

    // stderr → bounded in-memory ring buffer; never persisted anywhere.
    if let Some(stderr) = child.stderr.take() {
        let ring = ring.clone();
        tokio::spawn(async move {
            let mut lines = tokio::io::BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                push_log_line(&ring, line);
            }
        });
    }
    tokio::spawn(supervise_child(
        child,
        cancel_rx,
        exited.clone(),
        state.term_grace,
    ));

    // The 202 contract includes the run_id, which the *child* mints by
    // inserting its run row; wait for it to appear (matched by our child's
    // pid, newer than anything that existed before the spawn).
    let deadline = Instant::now() + ROW_WAIT;
    loop {
        if let Some(run_id) = find_new_run(&state.pool, before, pid).await {
            let owned = Arc::new(OwnedRun {
                pid,
                ring,
                cancel_tx,
                exited,
            });
            state
                .children
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(run_id, owned);
            return Ok(run_id);
        }
        if exited.load(Ordering::Relaxed) {
            // One more look: a tiny import can legitimately finish before the
            // first poll tick.
            if let Some(run_id) = find_new_run(&state.pool, before, pid).await {
                let owned = Arc::new(OwnedRun {
                    pid,
                    ring,
                    cancel_tx,
                    exited,
                });
                state
                    .children
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(run_id, owned);
                return Ok(run_id);
            }
            let tail: String = {
                let ring = ring.lock().unwrap_or_else(|e| e.into_inner());
                ring.iter()
                    .rev()
                    .take(5)
                    .rev()
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(" | ")
            };
            // The authoritative flock gate lost a race we pre-checked: the
            // child refused to run because another ingester holds the lock.
            if tail.contains("another ingester is already running") {
                return Err(json_error(
                    StatusCode::CONFLICT,
                    "run_active",
                    "an ingester is already running against this database",
                ));
            }
            return Err(json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "spawn_failed",
                &format!("the ingester exited before reporting a run: {tail}"),
            ));
        }
        if Instant::now() >= deadline {
            return Err(json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "spawn_failed",
                "the ingester started but never reported a run row",
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Owns the `tokio::process::Child`. Normally just reaps it; on a cancel
/// request it SIGTERMs the child (clean drain + `cancelled` row, exactly like
/// terminal Ctrl-C), escalating to SIGKILL after the grace period. A
/// SIGKILLed child leaves its row open; the next ingester's janitor marks it
/// abandoned — the viewer itself never writes to the database.
async fn supervise_child(
    mut child: tokio::process::Child,
    mut cancel_rx: mpsc::Receiver<()>,
    exited: Arc<AtomicBool>,
    grace: Duration,
) {
    let pid = child.id();
    tokio::select! {
        _ = child.wait() => {}
        Some(()) = cancel_rx.recv() => {
            // The pid comes from our own child handle at spawn, never from
            // the database.
            if let Some(pid) = pid.and_then(|p| rustix::process::Pid::from_raw(p as i32)) {
                let _ = rustix::process::kill_process(pid, rustix::process::Signal::TERM);
            }
            if tokio::time::timeout(grace, child.wait()).await.is_err() {
                // SIGTERM ignored: SIGKILL and reap.
                let _ = child.kill().await;
            }
        }
    }
    exited.store(true, Ordering::Relaxed);
}

async fn cancel_run(
    State(state): State<Arc<AppState>>,
    UrlPath(run_id): UrlPath<i64>,
    headers: HeaderMap,
) -> Response {
    if let Err(response) = check_csrf(&state, &headers) {
        return response;
    }
    let owned = state
        .children
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&run_id)
        .cloned();
    match owned {
        None => json_error(
            StatusCode::CONFLICT,
            "not_owned",
            "this viewer did not start that run — cancel it from its own terminal (Ctrl-C)",
        ),
        Some(run) => {
            // Idempotent: repeated cancels (or cancelling an already-exited
            // child) are no-ops.
            let _ = run.cancel_tx.try_send(());
            (
                StatusCode::ACCEPTED,
                Json(json!({ "run_id": run_id, "cancelling": true })),
            )
                .into_response()
        }
    }
}

async fn run_log(State(state): State<Arc<AppState>>, UrlPath(run_id): UrlPath<i64>) -> Response {
    let owned = state
        .children
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&run_id)
        .cloned();
    match owned {
        None => json_error(
            StatusCode::NOT_FOUND,
            "not_owned",
            "no in-memory log for that run (it was started elsewhere, or the viewer restarted)",
        ),
        Some(run) => {
            let lines: Vec<String> = {
                let ring = run.ring.lock().unwrap_or_else(|e| e.into_inner());
                ring.iter().cloned().collect()
            };
            Json(json!({
                "run_id": run_id,
                "pid": run.pid,
                "exited": run.exited.load(Ordering::Relaxed),
                "lines": lines,
            }))
            .into_response()
        }
    }
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn error_response(err: &sqlx::Error) -> Response {
    let detail = err.to_string();
    let lower = detail.to_lowercase();
    let (status, kind, message) =
        if lower.contains("unable to open database file") || lower.contains("no such table") {
            (
            StatusCode::SERVICE_UNAVAILABLE,
            "missing_db",
            "stats.db (or its tables) not found — set up the database and run the scanner first",
        )
        } else if lower.contains("database is locked") || lower.contains("database is busy") {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "busy",
                "database busy — scanner is writing, retry shortly",
            )
        } else {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                "internal error",
            )
        };
    (
        status,
        Json(json!({ "error": kind, "message": message, "detail": detail })),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request as HttpRequest;
    use sqlx::sqlite::SqliteJournalMode;
    use sqlx::{Connection, SqliteConnection};
    use tower::ServiceExt;

    async fn memory_pool() -> SqlitePool {
        // One connection max: each sqlite::memory: connection is a separate
        // empty database, so the pool must never hand out a second one.
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("open in-memory db");
        // Mirror the README's real schema, quirky type names included.
        sqlx::query("CREATE TABLE seen_mails (mail_id string)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("CREATE TABLE senders (sender string, mails_sent int)")
            .execute(&pool)
            .await
            .unwrap();
        pool
    }

    /// `sender string` matches none of SQLite's affinity keywords, giving the
    /// column NUMERIC affinity: numeric-looking From headers (SMS shortcodes,
    /// `1e5`, `-1.5`) are stored as INTEGER/REAL, which sqlx's String decoder
    /// rejects unless the query CASTs the column back to TEXT. Regression
    /// test: one such row must not 500 the whole summary forever.
    #[tokio::test]
    async fn summary_survives_numeric_sender_rows() {
        let pool = memory_pool().await;
        sqlx::query("INSERT INTO senders VALUES ('40404', 7), ('-1.5', 2), ('a@b.com', 3)")
            .execute(&pool)
            .await
            .unwrap();

        // Sanity-check the poisoned storage classes this test exists for.
        let types: Vec<(String,)> =
            sqlx::query_as("SELECT typeof(sender) FROM senders ORDER BY mails_sent DESC")
                .fetch_all(&pool)
                .await
                .unwrap();
        let types: Vec<&str> = types.iter().map(|(t,)| t.as_str()).collect();
        assert_eq!(types, ["integer", "text", "real"]);

        let summary = build_summary(&pool)
            .await
            .expect("summary must survive numeric-looking sender rows");
        let senders = summary["senders"].as_array().unwrap();
        assert_eq!(senders.len(), 3);
        assert_eq!(senders[0]["sender"], "40404");
        assert_eq!(senders[0]["mails_sent"], 7);
        assert_eq!(senders[1]["sender"], "a@b.com");
        assert_eq!(senders[2]["sender"], "-1.5");
    }

    /// NULL senders must keep merging with literal-'' rows (pre-existing
    /// behavior the CAST fix must not regress).
    #[tokio::test]
    async fn summary_merges_null_and_empty_senders() {
        let pool = memory_pool().await;
        sqlx::query("INSERT INTO senders VALUES (NULL, 4), ('', 1)")
            .execute(&pool)
            .await
            .unwrap();

        let summary = build_summary(&pool).await.unwrap();
        let senders = summary["senders"].as_array().unwrap();
        assert_eq!(senders.len(), 1);
        assert_eq!(senders[0]["sender"], "");
        assert_eq!(senders[0]["mails_sent"], 5);
    }

    // -- unsubscribe surface (issue #41) ------------------------------------

    /// Sender rows carry `unsubscribe {url?, mailto?, one_click}` exactly when
    /// something was captured; the field is omitted entirely otherwise.
    #[tokio::test]
    async fn summary_includes_unsubscribe_only_when_captured() {
        let pool = memory_pool().await;
        sqlx::query(
            "CREATE TABLE sender_unsubscribe (
               sender TEXT PRIMARY KEY, https_url TEXT, mailto TEXT,
               one_click INTEGER NOT NULL DEFAULT 0,
               run_id INTEGER, updated_at_unix INTEGER NOT NULL DEFAULT 0)",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO senders VALUES ('a@b.com', 9), ('c@d.com', 5), ('e@f.com', 2)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO sender_unsubscribe (sender, https_url, mailto, one_click) VALUES \
             ('a@b.com', 'https://news.example/u?t=1', NULL, 1), \
             ('c@d.com', NULL, 'mailto:stop@example.com', 0), \
             ('ghost@example.com', 'https://ghost.example/u', NULL, 0)",
        )
        .execute(&pool)
        .await
        .unwrap();

        let summary = build_summary(&pool).await.unwrap();
        let senders = summary["senders"].as_array().unwrap();
        assert_eq!(senders.len(), 3);
        assert_eq!(
            senders[0]["unsubscribe"],
            json!({ "url": "https://news.example/u?t=1", "one_click": true })
        );
        assert_eq!(
            senders[1]["unsubscribe"],
            json!({ "mailto": "mailto:stop@example.com", "one_click": false })
        );
        // No capture: the field is absent, not null.
        assert!(
            !senders[2].as_object().unwrap().contains_key("unsubscribe"),
            "senders without capture must omit the field: {:?}",
            senders[2]
        );
    }

    /// A one_click flag without an https URL (hand-edited or corrupted row)
    /// is neutralized on the way out — RFC 8058 one-click means POST to the
    /// https target.
    #[tokio::test]
    async fn summary_neutralizes_one_click_without_https() {
        let pool = memory_pool().await;
        sqlx::query(
            "CREATE TABLE sender_unsubscribe (
               sender TEXT PRIMARY KEY, https_url TEXT, mailto TEXT,
               one_click INTEGER NOT NULL DEFAULT 0,
               run_id INTEGER, updated_at_unix INTEGER NOT NULL DEFAULT 0)",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO senders VALUES ('a@b.com', 3), ('empty@b.com', 1)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO sender_unsubscribe (sender, https_url, mailto, one_click) VALUES \
             ('a@b.com', NULL, 'mailto:u@example.com', 1), \
             ('empty@b.com', NULL, NULL, 1)",
        )
        .execute(&pool)
        .await
        .unwrap();

        let summary = build_summary(&pool).await.unwrap();
        let senders = summary["senders"].as_array().unwrap();
        assert_eq!(
            senders[0]["unsubscribe"],
            json!({ "mailto": "mailto:u@example.com", "one_click": false })
        );
        // A row with no target at all yields no field.
        assert!(!senders[1].as_object().unwrap().contains_key("unsubscribe"));
    }

    /// A database from before migration 3 (no sender_unsubscribe table) must
    /// keep serving the summary — no field, no 5xx.
    #[tokio::test]
    async fn summary_survives_a_pre_unsubscribe_database() {
        let pool = memory_pool().await; // baseline tables only
        sqlx::query("INSERT INTO senders VALUES ('a@b.com', 3)")
            .execute(&pool)
            .await
            .unwrap();
        let summary = build_summary(&pool)
            .await
            .expect("pre-migration database must not error");
        let senders = summary["senders"].as_array().unwrap();
        assert_eq!(senders.len(), 1);
        assert!(!senders[0].as_object().unwrap().contains_key("unsubscribe"));
    }

    // -- Phase B endpoint tests ---------------------------------------------

    /// Build a real on-disk database with Phase A's actual DDL (via
    /// `ingest::migrate`), so the tests exercise the same schema the ingester
    /// produces.
    async fn migrated_db(dir: &tempfile::TempDir) -> PathBuf {
        let db_path = dir.path().join("stats.db");
        let options = SqliteConnectOptions::new()
            .filename(&db_path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal);
        let mut conn = SqliteConnection::connect_with(&options).await.unwrap();
        ingest::migrate(&mut conn).await.unwrap();
        conn.close().await.ok();
        db_path
    }

    async fn exec(db_path: &Path, sql: &str) {
        let options = SqliteConnectOptions::new()
            .filename(db_path)
            .journal_mode(SqliteJournalMode::Wal);
        let mut conn = SqliteConnection::connect_with(&options).await.unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_string()))
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.ok();
    }

    async fn get_json(app: Router, uri: &str) -> (StatusCode, serde_json::Value) {
        let response = app
            .oneshot(
                HttpRequest::builder()
                    .uri(uri)
                    .header(header::HOST, "127.0.0.1:7878")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        let value = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        (status, value)
    }

    fn app_for(db_path: &Path) -> Router {
        build_router(Arc::new(AppState::new(db_path)))
    }

    /// End-to-end over HTTP: a migrated database serves the unsubscribe field,
    /// and a pre-migration file database (baseline tables, no
    /// sender_unsubscribe) still answers 200 with the field absent.
    #[tokio::test]
    async fn summary_endpoint_handles_migrated_and_pre_migration_dbs() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = migrated_db(&dir).await;
        exec(
            &db_path,
            "INSERT INTO senders VALUES ('a@b.com', 4);
             INSERT INTO sender_unsubscribe (sender, https_url, one_click)
               VALUES ('a@b.com', 'https://news.example/u', 1);",
        )
        .await;
        let (status, body) = get_json(app_for(&db_path), "/api/summary").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body["senders"][0]["unsubscribe"],
            json!({ "url": "https://news.example/u", "one_click": true })
        );

        // Pre-migration database: baseline tables only.
        let old_path = dir.path().join("old.db");
        let options = SqliteConnectOptions::new()
            .filename(&old_path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal);
        let mut conn = SqliteConnection::connect_with(&options).await.unwrap();
        sqlx::raw_sql(
            "CREATE TABLE seen_mails (mail_id string);
             CREATE TABLE senders (sender string, mails_sent int);
             INSERT INTO senders VALUES ('old@b.com', 2);",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        conn.close().await.ok();
        let (status, body) = get_json(app_for(&old_path), "/api/summary").await;
        assert_eq!(status, StatusCode::OK, "pre-migration db must not 5xx");
        assert_eq!(body["senders"][0]["sender"], "old@b.com");
        assert!(!body["senders"][0]
            .as_object()
            .unwrap()
            .contains_key("unsubscribe"));
    }

    /// Scan-path parity (issue #41 Phase U2): a database populated purely by
    /// the API-scan machinery — bare Gmail ids and captures written through
    /// the real single-writer channel, exactly as a live scan emits them —
    /// serves the full unsubscribe surface. The viewer is source-agnostic by
    /// construction; this proves it end-to-end rather than assuming it.
    #[tokio::test]
    async fn summary_serves_unsubscribe_for_a_scan_sourced_database() {
        use crate::ingest::{SeenMail, UnsubscribeCapture, WriteMsg};

        let dir = tempfile::tempdir().unwrap();
        let db_path = migrated_db(&dir).await;
        let options = SqliteConnectOptions::new()
            .filename(&db_path)
            .journal_mode(SqliteJournalMode::Wal);
        let mut conn = SqliteConnection::connect_with(&options).await.unwrap();
        let run_id = ingest::create_run(&mut conn, "gmail_api", None)
            .await
            .unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel::<WriteMsg>(16);
        let writer = tokio::spawn(ingest::db_writer(conn, rx, run_id));
        // What a scan emits per fetched message: the capture, then the Seen
        // row keyed by the bare Gmail id.
        tx.send(WriteMsg::Unsubscribe {
            sender: "news@example.com".into(),
            capture: UnsubscribeCapture {
                https_url: Some("https://news.example/u?tok=live".into()),
                mailto: None,
                one_click: true,
            },
            internal_date: Some(1_700_000_000_000),
        })
        .await
        .unwrap();
        tx.send(WriteMsg::Seen(SeenMail {
            message_id: "gmail-id-1".into(),
            sender: "news@example.com".into(),
            rfc_message_id: Some("m1@example.com".into()),
        }))
        .await
        .unwrap();
        tx.send(WriteMsg::Seen(SeenMail {
            message_id: "gmail-id-2".into(),
            sender: "quiet@example.com".into(),
            rfc_message_id: Some("m2@example.com".into()),
        }))
        .await
        .unwrap();
        drop(tx);
        writer.await.unwrap().unwrap();

        let (status, body) = get_json(app_for(&db_path), "/api/summary").await;
        assert_eq!(status, StatusCode::OK);
        let senders = body["senders"].as_array().unwrap();
        let news = senders
            .iter()
            .find(|row| row["sender"] == "news@example.com")
            .expect("scan-sourced sender missing from the summary");
        assert_eq!(
            news["unsubscribe"],
            json!({ "url": "https://news.example/u?tok=live", "one_click": true })
        );
        let quiet = senders
            .iter()
            .find(|row| row["sender"] == "quiet@example.com")
            .unwrap();
        assert!(!quiet.as_object().unwrap().contains_key("unsubscribe"));
    }

    #[tokio::test]
    async fn status_with_missing_db_is_200_and_onboardable() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("does-not-exist.db");
        let (status, body) = get_json(app_for(&db_path), "/api/status").await;
        assert_eq!(
            status,
            StatusCode::OK,
            "status must never 5xx on missing db"
        );
        assert_eq!(body["db"], "missing");
        assert!(body["active_run"].is_null());
        assert!(body["last_run"].is_null());
        assert_eq!(body["owns_active_run"], false);
        assert_eq!(body["mixed_sources"], false);
        // CSRF token slot: 32 CSPRNG bytes, hex-encoded.
        let token = body["csrf_token"].as_str().unwrap();
        assert_eq!(token.len(), 64);
        assert!(token.chars().all(|c| c.is_ascii_hexdigit()));
        // The read-only pool must not have created the file as a side effect.
        assert!(!db_path.exists(), "viewer must not create the database");
    }

    #[tokio::test]
    async fn status_with_empty_db_reports_empty() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = migrated_db(&dir).await;
        let (status, body) = get_json(app_for(&db_path), "/api/status").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["db"], "empty");
        assert!(body["active_run"].is_null());
        assert_eq!(body["ingest_lock_held"], false);
    }

    #[tokio::test]
    async fn status_without_ingest_runs_table_treats_runs_as_none() {
        // A pre-Phase-A database: baseline tables with data, no ingest_runs.
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("old.db");
        let options = SqliteConnectOptions::new()
            .filename(&db_path)
            .create_if_missing(true);
        let mut conn = SqliteConnection::connect_with(&options).await.unwrap();
        sqlx::query("CREATE TABLE seen_mails (mail_id string)")
            .execute(&mut conn)
            .await
            .unwrap();
        sqlx::query("CREATE TABLE senders (sender string, mails_sent int)")
            .execute(&mut conn)
            .await
            .unwrap();
        sqlx::query("INSERT INTO seen_mails VALUES ('m1')")
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.ok();

        let (status, body) = get_json(app_for(&db_path), "/api/status").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["db"], "ready");
        assert!(body["active_run"].is_null());
        assert!(body["last_run"].is_null());

        let (status, body) = get_json(app_for(&db_path), "/api/runs").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["runs"].as_array().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn status_with_active_and_finished_runs() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = migrated_db(&dir).await;
        exec(&db_path, "INSERT INTO seen_mails (mail_id) VALUES ('m1')").await;
        exec(
            &db_path,
            "INSERT INTO ingest_runs \
             (run_id, source, state, started_at_unix, updated_at_unix, finished_at_unix, \
              messages_seen, messages_new, error_kind, error) \
             VALUES (1, 'gmail_api', 'failed', 100, 150, 150, 10, 5, \
                     'policy_enforced', 'Error 400: policy_enforced')",
        )
        .await;
        exec(
            &db_path,
            "INSERT INTO ingest_runs \
             (run_id, source, state, started_at_unix, updated_at_unix, \
              messages_seen, messages_new, bytes_total, bytes_done, mbox_path) \
             VALUES (2, 'mbox', 'running', 200, 205, 1000, 900, 50000, 25000, '/tmp/a.mbox')",
        )
        .await;

        let (status, body) = get_json(app_for(&db_path), "/api/status").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["db"], "ready");
        let active = &body["active_run"];
        assert_eq!(active["run_id"], 2);
        assert_eq!(active["source"], "mbox");
        assert_eq!(active["state"], "running");
        assert_eq!(active["messages_seen"], 1000);
        assert_eq!(active["bytes_total"], 50000);
        assert_eq!(active["bytes_done"], 25000);
        let last = &body["last_run"];
        assert_eq!(last["run_id"], 1);
        assert_eq!(last["state"], "failed");
        assert_eq!(last["error_kind"], "policy_enforced");
        assert_eq!(body["owns_active_run"], false);
        // First observation of this run: no rate window yet.
        assert!(body["rate_per_sec"].is_null());
        assert!(body["now_unix"].as_u64().unwrap() > 0);
    }

    /// mixed_sources means "both keyspaces present AND at least one scan row
    /// still lacks its Message-ID": single-source databases never trigger it,
    /// an unrepaired mix does (with the count the UI copy needs), and a
    /// backfilled mix does not.
    #[tokio::test]
    async fn status_mixed_sources_tracks_keyspaces_and_repair_state() {
        // Single source (scan only), even unrepaired: not mixed.
        let dir = tempfile::tempdir().unwrap();
        let db_path = migrated_db(&dir).await;
        exec(
            &db_path,
            "INSERT INTO seen_mails (mail_id, rfc_message_id) VALUES \
             ('g1', NULL), ('g2', NULL)",
        )
        .await;
        let (_, body) = get_json(app_for(&db_path), "/api/status").await;
        assert_eq!(body["mixed_sources"], false);
        assert_eq!(body["unrepaired_count"], 0);

        // Both keyspaces with unrepaired scan rows: mixed, count exposed.
        exec(
            &db_path,
            "INSERT INTO seen_mails (mail_id, rfc_message_id) VALUES \
             ('mid:<m1@example.com>', 'm1@example.com')",
        )
        .await;
        let (_, body) = get_json(app_for(&db_path), "/api/status").await;
        assert_eq!(body["mixed_sources"], true);
        assert_eq!(body["unrepaired_count"], 2);

        // Repaired (every scan row has a Message-ID or the '' sentinel for
        // "fetched, has none"): the banner condition clears.
        exec(
            &db_path,
            "UPDATE seen_mails SET rfc_message_id = 'm2@example.com' WHERE mail_id = 'g1'",
        )
        .await;
        exec(
            &db_path,
            "UPDATE seen_mails SET rfc_message_id = '' WHERE mail_id = 'g2'",
        )
        .await;
        let (_, body) = get_json(app_for(&db_path), "/api/status").await;
        assert_eq!(body["mixed_sources"], false);
        assert_eq!(body["unrepaired_count"], 0);
    }

    /// Import-only databases are never "mixed", repaired or not.
    #[tokio::test]
    async fn status_mixed_sources_false_for_import_only_databases() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = migrated_db(&dir).await;
        exec(
            &db_path,
            "INSERT INTO seen_mails (mail_id, rfc_message_id) VALUES \
             ('mid:<m1@example.com>', 'm1@example.com'), ('mid:<m2@example.com>', 'm2@example.com')",
        )
        .await;
        let (_, body) = get_json(app_for(&db_path), "/api/status").await;
        assert_eq!(body["mixed_sources"], false);
        assert_eq!(body["unrepaired_count"], 0);
    }

    /// A pre-Phase-D database (no rfc_message_id column) that mixed sources:
    /// every scan row counts as unrepaired, and the status must not 5xx.
    #[tokio::test]
    async fn status_mixed_sources_handles_a_pre_phase_d_database() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("old.db");
        let options = SqliteConnectOptions::new()
            .filename(&db_path)
            .create_if_missing(true);
        let mut conn = SqliteConnection::connect_with(&options).await.unwrap();
        sqlx::query("CREATE TABLE seen_mails (mail_id string)")
            .execute(&mut conn)
            .await
            .unwrap();
        sqlx::query("CREATE TABLE senders (sender string, mails_sent int)")
            .execute(&mut conn)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO seen_mails (mail_id) VALUES \
             ('g1'), ('g2'), ('g3'), ('mid:<m1@example.com>')",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        conn.close().await.ok();

        let (status, body) = get_json(app_for(&db_path), "/api/status").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["db"], "ready");
        assert_eq!(body["mixed_sources"], true);
        assert_eq!(body["unrepaired_count"], 3);
    }

    #[tokio::test]
    async fn status_lock_probe_detects_a_running_ingester_without_truncating() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = migrated_db(&dir).await;
        let lock_path = ingest::ingest_lock_path(&db_path);
        // Pre-existing lockfile content must survive the probe (no truncate).
        std::fs::write(&lock_path, b"sentinel").unwrap();

        let (_, body) = get_json(app_for(&db_path), "/api/status").await;
        assert_eq!(body["ingest_lock_held"], false);

        // A live ingester holds the flock; the probe must see it and must not
        // steal or break it.
        let held = ingest::acquire_ingest_lock(&db_path).unwrap();
        let (_, body) = get_json(app_for(&db_path), "/api/status").await;
        assert_eq!(body["ingest_lock_held"], true);
        drop(held);

        let (_, body) = get_json(app_for(&db_path), "/api/status").await;
        assert_eq!(body["ingest_lock_held"], false);
        assert_eq!(
            std::fs::read(&lock_path).unwrap(),
            b"sentinel",
            "probe must never truncate the lockfile"
        );
    }

    #[tokio::test]
    async fn runs_endpoint_orders_and_limits() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = migrated_db(&dir).await;
        for id in 1..=5 {
            exec(
                &db_path,
                &format!(
                    "INSERT INTO ingest_runs (run_id, source, state, started_at_unix, \
                     updated_at_unix) VALUES ({id}, 'mbox', 'done', {id}00, {id}50)"
                ),
            )
            .await;
        }
        let (status, body) = get_json(app_for(&db_path), "/api/runs?limit=3").await;
        assert_eq!(status, StatusCode::OK);
        let runs = body["runs"].as_array().unwrap();
        assert_eq!(runs.len(), 3);
        // Newest first.
        assert_eq!(runs[0]["run_id"], 5);
        assert_eq!(runs[1]["run_id"], 4);
        assert_eq!(runs[2]["run_id"], 3);

        // Default limit, garbage limit, and missing db all behave.
        let (_, body) = get_json(app_for(&db_path), "/api/runs").await;
        assert_eq!(body["runs"].as_array().unwrap().len(), 5);
        let (_, body) = get_json(app_for(&db_path), "/api/runs?limit=bogus").await;
        assert_eq!(body["runs"].as_array().unwrap().len(), 5);
        let missing = dir.path().join("nope.db");
        let (status, body) = get_json(app_for(&missing), "/api/runs").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["runs"].as_array().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn new_routes_keep_security_headers_and_emit_no_cors() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = migrated_db(&dir).await;
        for uri in ["/api/status", "/api/runs"] {
            let response = app_for(&db_path)
                .oneshot(
                    HttpRequest::builder()
                        .uri(uri)
                        .header(header::HOST, "127.0.0.1:7878")
                        .header(header::ORIGIN, "https://evil.example")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            let headers = response.headers();
            assert_eq!(
                headers.get(header::CONTENT_SECURITY_POLICY).unwrap(),
                "default-src 'self'",
                "{uri} lost the CSP"
            );
            assert_eq!(
                headers.get(header::X_CONTENT_TYPE_OPTIONS).unwrap(),
                "nosniff"
            );
            assert_eq!(headers.get(header::REFERRER_POLICY).unwrap(), "no-referrer");
            assert!(
                headers.get(header::ACCESS_CONTROL_ALLOW_ORIGIN).is_none(),
                "{uri} must never emit CORS headers"
            );
            assert!(headers.get(header::ACCESS_CONTROL_ALLOW_METHODS).is_none());
        }
    }

    #[tokio::test]
    async fn new_routes_respect_the_host_guard() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = migrated_db(&dir).await;
        for uri in ["/api/status", "/api/runs"] {
            let response = app_for(&db_path)
                .oneshot(
                    HttpRequest::builder()
                        .uri(uri)
                        .header(header::HOST, "attacker.example")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN, "{uri}");
        }
    }

    #[tokio::test]
    async fn csrf_token_is_stable_per_process_state() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = migrated_db(&dir).await;
        let state = Arc::new(AppState::new(&db_path));
        let (_, a) = get_json(build_router(state.clone()), "/api/status").await;
        let (_, b) = get_json(build_router(state.clone()), "/api/status").await;
        assert_eq!(a["csrf_token"], b["csrf_token"]);
        // And two distinct viewer processes mint distinct tokens.
        let other = Arc::new(AppState::new(&db_path));
        assert_ne!(state.csrf_token, other.csrf_token);
    }

    #[test]
    fn origin_allowlist_is_loopback_http_only() {
        for good in [
            "http://127.0.0.1:7878",
            "http://127.0.0.1",
            "http://localhost:7878",
            "http://localhost",
            "http://localhost:1",
        ] {
            assert!(origin_allowed(good, None), "{good} should be allowed");
        }
        for bad in [
            "https://127.0.0.1:7878",
            "https://accounts.google.com",
            "http://evil.example",
            "http://127.0.0.1.evil.example",
            "http://localhost:",
            "http://localhost:7878/path",
            "http://localhost:78x8",
            "null",
            "",
        ] {
            assert!(!origin_allowed(bad, None), "{bad} must be rejected");
        }
    }

    #[test]
    fn public_origin_parses_strictly_and_canonicalizes() {
        for (raw, canonical) in [
            ("https://stats.example.com", "https://stats.example.com"),
            ("https://Stats.Example.COM", "https://stats.example.com"),
            ("https://stats.example.com:443", "https://stats.example.com"),
            (
                "https://stats.example.com:8443",
                "https://stats.example.com:8443",
            ),
            ("http://nas.lan:7878", "http://nas.lan:7878"),
            ("http://nas.lan:80", "http://nas.lan"),
            ("http://10.0.0.5:7878", "http://10.0.0.5:7878"),
        ] {
            let origin = PublicOrigin::parse(raw).unwrap_or_else(|e| panic!("{raw}: {e}"));
            assert_eq!(origin.as_str(), canonical, "{raw}");
        }
        for bad in [
            "",
            "stats.example.com",
            "ftp://stats.example.com",
            "https://",
            "https://stats.example.com/",
            "https://stats.example.com/path",
            "https://stats.example.com?x=1",
            "https://user@stats.example.com",
            "https://*.example.com",
            "https://stats..example.com",
            "https://-stats.example.com",
            "https://stats.example.com:",
            "https://stats.example.com:0",
            "https://stats.example.com:99999",
            "https://stats.example.com:+443",
            "https://[::1]:7878",
            "https://stats.example.com https://evil.example",
        ] {
            assert!(
                PublicOrigin::parse(bad).is_err(),
                "{bad:?} must be rejected"
            );
        }
    }

    #[test]
    fn host_guard_admits_loopback_and_only_the_configured_public_host() {
        // Default: loopback names only, any port — exactly the old behavior.
        for good in ["127.0.0.1", "127.0.0.1:7878", "localhost", "localhost:1"] {
            assert!(host_allowed(good, None), "{good}");
        }
        for bad in [
            "stats.example.com",
            "attacker.example",
            "",
            "127.0.0.1.evil.example",
        ] {
            assert!(!host_allowed(bad, None), "{bad}");
        }

        let default_port = PublicOrigin::parse("https://stats.example.com").unwrap();
        for good in [
            "stats.example.com",
            "STATS.EXAMPLE.COM",
            "stats.example.com:443",
            "localhost:7878",
            "127.0.0.1",
        ] {
            assert!(host_allowed(good, Some(&default_port)), "{good}");
        }
        for bad in [
            "stats.example.com:80",
            "stats.example.com:8443",
            "stats.example.com:",
            "stats.example.com:+443",
            "sub.stats.example.com",
            "stats.example.com.evil.example",
            "example.com",
            "attacker.example",
        ] {
            assert!(!host_allowed(bad, Some(&default_port)), "{bad}");
        }

        // An explicit non-default port must be present in Host.
        let custom_port = PublicOrigin::parse("https://stats.example.com:8443").unwrap();
        assert!(host_allowed("stats.example.com:8443", Some(&custom_port)));
        assert!(!host_allowed("stats.example.com", Some(&custom_port)));
        assert!(!host_allowed("stats.example.com:443", Some(&custom_port)));
    }

    #[test]
    fn origin_allowlist_adds_exactly_the_public_origin() {
        let public = PublicOrigin::parse("https://stats.example.com").unwrap();
        for good in [
            "https://stats.example.com",
            "http://127.0.0.1:7878",
            "http://localhost",
        ] {
            assert!(origin_allowed(good, Some(&public)), "{good}");
        }
        for bad in [
            "http://stats.example.com",
            "https://stats.example.com:443",
            "https://stats.example.com:8443",
            "https://stats.example.com/",
            "https://STATS.example.com",
            "https://sub.stats.example.com",
            "https://stats.example.com.evil.example",
            "https://evil.example",
            "https://127.0.0.1:7878",
            "null",
            "",
        ] {
            assert!(!origin_allowed(bad, Some(&public)), "{bad}");
        }
        // And without one, the public origin is just another foreign origin.
        assert!(!origin_allowed("https://stats.example.com", None));
    }

    #[test]
    fn bind_address_defaults_to_loopback_and_rejects_non_addresses() {
        assert!(parse_bind_addr(None).unwrap().is_loopback());
        assert!(parse_bind_addr(Some("127.0.0.1")).unwrap().is_loopback());
        assert_eq!(
            parse_bind_addr(Some("0.0.0.0")).unwrap().to_string(),
            "0.0.0.0"
        );
        assert_eq!(parse_bind_addr(Some("::")).unwrap().to_string(), "::");
        for bad in ["localhost", "0.0.0.0:7878", "all", "10.0.0"] {
            assert!(parse_bind_addr(Some(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn constant_time_eq_compares_correctly() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"ab"));
        assert!(!constant_time_eq(b"", b"a"));
        assert!(constant_time_eq(b"", b""));
    }

    #[test]
    fn mbox_path_validation_is_stat_plus_magic_only() {
        let dir = tempfile::tempdir().unwrap();
        let good = dir.path().join("mail.mbox");
        std::fs::write(&good, b"From a@example.com\nFrom: a@example.com\n\nhi\n").unwrap();
        assert_eq!(validate_mbox_path(good.to_str().unwrap()).unwrap(), good);

        let not_mbox = dir.path().join("notes.txt");
        std::fs::write(&not_mbox, b"not mail").unwrap();
        for (raw, expected) in [
            ("relative/mail.mbox", "absolute"),
            (
                dir.path().join("missing.mbox").to_str().unwrap(),
                "cannot read",
            ),
            (dir.path().to_str().unwrap(), "not a regular file"),
            (not_mbox.to_str().unwrap(), "does not look like an mbox"),
        ] {
            let err = validate_mbox_path(raw).unwrap_err();
            assert!(err.contains(expected), "{raw}: {err}");
        }
    }

    #[test]
    fn log_ring_caps_lines_and_line_length() {
        let ring = Mutex::new(VecDeque::new());
        for i in 0..(LOG_RING_LINES + 30) {
            push_log_line(&ring, format!("line {i}"));
        }
        push_log_line(&ring, "x".repeat(LOG_LINE_MAX + 100));
        let ring = ring.lock().unwrap();
        assert_eq!(ring.len(), LOG_RING_LINES);
        assert_eq!(ring.front().unwrap(), "line 31");
        assert_eq!(ring.back().unwrap().len(), LOG_LINE_MAX);
    }

    #[test]
    fn rate_window_computes_rates_and_resets_across_runs() {
        let mut window = RateWindow::default();
        let t0 = Instant::now();
        // First sample: no span yet.
        assert_eq!(window.observe(t0, 1, 100, Some(1000)), (None, None));
        // Two seconds later, 80 more messages and 8000 more bytes.
        let (msg, bytes) = window.observe(t0 + Duration::from_secs(2), 1, 180, Some(9000));
        assert_eq!(msg, Some(40.0));
        assert_eq!(bytes, Some(4000.0));

        // ETA from bytes: (50000-9000)/4000 = 10.25 → 11s.
        let eta = compute_eta(180, Some(9000), Some(50_000), None, msg, bytes);
        assert_eq!(eta, Some(11));
        // ETA from message estimate when no byte totals exist.
        let eta = compute_eta(180, None, None, Some(580), msg, None);
        assert_eq!(eta, Some(10));
        // No forward progress ⇒ no ETA rather than a division blowup.
        let (msg, _) = window.observe(t0 + Duration::from_secs(3), 1, 180, Some(9000));
        assert!(eta_is_none_when_rate_zero(msg));

        // A new run id resets the window.
        assert_eq!(
            window.observe(t0 + Duration::from_secs(4), 2, 5, None),
            (None, None)
        );
    }

    fn eta_is_none_when_rate_zero(msg_rate: Option<f64>) -> bool {
        compute_eta(180, None, None, Some(580), msg_rate.map(|_| 0.0), None).is_none()
    }
}
