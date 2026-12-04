//! HTTP routes, the query gate (concurrency + cache) and the optional password.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::{Query, Request, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode, Uri};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::get;
use axum::Router;
use base64::Engine;
use bytes::Bytes;
use serde_json::{json, Value};
use tokio::sync::{Mutex, Semaphore};
use tracing::{debug, warn};

use crate::catalog::{build_table, group_columns, ColumnRow, SpecRow, Table};
use crate::config::Config;
use crate::convert;
use crate::flight::{Flight, QueryResult};
use crate::sql::{self, Range, MAX_POINTS, MAX_ROWS};

/// Queries the viewer runs at once. The server has a small reader pool (4 by
/// default) shared with ingestors and consumers; the viewer takes at most two.
const MAX_CONCURRENT: usize = 2;
/// Requests allowed to wait for a slot before new ones get "busy".
const MAX_WAITING: usize = 10;
const CATALOG_TTL: Duration = Duration::from_secs(60);
const RESULT_TTL: Duration = Duration::from_secs(30);
const SYMBOLS_TTL: Duration = Duration::from_secs(600);
const CACHE_MAX_ENTRIES: usize = 256;
const MAX_RESULT_BYTES: usize = 32 << 20;

const DAY_MS: i64 = 86_400_000;
const HOUR_MS: i64 = 3_600_000;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub struct AppState {
    pub cfg: Config,
    pub flight: Flight,
    gate: Semaphore,
    waiting: AtomicUsize,
    cache: Mutex<HashMap<String, (Instant, Bytes)>>,
    catalog: Mutex<Option<(Instant, Arc<Catalog>)>>,
}

pub struct Catalog {
    pub tables: Vec<Table>,
    pub watermarks: Vec<Value>,
}

impl Catalog {
    fn table(&self, name: &str) -> Option<&Table> {
        self.tables.iter().find(|t| t.name == name)
    }
}

impl AppState {
    pub fn new(cfg: Config) -> anyhow::Result<Arc<Self>> {
        let flight = Flight::new(&cfg.flight_uri)?;
        Ok(Arc::new(Self {
            cfg,
            flight,
            gate: Semaphore::new(MAX_CONCURRENT),
            waiting: AtomicUsize::new(0),
            cache: Mutex::new(HashMap::new()),
            catalog: Mutex::new(None),
        }))
    }
}

// ─── errors ──────────────────────────────────────────────────────────────────

pub struct ApiError(StatusCode, String);

impl ApiError {
    fn bad(msg: impl Into<String>) -> Self {
        Self(StatusCode::BAD_REQUEST, msg.into())
    }
    fn upstream(msg: impl Into<String>) -> Self {
        Self(StatusCode::BAD_GATEWAY, msg.into())
    }
}

fn json_response(status: StatusCode, body: Bytes) -> Response {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from(body))
        .unwrap()
}

impl From<ApiError> for Response {
    fn from(e: ApiError) -> Self {
        let body = serde_json::to_vec(&json!({ "error": e.1 })).unwrap_or_default();
        json_response(e.0, body.into())
    }
}

type ApiResult = Result<Bytes, ApiError>;

fn finish(r: ApiResult) -> Response {
    match r {
        Ok(b) => json_response(StatusCode::OK, b),
        Err(e) => e.into(),
    }
}

fn to_bytes(v: &Value) -> ApiResult {
    serde_json::to_vec(v)
        .map(Bytes::from)
        .map_err(|e| ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
}

// ─── query gate ──────────────────────────────────────────────────────────────

async fn run_query(st: &AppState, sql: &str, max_rows: usize) -> Result<QueryResult, ApiError> {
    if st.waiting.fetch_add(1, Ordering::SeqCst) >= MAX_WAITING + MAX_CONCURRENT {
        st.waiting.fetch_sub(1, Ordering::SeqCst);
        return Err(ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "查询排队已满，请稍后再试".into(),
        ));
    }
    let permit = st.gate.acquire().await;
    let started = Instant::now();
    debug!(sql, "query");
    let r = st.flight.query(sql, max_rows, MAX_RESULT_BYTES).await;
    drop(permit);
    st.waiting.fetch_sub(1, Ordering::SeqCst);
    match r {
        Ok(r) => {
            debug!(rows = r.num_rows(), ms = started.elapsed().as_millis() as u64, "query done");
            Ok(r)
        }
        Err(e) => {
            warn!(error = %e, sql, "query failed");
            Err(ApiError::upstream(e))
        }
    }
}

/// Serve from the result cache when fresh, else compute and store.
async fn cached<F, Fut>(st: &AppState, key: String, ttl: Duration, f: F) -> ApiResult
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = ApiResult>,
{
    {
        let cache = st.cache.lock().await;
        if let Some((at, body)) = cache.get(&key) {
            if at.elapsed() < ttl {
                return Ok(body.clone());
            }
        }
    }
    let body = f().await?;
    let mut cache = st.cache.lock().await;
    if cache.len() >= CACHE_MAX_ENTRIES {
        cache.retain(|_, (at, _)| at.elapsed() < SYMBOLS_TTL);
        if cache.len() >= CACHE_MAX_ENTRIES {
            cache.clear();
        }
    }
    cache.insert(key, (Instant::now(), body.clone()));
    Ok(body)
}

// ─── catalog ─────────────────────────────────────────────────────────────────

async fn catalog(st: &AppState, refresh: bool) -> Result<Arc<Catalog>, ApiError> {
    let mut slot = st.catalog.lock().await;
    if let Some((at, c)) = slot.as_ref() {
        if !refresh && at.elapsed() < CATALOG_TTL {
            return Ok(c.clone());
        }
    }
    let c = Arc::new(load_catalog(st).await?);
    *slot = Some((Instant::now(), c.clone()));
    Ok(c)
}

async fn load_catalog(st: &AppState) -> Result<Catalog, ApiError> {
    let tables = run_query(
        st,
        "SELECT table_name, estimated_size FROM duckdb_tables() \
         WHERE schema_name = 'data' AND database_name = current_database() AND NOT temporary ORDER BY 1",
        10_000,
    )
    .await?;
    let columns = run_query(
        st,
        "SELECT table_name, column_name, data_type FROM duckdb_columns() \
         WHERE schema_name = 'data' AND database_name = current_database() ORDER BY table_name, column_index",
        100_000,
    )
    .await?;
    // Older databases may lack these system tables: carry on without them.
    let specs = run_query(
        st,
        "SELECT table_name, writer, writer_version, time_column, CAST(period_seconds AS BIGINT) AS period_seconds \
         FROM data.table_specs",
        10_000,
    )
    .await
    .ok();
    let marks = run_query(
        st,
        "SELECT table_name, ingestor, epoch_ms(duck_time) AS duck_ms, CAST(max_lag_seconds AS BIGINT) AS max_lag, \
         epoch_ms(updated_at) AS updated_ms FROM data.watermark ORDER BY 1",
        10_000,
    )
    .await
    .ok();

    let b = &tables.batches;
    let names = convert::str_column(b, "table_name").map_err(ApiError::upstream)?;
    let sizes = convert::i64_column(b, "estimated_size").map_err(ApiError::upstream)?;

    let b = &columns.batches;
    let ct = convert::str_column(b, "table_name").map_err(ApiError::upstream)?;
    let cn = convert::str_column(b, "column_name").map_err(ApiError::upstream)?;
    let cty = convert::str_column(b, "data_type").map_err(ApiError::upstream)?;
    let mut cols = group_columns(
        ct.into_iter()
            .zip(cn)
            .zip(cty)
            .filter_map(|((t, n), ty)| {
                Some(ColumnRow {
                    table: t?,
                    name: n?,
                    ty: ty.unwrap_or_default(),
                })
            })
            .collect(),
    );

    let mut spec_map: HashMap<String, SpecRow> = HashMap::new();
    if let Some(s) = specs.as_ref().filter(|s| !s.batches.is_empty()) {
        let b = &s.batches;
        let st_ = |c: &str| convert::str_column(b, c).unwrap_or_default();
        let (tn, w, wv, tc) = (st_("table_name"), st_("writer"), st_("writer_version"), st_("time_column"));
        let ps = convert::i64_column(b, "period_seconds").unwrap_or_default();
        for (i, name) in tn.iter().enumerate() {
            if let Some(name) = name.clone() {
                spec_map.insert(
                    name,
                    SpecRow {
                        writer: w.get(i).cloned().flatten(),
                        writer_version: wv.get(i).cloned().flatten(),
                        time_column: tc.get(i).cloned().flatten(),
                        period_seconds: ps.get(i).copied().flatten(),
                    },
                );
            }
        }
    }

    let mut watermarks = Vec::new();
    let mut mark_ms: HashMap<String, i64> = HashMap::new();
    if let Some(m) = marks.as_ref().filter(|m| !m.batches.is_empty()) {
        let b = &m.batches;
        let tn = convert::str_column(b, "table_name").unwrap_or_default();
        let ing = convert::str_column(b, "ingestor").unwrap_or_default();
        let duck = convert::i64_column(b, "duck_ms").unwrap_or_default();
        let lag = convert::i64_column(b, "max_lag").unwrap_or_default();
        let upd = convert::i64_column(b, "updated_ms").unwrap_or_default();
        for (i, table) in tn.iter().enumerate() {
            if let (Some(t), Some(d)) = (table, duck.get(i).copied().flatten()) {
                mark_ms.insert(t.clone(), d);
            }
            watermarks.push(json!({
                "table": table,
                "ingestor": ing.get(i).cloned().flatten(),
                "duck_ms": duck.get(i).copied().flatten(),
                "max_lag_seconds": lag.get(i).copied().flatten(),
                "updated_ms": upd.get(i).copied().flatten(),
            }));
        }
    }

    let tables = names
        .into_iter()
        .zip(sizes)
        .filter_map(|(n, s)| {
            let n = n?;
            let c = cols.remove(&n).unwrap_or_default();
            Some(build_table(&n, s.unwrap_or(0), c, spec_map.get(&n), mark_ms.get(&n).copied()))
        })
        .collect();
    Ok(Catalog { tables, watermarks })
}

// ─── parameters ──────────────────────────────────────────────────────────────

type Params = Query<HashMap<String, String>>;

fn p_str<'a>(q: &'a HashMap<String, String>, k: &str) -> Option<&'a str> {
    q.get(k).map(|s| s.trim()).filter(|s| !s.is_empty())
}

fn p_i64(q: &HashMap<String, String>, k: &str) -> Result<Option<i64>, ApiError> {
    match p_str(q, k) {
        None => Ok(None),
        Some(s) => s
            .parse::<i64>()
            .map(Some)
            .map_err(|_| ApiError::bad(format!("参数 {k} 不是整数：{s}"))),
    }
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// Requested window, or `default_span_ms` ending at the table's watermark (or now).
fn range_param(q: &HashMap<String, String>, t: &Table, default_span_ms: i64) -> Result<Range, ApiError> {
    let reference = t.watermark_ms.unwrap_or_else(now_ms);
    let to = p_i64(q, "to")?.unwrap_or(reference + 60_000);
    let from = p_i64(q, "from")?.unwrap_or(to - default_span_ms);
    if from >= to {
        return Err(ApiError::bad("起点必须早于终点"));
    }
    Ok(Range { from_ms: from, to_ms: to })
}

async fn table_param(st: &AppState, q: &HashMap<String, String>) -> Result<(Arc<Catalog>, String), ApiError> {
    let name = p_str(q, "table").ok_or_else(|| ApiError::bad("缺少参数 table"))?;
    let cat = catalog(st, false).await?;
    if cat.table(name).is_none() {
        return Err(ApiError(StatusCode::NOT_FOUND, format!("没有这张表：data.{name}")));
    }
    Ok((cat, name.to_string()))
}

fn cache_key(uri: &Uri) -> String {
    uri.path_and_query().map(|p| p.as_str().to_string()).unwrap_or_default()
}

// ─── handlers ────────────────────────────────────────────────────────────────

async fn overview(State(st): State<Arc<AppState>>, Query(q): Params) -> Response {
    finish(async {
        let cat = catalog(&st, p_str(&q, "refresh").is_some()).await?;
        let server = match st.flight.ping().await {
            Ok(v) => v,
            Err(e) => json!({ "error": e }),
        };
        to_bytes(&json!({
            "viewer_version": VERSION,
            "server": server,
            "now_ms": now_ms(),
            "tables": cat.tables,
            "watermarks": cat.watermarks,
        }))
    }
    .await)
}

async fn symbols(State(st): State<Arc<AppState>>, Query(q): Params, uri: Uri) -> Response {
    finish(async {
        let (cat, name) = table_param(&st, &q).await?;
        let t = cat.table(&name).unwrap().clone();
        cached(&st, cache_key(&uri), SYMBOLS_TTL, || async {
            let list = match sql::symbols_sql(&t, t.watermark_ms.unwrap_or_else(now_ms)) {
                Some(sql) => {
                    let r = run_query(&st, &sql, 5000).await?;
                    convert::str_column(&r.batches, "symbol")
                        .map_err(ApiError::upstream)?
                        .into_iter()
                        .flatten()
                        .collect()
                }
                None => Vec::new(),
            };
            to_bytes(&json!({ "symbols": list }))
        })
        .await
    }
    .await)
}

async fn rows(State(st): State<Arc<AppState>>, Query(q): Params, uri: Uri) -> Response {
    finish(async {
        let (cat, name) = table_param(&st, &q).await?;
        let t = cat.table(&name).unwrap().clone();
        let symbol = p_str(&q, "symbol").filter(|_| t.has_symbol).map(str::to_string);
        let limit = p_i64(&q, "limit")?.unwrap_or(200).clamp(1, MAX_ROWS as i64) as usize;
        let range = match &t.time_column {
            Some(_) => {
                let r = range_param(&q, &t, HOUR_MS)?;
                if t.is_big() {
                    let max = if symbol.is_some() { 31 * DAY_MS } else { DAY_MS };
                    if r.span_ms() > max {
                        return Err(ApiError::bad(if symbol.is_some() {
                            "这张表很大：带 symbol 时区间最长 31 天"
                        } else {
                            "这张表很大：不带 symbol 时区间最长 1 天"
                        }));
                    }
                }
                Some(r)
            }
            // No time column: a plain LIMIT stops early, but a symbol filter on a big
            // table could scan all of it looking for matches.
            None if t.is_big() && symbol.is_some() => {
                return Err(ApiError::bad("这张表很大且没有时间列，不能按 symbol 筛选"));
            }
            None => None,
        };
        cached(&st, cache_key(&uri), RESULT_TTL, || async {
            let sql = sql::rows_sql(&t, symbol.as_deref(), range, limit);
            let started = Instant::now();
            let r = run_query(&st, &sql, limit).await?;
            let names = convert::column_names(&r.batches);
            let columns: Vec<Value> = if names.is_empty() {
                t.columns.iter().map(|c| json!({ "name": c.name, "type": c.ty })).collect()
            } else {
                names
                    .iter()
                    .map(|n| json!({ "name": n, "type": t.column(n).map(|c| c.ty.clone()) }))
                    .collect()
            };
            let rows = convert::display_rows(&r.batches, limit).map_err(ApiError::upstream)?;
            to_bytes(&json!({
                "columns": columns,
                "rows": rows,
                "from_ms": range.map(|r| r.from_ms),
                "to_ms": range.map(|r| r.to_ms),
                "truncated": r.truncated,
                "elapsed_ms": started.elapsed().as_millis() as u64,
            }))
        })
        .await
    }
    .await)
}

fn require_symbol(t: &Table, q: &HashMap<String, String>) -> Result<Option<String>, ApiError> {
    if !t.has_symbol {
        return Ok(None);
    }
    p_str(q, "symbol")
        .map(|s| Some(s.to_string()))
        .ok_or_else(|| ApiError::bad("请先选择 symbol"))
}

async fn kline(State(st): State<Arc<AppState>>, Query(q): Params, uri: Uri) -> Response {
    finish(async {
        let (cat, name) = table_param(&st, &q).await?;
        let t = cat.table(&name).unwrap().clone();
        if !t.ohlc || t.time_column.is_none() {
            return Err(ApiError::bad("这张表没有 open/high/low/close 和时间列，不能画 K 线"));
        }
        let symbol = require_symbol(&t, &q)?;
        let range = range_param(&q, &t, 7 * DAY_MS)?;
        let base = t.period_seconds.unwrap_or(60);
        let bucket = sql::choose_bucket(range.span_ms(), base, p_i64(&q, "bucket")?, MAX_POINTS);
        cached(&st, cache_key(&uri), RESULT_TTL, || async {
            let started = Instant::now();
            let sql = sql::kline_sql(&t, symbol.as_deref(), range, bucket, base);
            let r = run_query(&st, &sql, MAX_POINTS).await?;
            let b = &r.batches;
            let col = |n: &str| convert::f64_column(b, n).map_err(ApiError::upstream);
            let ts: Vec<Option<i64>> = convert::i64_column(b, "t").map_err(ApiError::upstream)?;
            let v = if t.volume_column.is_some() && !b.is_empty() { Some(col("v")?) } else { None };
            let (o, h, l, c) = if b.is_empty() {
                (vec![], vec![], vec![], vec![])
            } else {
                (col("o")?, col("h")?, col("l")?, col("c")?)
            };
            to_bytes(&json!({
                "t": ts, "o": o, "h": h, "l": l, "c": c, "v": v,
                "volume_column": t.volume_column,
                "bucket": bucket,
                "base": base,
                "from_ms": range.from_ms,
                "to_ms": range.to_ms,
                "truncated": r.truncated,
                "elapsed_ms": started.elapsed().as_millis() as u64,
            }))
        })
        .await
    }
    .await)
}

async fn series(State(st): State<Arc<AppState>>, Query(q): Params, uri: Uri) -> Response {
    finish(async {
        let (cat, name) = table_param(&st, &q).await?;
        let t = cat.table(&name).unwrap().clone();
        if t.time_column.is_none() {
            return Err(ApiError::bad("这张表没有时间列，不能画时间序列"));
        }
        let column = p_str(&q, "col").ok_or_else(|| ApiError::bad("缺少参数 col"))?.to_string();
        if !t.numeric_columns.contains(&column) {
            return Err(ApiError::bad(format!("{column} 不是这张表的数值列")));
        }
        let symbols: Vec<String> = p_str(&q, "symbols")
            .unwrap_or("")
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if t.has_symbol && symbols.is_empty() {
            return Err(ApiError::bad("请先选择 symbol"));
        }
        if symbols.len() > 3 {
            return Err(ApiError::bad("最多同时画 3 个 symbol"));
        }
        let range = range_param(&q, &t, 7 * DAY_MS)?;
        let base = t.period_seconds.unwrap_or(60);
        let bucket = sql::choose_bucket(range.span_ms(), base, p_i64(&q, "bucket")?, MAX_POINTS);
        cached(&st, cache_key(&uri), RESULT_TTL, || async {
            let started = Instant::now();
            let sql = sql::series_sql(&t, &column, &symbols, range, bucket);
            let r = run_query(&st, &sql, MAX_POINTS * symbols.len().max(1)).await?;
            let b = &r.batches;
            let (xs, ys) = if b.is_empty() {
                (vec![], vec![vec![]; symbols.len().max(1)])
            } else {
                let ts = convert::i64_column(b, "t").map_err(ApiError::upstream)?;
                let vs = convert::f64_column(b, "v").map_err(ApiError::upstream)?;
                let ss = if t.has_symbol {
                    Some(convert::str_column(b, "s").map_err(ApiError::upstream)?)
                } else {
                    None
                };
                convert::pivot_series(&ts, ss.as_deref(), &vs, &symbols)
            };
            let names: Vec<String> = if t.has_symbol { symbols.clone() } else { vec![column.clone()] };
            let series: Vec<Value> = names
                .iter()
                .zip(ys)
                .map(|(n, v)| json!({ "name": n, "values": v }))
                .collect();
            to_bytes(&json!({
                "t": xs,
                "series": series,
                "column": column,
                "bucket": bucket,
                "base": base,
                "from_ms": range.from_ms,
                "to_ms": range.to_ms,
                "truncated": r.truncated,
                "elapsed_ms": started.elapsed().as_millis() as u64,
            }))
        })
        .await
    }
    .await)
}

// ─── static files ────────────────────────────────────────────────────────────

const JS: &str = "text/javascript; charset=utf-8";
const CSS: &str = "text/css; charset=utf-8";

/// Every file the page uses: (path under static/, content type, compiled-in copy).
/// Only these are served, from the binary or from `DUCKPORT_VIEWER_STATIC_DIR`.
const ASSETS: &[(&str, &str, &str)] = &[
    ("index.html", "text/html; charset=utf-8", include_str!("../static/index.html")),
    ("app.js", JS, include_str!("../static/app.js")),
    ("charts.js", JS, include_str!("../static/charts.js")),
    ("app.css", CSS, include_str!("../static/app.css")),
    ("vendor/uPlot.iife.min.js", JS, include_str!("../static/vendor/uPlot.iife.min.js")),
    ("vendor/uPlot.min.css", CSS, include_str!("../static/vendor/uPlot.min.css")),
];

async fn asset(st: &AppState, name: &str) -> Response {
    let Some(&(_, ctype, embedded)) = ASSETS.iter().find(|(n, _, _)| *n == name) else {
        return Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Body::from("not found"))
            .unwrap();
    };
    if let Some(dir) = &st.cfg.static_dir {
        // Read on every request so an edit shows up on reload; fall back to the
        // compiled-in copy when the file is missing.
        match tokio::fs::read(dir.join(name)).await {
            Ok(body) => {
                return Response::builder()
                    .header(header::CONTENT_TYPE, ctype)
                    .header(header::CACHE_CONTROL, "no-store")
                    .body(Body::from(body))
                    .unwrap();
            }
            Err(e) => warn!(file = name, error = %e, "static file not readable from DUCKPORT_VIEWER_STATIC_DIR; using the built-in copy"),
        }
    }
    Response::builder()
        .header(header::CONTENT_TYPE, ctype)
        .header(header::CACHE_CONTROL, "no-cache")
        .header(header::ETAG, format!("\"{VERSION}\""))
        .body(Body::from(embedded))
        .unwrap()
}

async fn index(State(st): State<Arc<AppState>>) -> Response {
    asset(&st, "index.html").await
}

async fn static_file(State(st): State<Arc<AppState>>, uri: Uri) -> Response {
    let name = uri.path().strip_prefix("/static/").unwrap_or("");
    asset(&st, name).await
}

// ─── password and headers ────────────────────────────────────────────────────

/// Constant-time comparison so the password cannot be guessed byte by byte.
fn same(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// HTTP Basic: any user name, the configured password.
pub fn password_ok(headers: &HeaderMap, password: &str) -> bool {
    let Some(v) = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let Some(enc) = v.strip_prefix("Basic ").or_else(|| v.strip_prefix("basic ")) else {
        return false;
    };
    let Ok(dec) = base64::engine::general_purpose::STANDARD.decode(enc.trim()) else {
        return false;
    };
    let Some(pos) = dec.iter().position(|b| *b == b':') else {
        return false;
    };
    same(&dec[pos + 1..], password.as_bytes())
}

async fn guard(State(st): State<Arc<AppState>>, req: Request, next: Next) -> Response {
    if let Some(pw) = &st.cfg.password {
        if !password_ok(req.headers(), pw) {
            return Response::builder()
                .status(StatusCode::UNAUTHORIZED)
                .header(header::WWW_AUTHENTICATE, "Basic realm=\"duckport viewer\", charset=\"UTF-8\"")
                .body(Body::from("需要口令"))
                .unwrap();
        }
    }
    let mut resp = next.run(req).await;
    let h = resp.headers_mut();
    h.insert("x-content-type-options", HeaderValue::from_static("nosniff"));
    h.insert("x-frame-options", HeaderValue::from_static("DENY"));
    h.insert("referrer-policy", HeaderValue::from_static("no-referrer"));
    h.insert(
        "content-security-policy",
        HeaderValue::from_static(
            "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; \
             connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'",
        ),
    );
    resp
}

pub fn router(st: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/static/{*path}", get(static_file))
        .route("/api/overview", get(overview))
        .route("/api/symbols", get(symbols))
        .route("/api/rows", get(rows))
        .route("/api/kline", get(kline))
        .route("/api/series", get(series))
        .layer(middleware::from_fn_with_state(st.clone(), guard))
        .with_state(st)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn basic(user_pass: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        let enc = base64::engine::general_purpose::STANDARD.encode(user_pass);
        h.insert(header::AUTHORIZATION, format!("Basic {enc}").parse().unwrap());
        h
    }

    #[test]
    fn basic_auth() {
        assert!(password_ok(&basic("anyone:s3cret:x"), "s3cret:x"));
        assert!(password_ok(&basic(":pw"), "pw"));
        assert!(!password_ok(&basic("u:pw2"), "pw"));
        assert!(!password_ok(&basic("nocolon"), "pw"));
        assert!(!password_ok(&HeaderMap::new(), "pw"));
        let mut h = HeaderMap::new();
        h.insert(header::AUTHORIZATION, "Bearer x".parse().unwrap());
        assert!(!password_ok(&h, "pw"));
    }

    #[tokio::test]
    async fn static_files_from_dir_and_whitelist() {
        let dir = std::env::temp_dir().join(format!("duckport-viewer-static-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("charts.js"), "// edited").unwrap();
        std::fs::write(dir.join("secret.txt"), "no").unwrap();
        let cfg = Config {
            flight_uri: "http://127.0.0.1:1".into(),
            listen: "127.0.0.1:0".parse().unwrap(),
            password: None,
            static_dir: Some(dir.clone()),
        };
        let st = AppState::new(cfg).unwrap();
        let body = |r: Response| async move { axum::body::to_bytes(r.into_body(), 1 << 22).await.unwrap() };
        // edited file on disk wins, and is not cached by the browser
        let r = asset(&st, "charts.js").await;
        assert_eq!(r.headers()[header::CACHE_CONTROL], "no-store");
        assert_eq!(&body(r).await[..], b"// edited");
        // missing on disk: the built-in copy
        assert_eq!(&body(asset(&st, "app.css").await).await[..], APP_CSS_FOR_TEST.as_bytes());
        // only listed files, never arbitrary paths
        assert_eq!(asset(&st, "secret.txt").await.status(), StatusCode::NOT_FOUND);
        assert_eq!(asset(&st, "../Cargo.toml").await.status(), StatusCode::NOT_FOUND);
        std::fs::remove_dir_all(dir).ok();
    }

    const APP_CSS_FOR_TEST: &str = include_str!("../static/app.css");

    #[test]
    fn catalog_types() {
        assert!(crate::catalog::is_numeric_type("DECIMAL(38,18)"));
        assert!(!crate::catalog::is_numeric_type("VARCHAR"));
    }
}
