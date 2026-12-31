//! The routes, the line of writes, and the one shape of an error.

use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, FromRequest, Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{Next, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use humemdb::{Database, Error, Rows, Type, Value};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value as Json, json};
use tokio::sync::{OwnedSemaphorePermit, RwLock, Semaphore};

use crate::auth::{self, Access, Tokens};
use crate::engine::{self, Limits, Query};
use crate::transactions::{Times, Transactions};
use crate::{mcp, schema, values};

/// The most writes that wait for the one that runs; each holds its request in memory.
const LINE: usize = 64;

/// How long `/health` waits for a read.
const HEALTH_WAIT: Duration = Duration::from_secs(5);

pub struct Server {
    pub(crate) db: Database,
    /// The full path of the file, which no error shows.
    path: String,
    tokens: Tokens,
    pub(crate) allow_hosts: Vec<String>,
    pub(crate) limits: Limits,
    pub(crate) request_limit: usize,
    pub(crate) uploads: Arc<Semaphore>,
    write_wait: Duration,
    /// The one line of writes: first come, first served.
    pub line: Arc<Semaphore>,
    waiting: AtomicUsize,
    /// Since when the write that runs has run.
    writing: Mutex<Option<Instant>>,
    /// Held shared by every call into the engine, so that a stop can wait for them.
    pub jobs: Arc<RwLock<()>>,
    pub stopping: AtomicBool,
    pub(crate) transactions: Transactions,
    probe: Arc<Semaphore>,
}

impl Server {
    pub fn new(db: Database, tokens: Tokens, config: &crate::cli::Config) -> Server {
        Server {
            path: db
                .path()
                .map(|p| p.display().to_string())
                .unwrap_or_default(),
            db,
            tokens,
            allow_hosts: config.allow_hosts.clone(),
            limits: config.limits,
            request_limit: config.request_limit,
            uploads: Arc::new(Semaphore::new(4)),
            write_wait: config.write_wait,
            line: Arc::new(Semaphore::new(1)),
            waiting: AtomicUsize::new(0),
            writing: Mutex::new(None),
            jobs: Arc::new(RwLock::new(())),
            stopping: AtomicBool::new(false),
            transactions: Transactions::new(Times {
                idle: config.transaction_idle,
                lifetime: config.transaction_time,
            }),
            probe: Arc::new(Semaphore::new(1)),
        }
    }

    /// Run `f` on a thread of its own: the engine blocks. It runs to its end also when the client
    /// has gone.
    pub(crate) async fn job<T: Send + 'static>(
        self: &Arc<Self>,
        f: impl FnOnce(&Server) -> Result<T, Failure> + Send + 'static,
    ) -> Result<T, Failure> {
        if self.stopping.load(Ordering::SeqCst) {
            return Err(Failure::stopping());
        }
        let running = self.jobs.clone().read_owned().await;
        if self.stopping.load(Ordering::SeqCst) {
            return Err(Failure::stopping());
        }
        let server = self.clone();
        tokio::task::spawn_blocking(move || {
            let _running = running;
            f(&server)
        })
        .await
        .map_err(|_| Failure::new("internal", "the request failed inside the server"))?
    }

    /// Wait in the line of writes until the ones before have ended. The turn lasts as long as the
    /// permit is held.
    async fn turn(&self) -> Result<OwnedSemaphorePermit, Failure> {
        let turn = {
            let _place = Place::take(&self.waiting)?;
            tokio::time::timeout(self.write_wait, self.line.clone().acquire_owned()).await
        };
        match turn {
            Ok(Ok(turn)) => Ok(turn),
            Ok(Err(_)) => Err(Failure::stopping()),
            Err(_) => Err(Failure::new(
                "busy",
                "the writes before this one did not end in time; nothing was written",
            )
            .fix("send it again")),
        }
    }

    /// Run `f` when the writes before it have ended.
    pub(crate) async fn write<T: Send + 'static>(
        self: &Arc<Self>,
        f: impl FnOnce(&Server) -> Result<T, Failure> + Send + 'static,
    ) -> Result<T, Failure> {
        let turn = self.turn().await?;
        self.job(move |server| {
            let _turn = turn;
            if server.stopping.load(Ordering::SeqCst) {
                return Err(Failure::stopping());
            }
            let _writing = server.writes_now();
            f(server)
        })
        .await
    }

    /// Tell `/health` that a write runs, until this is dropped.
    pub(crate) fn writes_now(&self) -> Writing<'_> {
        *lock(&self.writing) = Some(Instant::now());
        Writing(&self.writing)
    }

    /// Run one statement as a read, which can never write, and give `render` its answer. `None` when
    /// the statement would write; the limits are what is left for that write.
    pub(crate) async fn try_read(
        self: &Arc<Self>,
        query: Query,
        limits: Limits,
        render: impl FnOnce(&Rows) -> Json + Send + 'static,
    ) -> Result<(Query, Option<Json>, Limits), Failure> {
        self.job(move |s| {
            let start = Instant::now();
            let read = match engine::read(&s.db, &query, &limits) {
                Ok(a) => Some(render(&a)),
                Err(e) if engine::writes(&e) => None,
                Err(e) => return Err(s.failure(&e)),
            };
            Ok((query, read, limits.after(start)))
        })
        .await
    }

    /// Run one statement that writes, in the line of writes.
    pub(crate) async fn write_one(
        self: &Arc<Self>,
        query: Query,
        limits: Limits,
        render: impl FnOnce(&Rows) -> Json + Send + 'static,
    ) -> Result<Json, Failure> {
        self.write(move |s| {
            engine::write(&s.db, &query, &limits)
                .map(|a| render(&a))
                .map_err(|e| s.failure(&e))
        })
        .await
    }

    /// The error of the engine, without the folders of the file.
    pub(crate) fn failure(&self, e: &Error) -> Failure {
        let (code, message, fix) = engine::error_parts(e);
        let name = self.path.rsplit(['/', '\\']).next().unwrap_or_default();
        let hide = |text: String| match self.path.is_empty() {
            true => text,
            false => text.replace(&self.path, name),
        };
        Failure {
            code,
            message: hide(message),
            fix: fix.map(hide),
            unread: false,
        }
    }
}

/// A place in the line of writes.
struct Place<'a>(&'a AtomicUsize);

impl Place<'_> {
    fn take(waiting: &AtomicUsize) -> Result<Place<'_>, Failure> {
        let place = Place(waiting);
        if waiting.fetch_add(1, Ordering::SeqCst) >= LINE {
            return Err(
                Failure::new("busy", "too many writes wait; nothing was written")
                    .fix("send it again"),
            );
        }
        Ok(place)
    }
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

pub(crate) struct Writing<'a>(&'a Mutex<Option<Instant>>);

impl Drop for Writing<'_> {
    fn drop(&mut self) {
        *lock(self.0) = None;
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// An error, in the one shape of every route.
#[derive(Debug)]
pub struct Failure {
    pub(crate) code: &'static str,
    pub(crate) message: String,
    pub(crate) fix: Option<String>,
    /// Whether the request was refused before its body was read to the end.
    unread: bool,
}

impl Failure {
    pub(crate) fn new(code: &'static str, message: impl Into<String>) -> Failure {
        Failure {
            code,
            message: message.into(),
            fix: None,
            unread: false,
        }
    }

    /// The server does not read the rest and closes the connection: the answer says so, or the client keeps the
    /// connection and loses its next request.
    pub(crate) fn unread(mut self) -> Failure {
        self.unread = true;
        self
    }

    pub(crate) fn fix(mut self, fix: impl Into<String>) -> Failure {
        self.fix = Some(fix.into());
        self
    }

    fn stopping() -> Failure {
        Failure::new("busy", "the server is stopping; nothing was written")
    }

    pub(crate) fn invalid(message: impl Into<String>) -> Failure {
        Failure::new("invalid", message)
    }

    pub(crate) fn read_token() -> Failure {
        Failure::new("read_only", "this token can only read; nothing was written")
    }

    fn only_read() -> Failure {
        Failure::new(
            "read_only",
            "the request says read, and this writes; nothing was written",
        )
        .fix("leave out \"read\": true to write")
    }

    /// The one shape of an error.
    pub(crate) fn body(&self) -> Json {
        let mut error = json!({"code": self.code, "message": self.message});
        if let Some(fix) = &self.fix {
            error["fix"] = fix.as_str().into();
        }
        json!({ "error": error })
    }

    /// The error of statement `i` of a batch.
    fn at(mut self, i: usize) -> Failure {
        self.message = format!("statement {i}: {}", self.message);
        self
    }
}

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        let status = match self.code {
            "unauthorized" => StatusCode::UNAUTHORIZED,
            "forbidden" | "read_only" => StatusCode::FORBIDDEN,
            "not_found" => StatusCode::NOT_FOUND,
            "method" => StatusCode::METHOD_NOT_ALLOWED,
            "timeout" => StatusCode::REQUEST_TIMEOUT,
            "too_large" => StatusCode::PAYLOAD_TOO_LARGE,
            // a statement is interrupted when the server stops
            "busy" | "interrupted" => StatusCode::SERVICE_UNAVAILABLE,
            "internal" | "corrupt" | "io" | "open" => StatusCode::INTERNAL_SERVER_ERROR,
            _ => StatusCode::BAD_REQUEST,
        };
        let mut response = json_response(status, &self.body());
        if self.unread {
            response.headers_mut().insert(
                header::CONNECTION,
                header::HeaderValue::from_static("close"),
            );
        }
        if status == StatusCode::UNAUTHORIZED {
            response.headers_mut().insert(
                header::WWW_AUTHENTICATE,
                header::HeaderValue::from_static("Bearer"),
            );
        }
        response
    }
}

pub(crate) fn json_response(status: StatusCode, body: &Json) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "application/json")],
        body.to_string(),
    )
        .into_response()
}

pub fn router(server: Arc<Server>) -> Router {
    let tools = mcp::service(&server);
    Router::new()
        .route(
            "/mcp",
            post(move |State(s): State<Arc<Server>>, request: Request| {
                mcp::post(s, tools.clone(), request)
            }),
        )
        .route("/v1/sql", post(sql))
        .route("/v1/sql/arrow", post(sql_arrow))
        .route("/v1/cypher", post(cypher))
        .route("/v1/transaction/begin", post(begin))
        .route("/v1/transaction/sql", post(transaction_sql))
        .route("/v1/transaction/cypher", post(transaction_cypher))
        .route("/v1/transaction/batch", post(transaction_batch))
        .route("/v1/transaction/commit", post(end))
        .route("/v1/transaction/rollback", post(rollback))
        .route("/v1/batch", post(batch))
        .route("/v1/import", post(crate::import::import))
        .route("/v1/schema", get(schema_of))
        .route("/health", get(health))
        .fallback(async || Failure::new("not_found", "there is no such route").unread())
        .method_not_allowed_fallback(async || {
            Failure::new("method", "this route does not take this method").unread()
        })
        .layer(DefaultBodyLimit::max(server.request_limit))
        // in front of every route, also the two fallbacks
        .layer(from_fn_with_state(server.clone(), gate))
        .with_state(server)
}

/// `Host` and `Origin`, then the token, which only `/health` does without.
async fn gate(State(server): State<Arc<Server>>, mut request: Request, next: Next) -> Response {
    if !auth::host_and_origin(request.headers(), request.uri(), &server.allow_hosts) {
        return Failure::new(
            "forbidden",
            "this server does not answer to that Host or Origin",
        )
        .fix("use localhost or 127.0.0.1, or start the server with --allow-host NAME")
        .unread()
        .into_response();
    }
    if request.uri().path() != "/health" {
        let Some(access) = server.tokens.check(request.headers()) else {
            return Failure::new("unauthorized", "a token is needed")
                .fix("send the header Authorization: Bearer <token>")
                .unread()
                .into_response();
        };
        request.extensions_mut().insert(access);
    }
    next.run(request).await
}

/// What a request may lower.
#[derive(Deserialize, Default)]
struct Lower {
    timeout_s: Option<f64>,
    max_rows: Option<usize>,
    max_bytes: Option<usize>,
}

impl Lower {
    fn of(&self, operator: Limits) -> Result<Limits, Failure> {
        let time = match self.timeout_s {
            Some(s) if s > 0.0 => Duration::try_from_secs_f64(s)
                .unwrap_or(operator.time)
                .min(operator.time),
            Some(_) => return Err(Failure::invalid("timeout_s is above 0")),
            None => operator.time,
        };
        Ok(Limits {
            time,
            rows: self.max_rows.unwrap_or(operator.rows).min(operator.rows),
            bytes: self.max_bytes.unwrap_or(operator.bytes).min(operator.bytes),
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct One {
    query: String,
    params: Option<Json>,
    /// Refuse a statement that would write, also with the token that may.
    #[serde(default)]
    read: bool,
    timeout_s: Option<f64>,
    max_rows: Option<usize>,
    max_bytes: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    statements: Vec<Step>,
    #[serde(default)]
    read: bool,
    timeout_s: Option<f64>,
    max_rows: Option<usize>,
    max_bytes: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
    sql: Option<String>,
    cypher: Option<String>,
    params: Option<Json>,
}

async fn body<T: DeserializeOwned>(server: &Server, request: Request) -> Result<T, Failure> {
    let bytes = whole(server, request).await?;
    serde_json::from_slice(&bytes).map_err(|e| Failure::invalid(format!("the request: {e}")))
}

/// The bytes of a request, under the size limit and with integers that all fit.
pub(crate) async fn whole(server: &Server, request: Request) -> Result<Bytes, Failure> {
    // the router's `DefaultBodyLimit` is the limit that this reads under
    let bytes = Bytes::from_request(request, &()).await.map_err(|e| {
        if e.status() == StatusCode::PAYLOAD_TOO_LARGE {
            let limit = server.request_limit;
            Failure::new("too_large", format!("a request is at most {limit} bytes"))
        } else {
            Failure::invalid("the request did not arrive whole")
        }
        .unread()
    })?;
    values::check_integers(&bytes)
        .map_err(|why| Failure::invalid(why).fix("for a float, write it with a point"))?;
    Ok(bytes)
}

pub(crate) fn params_of(
    cypher: bool,
    text: String,
    params: Option<Json>,
    step: Option<values::Step<'_>>,
) -> Result<Query, Failure> {
    let decode = |v| values::decode(v, step).map_err(Failure::invalid);
    Ok(if cypher {
        let params = match params {
            None | Some(Json::Null) => Map::new(),
            Some(Json::Object(o)) => o,
            Some(_) => {
                return Err(Failure::invalid(
                    "the params of Cypher are an object: {\"name\": value}",
                ));
            }
        };
        Query::Cypher(
            text,
            params
                .into_iter()
                .map(|(k, v)| Ok((k, decode(v)?)))
                .collect::<Result<_, Failure>>()?,
        )
    } else {
        let params = match params {
            None | Some(Json::Null) => Vec::new(),
            Some(Json::Array(a)) => a,
            Some(_) => {
                return Err(Failure::invalid(
                    "the params of SQL are a list, one value for each ?",
                ));
            }
        };
        Query::Sql(
            text,
            params.into_iter().map(decode).collect::<Result<_, _>>()?,
        )
    })
}

/// An answer in JSON.
pub(crate) fn answer(rows: &Rows) -> Json {
    let types = rows.types();
    let mut out = json!({
        "columns": rows.columns.as_ref(),
        "rows": rows
            .iter()
            .map(|row| {
                Json::Array(
                    row.iter()
                        .enumerate()
                        .map(|(i, v)| values::encode(v, types.get(i)))
                        .collect(),
                )
            })
            .collect::<Vec<_>>(),
        "truncated": rows.truncated,
    });
    if let Some(n) = rows.changes {
        out["changes"] = n.into();
    }
    if let Some(id) = rows.last_insert_rowid {
        out["last_insert_rowid"] = values::encode(humemdb::CellRef::Integer(id), None);
    }
    if let Some(c) = &rows.counters {
        out["counters"] = json!({
            "nodes_created": c.nodes_created,
            "nodes_deleted": c.nodes_deleted,
            "relationships_created": c.relationships_created,
            "relationships_deleted": c.relationships_deleted,
            "properties_set": c.properties_set,
        });
    }
    if !rows.notices.is_empty() {
        out["notices"] = rows.notices.clone().into();
    }
    out
}

async fn sql(State(s): State<Arc<Server>>, request: Request) -> Result<Response, Failure> {
    one(s, request, false).await
}

async fn cypher(State(s): State<Arc<Server>>, request: Request) -> Result<Response, Failure> {
    one(s, request, true).await
}

async fn statement(
    s: &Server,
    request: Request,
    cypher: bool,
) -> Result<(Query, Limits, bool), Failure> {
    let one: One = body(s, request).await?;
    one.parse(s, cypher)
}

impl One {
    fn parse(self, s: &Server, cypher: bool) -> Result<(Query, Limits, bool), Failure> {
        let one = self;
        let limits = Lower {
            timeout_s: one.timeout_s,
            max_rows: one.max_rows,
            max_bytes: one.max_bytes,
        }
        .of(s.limits)?;
        let only_read = one.read;
        let query = params_of(cypher, one.query, one.params, None)?;
        Ok((query, limits, only_read))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Begin {
    read_only: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InTransaction {
    transaction: String,
    statement: One,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EndTransaction {
    transaction: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchInTransaction {
    transaction: String,
    batch: Batch,
}

async fn begin(State(s): State<Arc<Server>>, request: Request) -> Result<Response, Failure> {
    let owner = access(&request)?;
    let start: Begin = body(&s, request).await?;
    let opened = if start.read_only {
        s.job(move |s| s.transactions.begin_read(s, owner)).await?
    } else if owner == Access::Read {
        return Err(Failure::read_token());
    } else {
        // another process may hold the file: what the line leaves of the wait is for it
        let until = Instant::now() + s.write_wait;
        let turn = s.turn().await?;
        s.job(move |s| s.transactions.begin_write(s, owner, turn, until))
            .await?
    };
    Ok(json_response(StatusCode::OK, &Transactions::opened(opened)))
}

async fn transaction_sql(
    State(s): State<Arc<Server>>,
    request: Request,
) -> Result<Response, Failure> {
    in_transaction(s, request, false).await
}

async fn transaction_cypher(
    State(s): State<Arc<Server>>,
    request: Request,
) -> Result<Response, Failure> {
    in_transaction(s, request, true).await
}

async fn in_transaction(
    s: Arc<Server>,
    request: Request,
    cypher: bool,
) -> Result<Response, Failure> {
    let owner = access(&request)?;
    let call: InTransaction = body(&s, request).await?;
    let (query, limits, only_read) = call.statement.parse(&s, cypher)?;
    let out = s
        .job(move |s| {
            s.transactions
                .run(owner, &call.transaction, limits, |tx, write, cancel, _| {
                    if write && only_read {
                        return Err(Failure::new(
                            "misuse",
                            "read() and read_cypher() are not taken in a transaction that can \
                             write",
                        )
                        .fix(
                            "use execute() or cypher() there, or end it, or use \
                             `conn.transaction(read_only=True)`",
                        ));
                    }
                    // an idle transaction is no stuck write, a statement that does not end is
                    let _writing = write.then(|| s.writes_now());
                    engine::run_owned(tx, &query, cancel.clone())
                        .map(|rows| answer(&rows))
                        .map_err(|e| s.failure(&e))
                })
        })
        .await?;
    Ok(json_response(StatusCode::OK, &out))
}

/// The statements of one `executemany` in a transaction that writes: all of them, or none, and
/// what the transaction did before stays.
async fn transaction_batch(
    State(s): State<Arc<Server>>,
    request: Request,
) -> Result<Response, Failure> {
    let owner = access(&request)?;
    let call: BatchInTransaction = body(&s, request).await?;
    let batch = call.batch;
    let limits = Lower {
        timeout_s: batch.timeout_s,
        max_rows: batch.max_rows,
        max_bytes: batch.max_bytes,
    }
    .of(s.limits)?;
    let out = s
        .job(move |s| {
            s.transactions.run(
                owner,
                &call.transaction,
                limits,
                |tx, write, cancel, limits| {
                    if !write || batch.read {
                        return Err(Failure::new(
                            "misuse",
                            "a batch runs in a transaction that writes",
                        ));
                    }
                    let _writing = s.writes_now();
                    tx.begin_call().map_err(|e| s.failure(&e))?;
                    let done = steps_in(s, &batch.statements, limits, true, |query| {
                        engine::run_owned(tx, query, cancel.clone())
                    });
                    tx.end_call(done.is_ok()).map_err(|e| s.failure(&e))?;
                    match done? {
                        Ran::Done(done) => Ok(results(done)),
                        Ran::Writes => {
                            Err(Failure::new("internal", "a write was taken for a read"))
                        }
                    }
                },
            )
        })
        .await?;
    Ok(json_response(StatusCode::OK, &out))
}

async fn end(State(s): State<Arc<Server>>, request: Request) -> Result<Response, Failure> {
    finish(s, request, false).await
}

async fn rollback(State(s): State<Arc<Server>>, request: Request) -> Result<Response, Failure> {
    finish(s, request, true).await
}

async fn finish(s: Arc<Server>, request: Request, rollback: bool) -> Result<Response, Failure> {
    let owner = access(&request)?;
    let end: EndTransaction = body(&s, request).await?;
    s.job(move |s| s.transactions.end(s, owner, &end.transaction, rollback))
        .await?;
    Ok(json_response(StatusCode::OK, &json!({"ended": true})))
}

/// A statement is run as a read first. One that would write then waits in the line.
async fn one(s: Arc<Server>, request: Request, cypher: bool) -> Result<Response, Failure> {
    let access = access(&request)?;
    let (query, limits, only_read) = statement(&s, request, cypher).await?;
    let (query, read, left) = s.try_read(query, limits, answer).await?;
    let out = match read {
        Some(out) => out,
        None if access == Access::Read => return Err(Failure::read_token()),
        None if only_read => return Err(Failure::only_read()),
        None => s.write_one(query, left, answer).await?,
    };
    Ok(json_response(StatusCode::OK, &out))
}

/// Even a write token gets just one read. Finish the stream before sending a success status.
async fn sql_arrow(State(s): State<Arc<Server>>, request: Request) -> Result<Response, Failure> {
    let access = access(&request)?;
    let (query, limits, _) = statement(&s, request, false).await?;
    let bytes = s
        .job(move |s| {
            let rows = match engine::read(&s.db, &query, &limits) {
                Ok(rows) => rows,
                Err(e) if engine::writes(&e) && access == Access::Read => {
                    return Err(Failure::read_token());
                }
                Err(e) if engine::writes(&e) => {
                    return Err(Failure::new(
                        "read_only",
                        "the Arrow route only reads; nothing was written",
                    )
                    .fix("use POST /v1/sql or conn.execute() to write"));
                }
                Err(e) => return Err(s.failure(&e)),
            };
            if rows.truncated {
                return Err(Failure::new(
                    "too_large",
                    "the result exceeds the row or answer limit",
                )
                .fix("return fewer rows or lower the size of the selected columns"));
            }
            crate::arrow_out::stream(rows).map_err(|e| match e {
                arrow_schema::ArrowError::ComputeError(message) => {
                    Failure::new("too_large", message).fix("select fewer rows or smaller values")
                }
                _ => Failure::new("data", format!("cannot encode the Arrow result: {e}")),
            })
        })
        .await?;
    Ok((
        [(header::CONTENT_TYPE, "application/vnd.apache.arrow.stream")],
        bytes,
    )
        .into_response())
}

/// The value that `{"$step": n, "column": name}` stands for: that column in the first row of the
/// statement `n` before.
fn step_value(done: &[Rows], n: u64, column: &str) -> Result<Value, String> {
    let rows = &usize::try_from(n)
        .ok()
        .and_then(|n| done.get(n))
        .ok_or_else(|| format!("$step {n} does not name an earlier statement"))?;
    let i = rows
        .columns
        .iter()
        .position(|c| c == column)
        .ok_or_else(|| format!("$step {n} has no column {column:?}"))?;
    let value = rows
        .get(0)
        .map(|row| row.get(i))
        .ok_or_else(|| {
            if rows.truncated {
                format!("the limits of the request leave no row of $step {n}: raise max_rows or max_bytes")
            } else {
                format!("$step {n} returned no row")
            }
        })?
        .to_value();
    // the type of the column goes with the value
    Ok(match (value, rows.types().get(i)) {
        (Value::Text(t), Some(Type::Date)) => Value::Date(t),
        (Value::Text(t), Some(Type::DateTime | Type::LocalDateTime)) => Value::DateTime(t),
        // a stored vector as a `$vector` parameter gives it
        (Value::List(items), Some(Type::Vector)) => Value::Blob(
            items
                .iter()
                .flat_map(|x| match x {
                    Value::Real(f) => (*f as f32).to_le_bytes(),
                    Value::Integer(i) => (*i as f32).to_le_bytes(),
                    _ => f32::NAN.to_le_bytes(),
                })
                .collect(),
        ),
        (value, _) => value,
    })
}

enum Ran {
    Done(Vec<Rows>),
    /// A statement would write, and this run could only read.
    Writes,
}

/// The statements one after another, each through `run`. `write` says that they may write.
fn steps_in(
    server: &Server,
    steps: &[Step],
    limits: &Limits,
    write: bool,
    run: impl Fn(&Query) -> Result<Rows, Error>,
) -> Result<Ran, Failure> {
    let mut done: Vec<Rows> = Vec::with_capacity(steps.len());
    // the size limit is one for all answers together
    let mut bytes = limits.bytes;
    for (i, step) in steps.iter().enumerate() {
        // one value may stand in a list a million times: what one statement takes has the limit of
        // an answer
        let taken = Cell::new(0usize);
        let value = |n, column: &str| {
            let value = step_value(&done, n, column)?;
            taken.set(taken.get().saturating_add(values::size(&value)));
            if taken.get() > limits.bytes {
                return Err("the $step values of one statement are over max_bytes".to_owned());
            }
            Ok(value)
        };
        let query = match (&step.sql, &step.cypher) {
            (Some(text), None) => params_of(false, text.clone(), step.params.clone(), Some(&value)),
            (None, Some(text)) => params_of(true, text.clone(), step.params.clone(), Some(&value)),
            _ => Err(Failure::invalid(
                "a statement has sql or cypher, one of them",
            )),
        }
        .map_err(|e| e.at(i))?;
        let answer = {
            let _left = Limits { bytes, ..*limits }.enter();
            run(&query)
        };
        match answer {
            Ok(rows) => {
                bytes = bytes.saturating_sub(usize::try_from(rows.size()).unwrap_or(usize::MAX));
                done.push(rows);
            }
            Err(e) if !write && engine::writes(&e) => return Ok(Ran::Writes),
            Err(e) => return Err(server.failure(&e).at(i)),
        }
    }
    Ok(Ran::Done(done))
}

/// All statements in one transaction, which `write` says may write.
fn statements(
    server: &Server,
    steps: &[Step],
    limits: &Limits,
    write: bool,
) -> Result<Ran, Failure> {
    let _limits = limits.enter();
    let mut failed = None;
    let run = |tx: &humemdb::Transaction<'_>| {
        steps_in(server, steps, limits, write, |query| engine::run(tx, query)).map_err(|e| {
            failed = Some(e);
            Error::Rollback("a statement failed".into())
        })
    };
    let out = if write {
        server.db.transaction(run)
    } else {
        server.db.read_transaction(run)
    };
    out.map_err(|e| failed.unwrap_or_else(|| server.failure(&e)))
}

fn results(done: Vec<Rows>) -> Json {
    json!({"results": done.iter().map(answer).collect::<Vec<_>>()})
}

async fn batch(State(s): State<Arc<Server>>, request: Request) -> Result<Response, Failure> {
    let access = access(&request)?;
    let batch: Batch = body(&s, request).await?;
    let limits = Lower {
        timeout_s: batch.timeout_s,
        max_rows: batch.max_rows,
        max_bytes: batch.max_bytes,
    }
    .of(s.limits)?;
    let only_read = batch.read;
    let steps = batch.statements;
    let (steps, read, left) = s
        .job(move |s| {
            let start = Instant::now();
            let read = match statements(s, &steps, &limits, false)? {
                Ran::Done(done) => Some(results(done)),
                Ran::Writes => None,
            };
            // the reads before the first write have run once by now
            Ok((steps, read, limits.after(start)))
        })
        .await?;
    let out = match read {
        Some(out) => out,
        None if access == Access::Read => return Err(Failure::read_token()),
        None if only_read => return Err(Failure::only_read()),
        None => {
            s.write(move |s| match statements(s, &steps, &left, true)? {
                Ran::Done(done) => Ok(results(done)),
                Ran::Writes => Err(Failure::new("internal", "a write was taken for a read")),
            })
            .await?
        }
    };
    Ok(json_response(StatusCode::OK, &out))
}

pub(crate) fn access(request: &Request) -> Result<Access, Failure> {
    // the gate put it there
    request
        .extensions()
        .get::<Access>()
        .copied()
        .ok_or_else(|| Failure::new("unauthorized", "a token is needed"))
}

async fn schema_of(State(s): State<Arc<Server>>) -> Result<Response, Failure> {
    let out = s
        .job(|s| schema::read(&s.db, s.limits.time).map_err(|e| s.failure(&e)))
        .await?;
    Ok(json_response(StatusCode::OK, &out))
}

/// Whether reads work and the line of writes moves. It shows no data and does not wait for the
/// writer.
async fn health(State(s): State<Arc<Server>>) -> Result<Response, Failure> {
    let stuck = lock(&s.writing).is_some_and(|since| since.elapsed() > s.limits.time + HEALTH_WAIT);
    if stuck {
        return Err(Failure::new("busy", "a write has run for too long"));
    }
    let read = async {
        // one at a time: callers without a token cannot pile up reads
        let turn = s.probe.clone().acquire_owned().await;
        s.job(move |s| {
            let _turn = turn;
            engine::snapshot(&s.db, HEALTH_WAIT, |tx| {
                tx.query(
                    "SELECT count(*) FROM (SELECT 1 FROM sqlite_schema LIMIT 1)",
                    &[],
                )
                .map(|_| ())
            })
            .map_err(|_| Failure::new("internal", "a read failed"))
        })
        .await
    };
    tokio::time::timeout(HEALTH_WAIT, read)
        .await
        .map_err(|_| Failure::new("busy", "a read did not end in time"))??;
    Ok(json_response(StatusCode::OK, &json!({"ok": true})))
}
