use std::{
    future::Future,
    pin::{Pin, pin},
    sync::Arc,
    task::Poll,
    time::Duration,
};

use bytes::{Buf, Bytes};
use common_util::{
    runtime::global::{spawn_blocking_global, spawn_global},
    wait_group::WaitGroup,
};
use datafusion::{arrow::record_batch::RecordBatch, sql::parser::DFParser};
use futures::Stream;
use http_body_util::{BodyExt, Empty, Full, StreamBody, combinators::BoxBody};
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode,
    body::{Body, Frame},
    header::{CONTENT_TYPE, HeaderValue},
    service::{Service, service_fn},
};
use models::{Val, points};
use ql::{
    self, DataType, Token,
    ir::{
        ConditionalBinary, ConditionalExpression, ConditionalOperator, Expr, Literal, Measurement,
        TimeDimension, VarRef, VarRefDataType, WhereClause,
    },
    query::iterator::IteratorOptions,
};
use query_iterator::QueryIterator;
use serde::{Deserialize, Serialize};
use serde_json::{Map as JsonMap, Value as JsonValue, json};
use snafu::{ResultExt, Snafu, ensure};
use tokio::{net::TcpListener, sync::oneshot};
use tokio_util::{io::ReaderStream, sync::CancellationToken};
use tsdb::{
    engine::tsm1::{
        engine::Engine,
        iterator,
        query_iterator::{
            self, BoolIterator, FloatIterator, IntegerIterator, StringIterator, UnsignedIterator,
        },
        query_point,
    },
    shard::Shard,
};

use futures::TryStreamExt;
use internal_api::query_executor::QueryExecutor;
use metric::Registry;
use query::exec::{DedicatedExecutor, Executor, ExecutorConfig, PerQueryMemoryPoolConfig};
use query_df::{adapter::ShardBackend, catalog::ReefsSchemaProvider};
use query_executor::{CreateQueryExecutorArgs, QueryExecutorImpl};
use tsdb::shard::Shards;

use crate::{
    engine::{self},
    slow_trace,
};

const DEFAULT_CHUNKED: bool = true;
const DEFAULT_CHUNK_SIZE: i64 = 10000;

const ENCODING_FORMAT_JSON: i32 = 0;
const ENCODING_FORMAT_TEXT_CSV: i32 = 1;
const ENCODING_FORMAT_APP_CSV: i32 = 2;
const ENCODING_FORMAT_MESSAGE_PACK: i32 = 3;

/// Error type for Server.
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum Error {
    /// IO error.
    #[snafu(display("{source}"))]
    IO { source: std::io::Error },

    /// Point error.
    #[snafu(display("point error: {}", source))]
    Point { source: models::points::Error },

    /// Engine error.
    #[snafu(display("engine error: {}", source))]
    Engine {
        source: tsdb::engine::tsm1::engine::Error,
    },

    /// Shard error.
    #[snafu(display("shard error: {}", source))]
    Shard { source: tsdb::shard::Error },

    /// Hyper error.
    #[snafu(display("hyper error: {}", source))]
    Hyper { source: hyper::Error },

    /// String error.
    #[snafu(display("string error: {}", reason))]
    StringErr { reason: String },

    /// Invalid search request.
    #[snafu(display("{}", reason))]
    SearchRequest { reason: String },

    /// Unsupported /search content type.
    #[snafu(display(
        "unsupported /search content type: {}; supported content types are application/json, text/plain, application/sql, text/sql, or missing",
        content_type
    ))]
    UnsupportedSearchContentType { content_type: String },

    #[snafu(display("Error initializing tokio runtime: {}", source))]
    TokioRuntime { source: std::io::Error },
}

/// Result type for Server.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// HTTP service instance: holds a `ReefsSchemaProvider` (storage engine, which
/// owns the underlying shard) and a `QueryExecutorImpl` (query engine).
/// Constructed once at startup; cloned cheaply per connection since all fields
/// are `Arc`-wrapped.
#[derive(Clone)]
pub struct HttpInstance {
    pub schema_provider: Arc<ReefsSchemaProvider>,
    pub query_executor: Arc<QueryExecutorImpl>,
}

impl HttpInstance {
    pub fn new(shard: Arc<Shard>) -> Result<Self> {
        let backend = Arc::new(ShardBackend::new(Shards(vec![shard])));
        let schema_provider = Arc::new(ReefsSchemaProvider::new(backend));

        let metrics = Arc::new(metric::Registry::default());
        // 默认并发度：取系统逻辑 CPU 数，失败时回退到 4
        let parallelism =
            std::thread::available_parallelism().unwrap_or(std::num::NonZeroUsize::new(4).unwrap());
        let exec = Arc::new(Executor::new_with_config_and_executor(
            ExecutorConfig {
                target_query_partitions: parallelism,
                metric_registry: Arc::clone(&metrics),
                mem_pool_size: 1024 * 1024 * 1024, // 默认 1 GB
                per_query_mem_pool_config: PerQueryMemoryPoolConfig::Disabled,
                heap_memory_limit: None,
            },
            DedicatedExecutor::new(
                "datafusion",
                {
                    let mut builder = tokio::runtime::Builder::new_multi_thread();
                    builder.worker_threads(parallelism.get());
                    builder.enable_all();
                    builder
                },
                Arc::clone(&metrics),
            ),
        ));
        let query_executor = Arc::new(QueryExecutorImpl::new(CreateQueryExecutorArgs {
            write_buffer: Arc::clone(&schema_provider),
            exec,
            metrics: Arc::new(Registry::default()),
            datafusion_config: Arc::new(std::collections::HashMap::new()),
        }));
        Ok(Self {
            schema_provider,
            query_executor,
        })
    }
}

impl Service<Request<hyper::body::Incoming>> for HttpInstance {
    type Error = Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;
    type Response = Response<BoxBody<Bytes, hyper::Error>>;

    fn call(&self, req: Request<hyper::body::Incoming>) -> Self::Future {
        let instance = self.clone();
        Box::pin(async move { route(req, instance).await })
    }
}

/// This is our service handler. It receives a Request, routes on its
/// path, and returns a Future of a Response.
async fn route(
    req: Request<hyper::body::Incoming>,
    instance: HttpInstance,
) -> Result<Response<BoxBody<Bytes, hyper::Error>>> {
    match (req.method(), req.uri().path()) {
        (&Method::GET, "/") => Ok(Response::new(full(
            "ReefsDB is ok, try POSTing time series data to /write such as: `curl localhost:3000/write -XPOST -d \"cpu,host=server1 value=0.64 1735660800000000000\"`",
        ))),
        (&Method::POST, "/write") => {
            let b = req.collect().await.context(HyperSnafu)?.to_bytes();
            handle_write(&b, instance.schema_provider.shard()).await
        }
        (&Method::POST, "/update") => {
            let b = req.collect().await.context(HyperSnafu)?.to_bytes();
            handle_update(&b, instance.schema_provider.shard()).await
        }
        (&Method::POST, "/delete") => {
            let b = req.collect().await.context(HyperSnafu)?.to_bytes();
            handle_delete(&b, instance.schema_provider.shard()).await
        }
        (&Method::POST, "/query") => handle_query(req, instance.schema_provider.shard()).await,
        _ => {
            let mut not_found = Response::new(empty());
            *not_found.status_mut() = StatusCode::NOT_FOUND;
            Ok(not_found)
        }
    }
}

fn empty() -> BoxBody<Bytes, hyper::Error> {
    Empty::<Bytes>::new()
        .map_err(|never| match never {})
        .boxed()
}

fn full<T: Into<Bytes>>(chunk: T) -> BoxBody<Bytes, hyper::Error> {
    Full::new(chunk.into())
        .map_err(|never| match never {})
        .boxed()
}

/// A `400 Bad Request` carrying `msg` as the body (plain text or a serialized
/// JSON error). Used by the write/update/delete handlers for client errors.
fn bad_request<T: Into<Bytes>>(msg: T) -> Response<BoxBody<Bytes, hyper::Error>> {
    Response::builder()
        .status(StatusCode::BAD_REQUEST)
        .body(full(msg))
        .unwrap()
}

/// Parses InfluxDB line protocol and writes the points on a blocking thread,
/// shared by `/write` and `/update`. In a TSM engine a write is an UPSERT:
/// writing a point whose (series, timestamp) already exists overwrites its field
/// values (last-write-wins), which is exactly how an update is expressed here.
/// Returns the number of points written, or a ready-made `400` response on a
/// parse error, a write error, or a partial-parse failure.
async fn parse_and_write(
    buf: &[u8],
    sh: &Arc<Shard>,
) -> std::result::Result<usize, Response<BoxBody<Bytes, hyper::Error>>> {
    let (mut points, failed) = match points::parse_points(buf).context(PointSnafu) {
        Ok((points, failed)) => (points, failed),
        Err(e) => return Err(bad_request(e.to_string())),
    };
    let n = points.len();

    let (tx, rx) = oneshot::channel();
    let sh = Arc::clone(sh);
    spawn_blocking_global(move || {
        let _ = tx.send(sh.write_points(&mut points));
    });

    if let Err(e) = rx
        .await
        .expect("get result from shard write_point failed")
        .context(ShardSnafu)
    {
        return Err(bad_request(e.to_string()));
    }

    if let Some(failed) = failed {
        let query_res = QueryRes {
            code: u16::from(StatusCode::BAD_REQUEST),
            message: failed,
        };
        let serialized = serde_json::to_string(&query_res).unwrap();
        return Err(bad_request(serialized));
    }

    Ok(n)
}

async fn handle_write(
    buf: &[u8],
    sh: &Arc<Shard>,
) -> Result<Response<BoxBody<Bytes, hyper::Error>>> {
    match parse_and_write(buf, sh).await {
        Ok(_) => Ok(Response::builder()
            .status(StatusCode::NO_CONTENT)
            .body(full(Bytes::new()))
            .unwrap()),
        Err(resp) => Ok(resp),
    }
}

/// Upsert points via line protocol. A TSM engine has no in-place update: an
/// update is a write that overwrites the fields of any existing point at the
/// same (series, timestamp) — see `parse_and_write`. This differs from `/write`
/// only in the response, which reports the number of upserted points.
async fn handle_update(
    buf: &[u8],
    sh: &Arc<Shard>,
) -> Result<Response<BoxBody<Bytes, hyper::Error>>> {
    match parse_and_write(buf, sh).await {
        Ok(n) => {
            let body = serde_json::to_string(&QueryRes {
                code: u16::from(StatusCode::OK),
                message: format!("upserted {n} point(s)"),
            })
            .unwrap();
            Ok(Response::builder()
                .status(StatusCode::OK)
                .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
                .body(full(body))
                .unwrap())
        }
        Err(resp) => Ok(resp),
    }
}

/// Body of `POST /delete`. Mirrors how `/query` accepts a match: a measurement,
/// an inclusive `[start_time, end_time]` nanosecond range, and an optional
/// single `tag = value` `Condition`. Omitting `condition` deletes every series
/// of the measurement within the range.
#[derive(Debug, Deserialize)]
struct DeleteRequest {
    measurement: String,
    #[serde(default)]
    condition: Option<Condition>,
    start_time: i64,
    end_time: i64,
}

/// Delete points of a measurement in a time range, optionally filtered to a
/// single `tag = value` series. The `Condition` is consumed exactly like
/// `/query` does (lhs = tag key, rhs = tag value; `op` is currently treated as
/// equality). Returns `204 No Content`; a missing measurement is a successful
/// no-op, matching the storage layer.
async fn handle_delete(
    buf: &[u8],
    sh: &Arc<Shard>,
) -> Result<Response<BoxBody<Bytes, hyper::Error>>> {
    let req: DeleteRequest = match serde_json::from_slice(buf) {
        Ok(r) => r,
        Err(e) => return Ok(bad_request(e.to_string())),
    };

    // Optional single `tag = value` filter, applied per series inside the delete
    // predicate. No condition => every series matches (delete the whole
    // measurement within the range).
    let tag_filter: Option<(Vec<u8>, Vec<u8>)> = req
        .condition
        .as_ref()
        .map(|c| (c.lhs.clone().into_bytes(), c.rhs.clone().into_bytes()));
    let start = req.start_time;
    let end = req.end_time;
    let measurement = req.measurement.into_bytes();

    let (tx, rx) = oneshot::channel();
    let sh = Arc::clone(sh);
    spawn_blocking_global(move || {
        // Per-series predicate: `(name, tags) -> (min, max, should_delete)`. The
        // time range is the same for every series; the tag filter decides which
        // series are in scope.
        let predicate = move |_name: &[u8], tags: &models::Tags| -> (i64, i64, bool) {
            let should_delete = match &tag_filter {
                Some((k, v)) => tags.get(k) == Some(v.as_slice()),
                None => true,
            };
            (start, end, should_delete)
        };
        let _ = tx.send(sh.delete_series_range_by_measurement(&measurement, Some(predicate)));
    });

    match rx
        .await
        .expect("get result from shard delete failed")
        .context(ShardSnafu)
    {
        Ok(()) => Ok(Response::builder()
            .status(StatusCode::NO_CONTENT)
            .body(full(Bytes::new()))
            .unwrap()),
        Err(e) => Ok(bad_request(e.to_string())),
    }
}

#[derive(Debug, Deserialize)]
struct SearchRequest {
    sql: String,
}

#[derive(Debug)]
struct SearchSql {
    statements: Vec<String>,
}

#[derive(Debug)]
struct SearchStatementResult {
    statement_index: usize,
    sql: String,
    columns: Vec<String>,
    batches: Vec<RecordBatch>,
}

#[derive(Debug, Serialize, Deserialize)]
struct QueryRequest {
    measurement: String,
    condition: Option<Condition>,
    field: String,
    typ: String,
    start_time: i64,
    end_time: i64,
    ordered: bool,
    ascending: bool,
}

#[derive(Debug, Serialize, Deserialize)]
struct QueryRequestHeader {
    #[serde(deserialize_with = "deserialize_content_type")]
    encoding_format: EncodingFormat,
    chunked: bool,   // chunked indicates responses should be chunked using chunk_size
    chunk_size: i64, // chunk_size is the number of points to be encoded per batch. 0 indicates no chunking.
}

#[derive(Debug, Serialize, Deserialize)]
struct Condition {
    lhs: String,
    rhs: String,
    op: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct QueryRes {
    code: u16,
    message: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct EncodingFormat(i32);

impl EncodingFormat {
    fn content_type(&self) -> &str {
        match self.0 {
            ENCODING_FORMAT_APP_CSV => "application/csv",
            ENCODING_FORMAT_TEXT_CSV => "text/csv",
            ENCODING_FORMAT_MESSAGE_PACK => "x-msgpack",
            _ => "application/json",
        }
    }
}

impl From<i32> for EncodingFormat {
    fn from(value: i32) -> Self {
        Self(value)
    }
}

fn deserialize_content_type<'de, D>(deserializer: D) -> Result<EncodingFormat, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let mime_type = String::deserialize(deserializer)?;
    Ok(encoding_format_from_mime_type(&mime_type))
}

fn encoding_format_from_mime_type(s: &str) -> EncodingFormat {
    match s {
        "application/csv" => EncodingFormat(ENCODING_FORMAT_APP_CSV),
        "text/csv" => EncodingFormat(ENCODING_FORMAT_TEXT_CSV),
        "application/x-msgpack" => EncodingFormat(ENCODING_FORMAT_MESSAGE_PACK),
        _ => EncodingFormat(ENCODING_FORMAT_JSON),
    }
}

async fn handle_query(
    req: Request<hyper::body::Incoming>,
    sh: &Arc<Shard>,
) -> Result<Response<BoxBody<Bytes, hyper::Error>>> {
    let query_parse_start = slow_trace::now();
    let encoding_format = match req.headers().get("encoding_format") {
        Some(format) => encoding_format_from_mime_type(format.to_str().unwrap()),
        None => EncodingFormat(ENCODING_FORMAT_JSON),
    };

    let chunked = match req.headers().get("chunked") {
        Some(format) => match format.to_str() {
            Ok(s) => match s.parse::<bool>() {
                Ok(chunked) => chunked,
                Err(_) => false,
            },
            Err(_) => false,
        },
        None => true,
    };

    let mut chunk_size = match req.headers().get("chunk_size") {
        Some(format) => {
            if let Ok(s) = format.to_str() {
                match s.parse::<i64>() {
                    Ok(chunked) => chunked,
                    Err(_) => DEFAULT_CHUNK_SIZE,
                };
            };
            DEFAULT_CHUNK_SIZE
        }
        None => DEFAULT_CHUNK_SIZE,
    };
    if chunk_size <= 0 {
        chunk_size = DEFAULT_CHUNK_SIZE;
    }

    let query = req.collect().await.context(HyperSnafu)?.to_bytes();

    let mut req: QueryRequest =
        serde_json::from_slice(query.iter().as_slice()).expect("Serde json failed");

    let typ = match req.typ.as_str() {
        "integer" => VarRefDataType::Integer,
        "unsigned" => VarRefDataType::Unsigned,
        "float" => VarRefDataType::Float,
        "bool" => VarRefDataType::Boolean,
        "string" => VarRefDataType::String,
        _ => {
            return Err(Error::StringErr {
                reason: "invalid field type".to_string(),
            });
        }
    };

    let condition: Option<WhereClause> = if let Some(ref cond) = req.condition {
        Some(WhereClause::new(ConditionalExpression::Binary(
            ConditionalBinary {
                lhs: Box::new(ConditionalExpression::Expr(Box::new(Expr::VarRef(
                    VarRef {
                        name: cond.lhs.clone().into(),
                        data_type: Some(VarRefDataType::Tag),
                    },
                )))),
                op: ConditionalOperator::Eq,
                rhs: Box::new(ConditionalExpression::Expr(Box::new(Expr::Literal(
                    Literal::String(cond.rhs.clone()),
                )))),
            },
        )))
    } else {
        None
    };

    let opt = Arc::new(IteratorOptions {
        vlog_enabled: sh.vlog_enabled(),
        expr: None,
        // expr: Some(Expr::VarRef(VarRef {
        //     name: req.field.clone(),
        //     data_type: Some(typ),
        // })),
        aux: vec![VarRef {
            name: req.field.clone().into(),
            data_type: Some(typ),
        }],
        interval: Some(TimeDimension {
            interval: Expr::Literal(Literal::Duration(0.into())),
            offset: None,
        }),
        dimensions: vec![],
        group_by: std::collections::HashSet::new(),
        condition,
        start_time: req.start_time,
        end_time: req.end_time, // include end_time
        ascending: req.ascending,
        // Always request an ordered output for the top level iterators.
        // The emitter will always emit points as ordered.
        ordered: req.ordered,
        interrupt: Some(CancellationToken::new()),
        // limit: 10,
        ..Default::default()
    });

    let measurement = Measurement::new(req.measurement.clone());
    slow_trace::log_query_stage("query_parse", query_parse_start, "component=http");
    let query_total_start = slow_trace::now();
    let iter = match sh.create_iterator(&measurement, opt).context(ShardSnafu)? {
        Some(iter) => iter,
        None => {
            return Ok(Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(empty())
                .unwrap());
        }
    };
    slow_trace::log_query_stage(
        "query_total",
        query_total_start,
        "component=http_create_iterator",
    );
    let mut iter = downcast(iter);

    let content_type = encoding_format.content_type().to_string();

    let stream = QueryIterStream {
        iter,
        req,
        chunked,
        chunk_size,
        encoding_format,
        finished: false,
        first: true,
    };
    let stream_body = StreamBody::new(stream);
    let boxed_body = stream_body.boxed();

    // Send response
    let mut response = Response::builder()
        .status(StatusCode::OK)
        .body(boxed_body)
        .unwrap();
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_str(&content_type).unwrap());

    Ok(response)
}

fn downcast(input: Box<dyn QueryIterator>) -> QueryIter {
    match input.data_type() {
        VarRefDataType::Integer => {
            let iter = input.into_any();

            let iiter: Box<dyn IntegerIterator> = match iter.type_id() {
                id if id == std::any::TypeId::of::<query_iterator::IntegerMergeIter>() => {
                    iter.downcast::<query_iterator::IntegerMergeIter>().unwrap()
                        as Box<dyn IntegerIterator>
                }
                id if id == std::any::TypeId::of::<query_iterator::IntegerInterruptIter>() => {
                    iter.downcast::<query_iterator::IntegerInterruptIter>()
                        .unwrap() as Box<dyn IntegerIterator>
                }
                id if id == std::any::TypeId::of::<query_iterator::IntegerLimitIter>() => {
                    iter.downcast::<query_iterator::IntegerLimitIter>().unwrap()
                        as Box<dyn IntegerIterator>
                }
                id if id == std::any::TypeId::of::<query_iterator::IntegerSortedMergeIter>() => {
                    iter.downcast::<query_iterator::IntegerSortedMergeIter>()
                        .unwrap() as Box<dyn IntegerIterator>
                }
                id if id == std::any::TypeId::of::<iterator::IntegerIter>() => {
                    iter.downcast::<iterator::IntegerIter>().unwrap() as Box<dyn IntegerIterator>
                }
                _ => {
                    panic!("invalid iterator");
                }
            };

            return QueryIter::IntegerQueryIter(iiter);
        }
        VarRefDataType::Unsigned => {
            let iter = input.into_any();
            let iiter = match iter.type_id() {
                id if id == std::any::TypeId::of::<query_iterator::UnsignedMergeIter>() => {
                    iter.downcast::<query_iterator::UnsignedMergeIter>()
                        .unwrap() as Box<dyn UnsignedIterator>
                }
                id if id == std::any::TypeId::of::<query_iterator::UnsignedInterruptIter>() => {
                    iter.downcast::<query_iterator::UnsignedInterruptIter>()
                        .unwrap() as Box<dyn UnsignedIterator>
                }
                id if id == std::any::TypeId::of::<query_iterator::UnsignedLimitIter>() => {
                    iter.downcast::<query_iterator::UnsignedLimitIter>()
                        .unwrap() as Box<dyn UnsignedIterator>
                }
                id if id == std::any::TypeId::of::<query_iterator::UnsignedSortedMergeIter>() => {
                    iter.downcast::<query_iterator::UnsignedSortedMergeIter>()
                        .unwrap() as Box<dyn UnsignedIterator>
                }
                id if id == std::any::TypeId::of::<iterator::UnsignedIter>() => {
                    iter.downcast::<iterator::UnsignedIter>().unwrap() as Box<dyn UnsignedIterator>
                }
                _ => {
                    panic!("invalid iterator");
                }
            };

            return QueryIter::UnsignedQueryIter(iiter);
        }
        VarRefDataType::Float => {
            let iter = input.into_any();
            let iiter = match iter.type_id() {
                id if id == std::any::TypeId::of::<query_iterator::FloatMergeIter>() => {
                    iter.downcast::<query_iterator::FloatMergeIter>().unwrap()
                        as Box<dyn FloatIterator>
                }
                id if id == std::any::TypeId::of::<query_iterator::FloatInterruptIter>() => {
                    iter.downcast::<query_iterator::FloatInterruptIter>()
                        .unwrap() as Box<dyn FloatIterator>
                }
                id if id == std::any::TypeId::of::<query_iterator::FloatLimitIter>() => {
                    iter.downcast::<query_iterator::FloatLimitIter>().unwrap()
                        as Box<dyn FloatIterator>
                }
                id if id == std::any::TypeId::of::<query_iterator::FloatSortedMergeIter>() => {
                    iter.downcast::<query_iterator::FloatSortedMergeIter>()
                        .unwrap() as Box<dyn FloatIterator>
                }
                id if id == std::any::TypeId::of::<iterator::FloatIter>() => {
                    iter.downcast::<iterator::FloatIter>().unwrap() as Box<dyn FloatIterator>
                }
                _ => {
                    panic!("invalid iterator");
                }
            };

            return QueryIter::FloatQueryIter(iiter);
        }
        VarRefDataType::Boolean => {
            let iter = input.into_any();
            let iiter = match iter.type_id() {
                id if id == std::any::TypeId::of::<query_iterator::BoolMergeIter>() => {
                    iter.downcast::<query_iterator::BoolMergeIter>().unwrap()
                        as Box<dyn BoolIterator>
                }
                id if id == std::any::TypeId::of::<query_iterator::BoolInterruptIter>() => {
                    iter.downcast::<query_iterator::BoolInterruptIter>()
                        .unwrap() as Box<dyn BoolIterator>
                }
                id if id == std::any::TypeId::of::<query_iterator::BoolLimitIter>() => {
                    iter.downcast::<query_iterator::BoolLimitIter>().unwrap()
                        as Box<dyn BoolIterator>
                }
                id if id == std::any::TypeId::of::<query_iterator::BoolSortedMergeIter>() => {
                    iter.downcast::<query_iterator::BoolSortedMergeIter>()
                        .unwrap() as Box<dyn BoolIterator>
                }
                id if id == std::any::TypeId::of::<iterator::BoolIter>() => {
                    iter.downcast::<iterator::BoolIter>().unwrap() as Box<dyn BoolIterator>
                }
                _ => {
                    panic!("invalid iterator");
                }
            };

            return QueryIter::BoolQueryIter(iiter);
        }
        VarRefDataType::String => {
            let iter = input.into_any();
            let iiter = match iter.type_id() {
                id if id == std::any::TypeId::of::<query_iterator::StringMergeIter>() => {
                    iter.downcast::<query_iterator::StringMergeIter>().unwrap()
                        as Box<dyn StringIterator>
                }
                id if id == std::any::TypeId::of::<query_iterator::StringInterruptIter>() => {
                    iter.downcast::<query_iterator::StringInterruptIter>()
                        .unwrap() as Box<dyn StringIterator>
                }
                id if id == std::any::TypeId::of::<query_iterator::StringLimitIter>() => {
                    iter.downcast::<query_iterator::StringLimitIter>().unwrap()
                        as Box<dyn StringIterator>
                }
                id if id == std::any::TypeId::of::<query_iterator::StringSortedMergeIter>() => {
                    iter.downcast::<query_iterator::StringSortedMergeIter>()
                        .unwrap() as Box<dyn StringIterator>
                }
                id if id == std::any::TypeId::of::<iterator::StringIter>() => {
                    iter.downcast::<iterator::StringIter>().unwrap() as Box<dyn StringIterator>
                }
                _ => {
                    panic!("invalid iterator");
                }
            };

            return QueryIter::StringQueryIter(iiter);
        }
        _ => panic!("downcast query iterator failed, invalid type"),
    }
}

struct QueryIterStream {
    iter: QueryIter,
    req: QueryRequest,
    chunked: bool,
    chunk_size: i64,
    encoding_format: EncodingFormat,
    finished: bool,
    first: bool,
}

unsafe impl Send for QueryIterStream {}
unsafe impl Sync for QueryIterStream {}

enum QueryIter {
    IntegerQueryIter(Box<dyn IntegerIterator>),
    UnsignedQueryIter(Box<dyn UnsignedIterator>),
    FloatQueryIter(Box<dyn FloatIterator>),
    BoolQueryIter(Box<dyn BoolIterator>),
    StringQueryIter(Box<dyn StringIterator>),
}

impl Stream for QueryIterStream {
    type Item = Result<Frame<Bytes>, hyper::Error>;

    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let mut count = 0;

        let chunked = self.chunked;
        let chunk_size = self.chunk_size;

        let this = self.get_mut();
        let mut wtr = csv::Writer::from_writer(vec![]);
        match &mut this.iter {
            QueryIter::IntegerQueryIter(iter) => {
                if this.finished {
                    return Poll::Ready(None);
                }

                while let Some(p) = iter.next() {
                    wtr.serialize(p).unwrap();
                    count += 1;
                    if chunked && count % chunk_size == 0 {
                        wtr.flush().unwrap();
                        let mut buf = wtr.into_inner().unwrap();
                        if !this.first {
                            if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                                buf.drain(..=pos);
                            }
                            this.first = false;
                        }
                        return Poll::Ready(Some(Ok(Frame::data(Bytes::from(buf)))));
                    }
                }

                this.finished = true;
                wtr.flush().unwrap();
                iter.close();

                if !wtr.get_ref().is_empty() {
                    let mut buf = wtr.into_inner().unwrap();
                    if !this.first {
                        if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                            buf.drain(..=pos);
                        }
                        this.first = false;
                    }
                    return Poll::Ready(Some(Ok(Frame::data(Bytes::from(buf)))));
                }
                Poll::Ready(None)
            }
            QueryIter::UnsignedQueryIter(iter) => {
                if this.finished {
                    return Poll::Ready(None);
                }

                while let Some(p) = iter.next() {
                    wtr.serialize(p).unwrap();
                    count += 1;
                    if chunked && count % chunk_size == 0 {
                        wtr.flush().unwrap();
                        let mut buf = wtr.into_inner().unwrap();
                        if !this.first {
                            if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                                buf.drain(..=pos);
                            }
                            this.first = false;
                        }
                        return Poll::Ready(Some(Ok(Frame::data(Bytes::from(buf)))));
                    }
                }

                this.finished = true;
                wtr.flush().unwrap();
                iter.close();

                if !wtr.get_ref().is_empty() {
                    let mut buf = wtr.into_inner().unwrap();
                    if !this.first {
                        if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                            buf.drain(..=pos);
                        }
                        this.first = false;
                    }
                    return Poll::Ready(Some(Ok(Frame::data(Bytes::from(buf)))));
                }
                Poll::Ready(None)
            }
            QueryIter::FloatQueryIter(iter) => {
                if this.finished {
                    return Poll::Ready(None);
                }

                while let Some(p) = iter.next() {
                    wtr.serialize(p).unwrap();
                    count += 1;
                    if chunked && count % chunk_size == 0 {
                        wtr.flush().unwrap();
                        let mut buf = wtr.into_inner().unwrap();
                        if !this.first {
                            if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                                buf.drain(..=pos);
                            }
                            this.first = false;
                        }
                        return Poll::Ready(Some(Ok(Frame::data(Bytes::from(buf)))));
                    }
                }

                this.finished = true;
                wtr.flush().unwrap();
                iter.close();

                if !wtr.get_ref().is_empty() {
                    let mut buf = wtr.into_inner().unwrap();
                    if !this.first {
                        if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                            buf.drain(..=pos);
                        }
                        this.first = false;
                    }
                    return Poll::Ready(Some(Ok(Frame::data(Bytes::from(buf)))));
                }
                Poll::Ready(None)
            }
            QueryIter::BoolQueryIter(iter) => {
                if this.finished {
                    return Poll::Ready(None);
                }

                while let Some(p) = iter.next() {
                    wtr.serialize(p).unwrap();
                    count += 1;
                    if chunked && count % chunk_size == 0 {
                        wtr.flush().unwrap();
                        let mut buf = wtr.into_inner().unwrap();
                        if !this.first {
                            if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                                buf.drain(..=pos);
                            }
                            this.first = false;
                        }
                        return Poll::Ready(Some(Ok(Frame::data(Bytes::from(buf)))));
                    }
                }

                this.finished = true;
                wtr.flush().unwrap();
                iter.close();

                if !wtr.get_ref().is_empty() {
                    let mut buf = wtr.into_inner().unwrap();
                    if !this.first {
                        if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                            buf.drain(..=pos);
                        }
                        this.first = false;
                    }
                    return Poll::Ready(Some(Ok(Frame::data(Bytes::from(buf)))));
                }
                Poll::Ready(None)
            }
            QueryIter::StringQueryIter(iter) => {
                if this.finished {
                    return Poll::Ready(None);
                }

                while let Some(p) = iter.next() {
                    wtr.serialize(p).unwrap();
                    count += 1;
                    if chunked && count % chunk_size == 0 {
                        wtr.flush().unwrap();
                        let mut buf = wtr.into_inner().unwrap();
                        if !this.first {
                            if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                                buf.drain(..=pos);
                            }
                            this.first = false;
                        }
                        return Poll::Ready(Some(Ok(Frame::data(Bytes::from(buf)))));
                    }
                }

                this.finished = true;
                wtr.flush().unwrap();
                iter.close();

                if !wtr.get_ref().is_empty() {
                    let mut buf = wtr.into_inner().unwrap();
                    if !this.first {
                        if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                            buf.drain(..=pos);
                        }
                        this.first = false;
                    }
                    return Poll::Ready(Some(Ok(Frame::data(Bytes::from(buf)))));
                }
                Poll::Ready(None)
            }
        }
    }
}

// Takes an already-bound `TcpListener` (rather than an address) so tests can
// bind an ephemeral port (`127.0.0.1:0`), read the assigned port, and drive the
// real server end to end. Production binds in `crate::run`.
pub async fn run_http_server(listener: TcpListener, instance: HttpInstance) {
    let server = hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
    let graceful = hyper_util::server::graceful::GracefulShutdown::new();
    let mut ctrl_c = pin!(tokio::signal::ctrl_c());

    loop {
        tokio::select! {
            conn = listener.accept() => {
                let (stream, peer_addr) = match conn {
                    Ok(conn) => conn,
                    Err(e) => {
                        eprintln!("accept error: {}", e);
                        continue;
                    }
                };
                tracing::info!("incomming connection accepted: {}", peer_addr);
                let stream = hyper_util::rt::TokioIo::new(Box::pin(stream));
                let e = instance.clone();
                let conn = server.serve_connection(stream, e);
                let conn = graceful.watch(conn.into_owned());
                spawn_global(async move {
                    if let Err(err) = conn.await {
                        eprintln!("connection error: {}", err);
                    }
                    tracing::info!("connection dropped: {}", peer_addr);
                });
            },

            _ = ctrl_c.as_mut() => {
                drop(listener);
                tracing::info!("Ctrl-C received, starting shutdown");
                break;
            }
        }
    }

    tokio::select! {
        _ = graceful.shutdown() => {
            instance.schema_provider.shard().close().expect("close Shard failed");
        },
        _ = tokio::time::sleep(Duration::from_secs(1)) => {
        }
    }
}
