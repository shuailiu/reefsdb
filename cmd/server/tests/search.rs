// Outside-in integration tests for the `/search` path.
//
// These build the server's `HttpInstance` over a temp shard and drive it two ways:
//   * Level A: in-process — run SQL through the query_executor
//     (`HttpInstance::new` initialises the schema provider and executor once).
//     Validates the schema/executor wiring without HTTP.
//   * Level B: full stack — bind an ephemeral TCP port, run the real server,
//     POST `/search` over HTTP, and parse the CSV response. Exercises routing,
//     JSON parsing, the handler, DataFusion, CSV serialization, and the
//     socket — the whole stack from the outside in.
//
// Run serially (`--test-threads=1`): each test stands up its own runtime, and
// the engine read path fans blocking work onto the shared global runtime.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use common_util::runtime::global::{RuntimeOptions, init_global_runtimes};
use common_util::time;
use datafusion::arrow::array::{Array, Float64Array, RecordBatch, StringArray};
use futures::TryStreamExt;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, StatusCode, header::CONTENT_TYPE};
use hyper_util::rt::TokioIo;
use internal_api::query_executor::QueryExecutor;
use models::{Fields, RawVal, Tags};
use server::http::{HttpInstance, run_http_server};
use tsdb::engine::EngineOptions;
use tsdb::series_file::SeriesFile;
use tsdb::shard::Shard;

struct SearchHttpResponse {
    status: StatusCode,
    content_type: String,
    body: String,
}

fn point(
    name: &str,
    tags: &[(&str, &str)],
    fields: Vec<(&str, RawVal)>,
    ts: i64,
) -> models::points::Point {
    let tag_map: HashMap<Vec<u8>, Vec<u8>> = tags
        .iter()
        .map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec()))
        .collect();
    let field_map: HashMap<String, RawVal> = fields
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect();
    models::points::must_new_point(
        name.to_string(),
        Tags::from(tag_map),
        Fields(field_map),
        time::Time::from_timestamp(ts, 0),
    )
}

/// Opens a fresh shard under `base`. Must run OUTSIDE any tokio context (the
/// engine drives blocking reads via `block_on` on the global runtime).
fn open_shard(base: &Path) -> Arc<Shard> {
    init_global_runtimes(&RuntimeOptions::default());

    let mut sfile = SeriesFile::new(base.join("_series"));
    sfile.open().unwrap();
    let sfile = Arc::new(sfile);

    let mut opt = EngineOptions::default();
    opt.config.wal_dir = base.join("wal").to_str().unwrap().to_string();

    let shard = Arc::new(
        Shard::new(
            1,
            base.join("data/db0/autogen/1"),
            base.join("wal"),
            base.join("vlog"),
            base.join("vlog_index_wal"),
            Arc::clone(&sfile),
            opt,
        )
        .unwrap(),
    );
    shard.open().unwrap();
    shard
}

fn new_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

#[test]
fn level_a_server_ctx_resolves_and_queries() {
    let dir = tempfile::tempdir().unwrap();
    let shard = open_shard(dir.path());
    let mut pts = vec![point(
        "cpu",
        &[("host", "a")],
        vec![("usage", RawVal::F64(1.5))],
        100,
    )];
    shard.write_points(&mut pts).unwrap();

    // HttpInstance::new initialises the ReefsSchemaProvider and QueryExecutorImpl
    // once; the query then runs through the query_executor.
    let service = HttpInstance::new(shard).unwrap();
    let rt = new_runtime();
    let total = rt.block_on(async move {
        let mut stream = service
            .query_executor
            .query_sql("default", "SELECT host, usage FROM cpu", None)
            .await
            .unwrap();
        let mut count = 0usize;
        while let Some(batch) = stream.try_next().await.unwrap() {
            count += batch.num_rows();
        }
        count
    });

    assert_eq!(
        total, 1,
        "the query_executor must resolve cpu and return its row"
    );
}

#[test]
fn level_b_full_http_search_json_body_returns_csv() {
    let (status, body) = run_http_search(
        Some("application/json"),
        r#"{"sql":"SELECT usage_system FROM cpu WHERE hostname = 'host_1'"}"#,
    );

    assert_search_csv(status, &body);
}

#[test]
fn level_b_full_http_search_raw_single_line_sql_returns_csv() {
    let (status, body) = run_http_search(
        Some("text/plain"),
        "SELECT usage_system FROM cpu WHERE hostname = 'host_1'",
    );

    assert_search_csv(status, &body);
}

#[test]
fn level_b_full_http_search_raw_multiline_sql_returns_csv() {
    let (status, body) = run_http_search(
        Some("text/plain"),
        "SELECT usage_system\nFROM cpu\nWHERE hostname = 'host_1'",
    );

    assert_search_csv(status, &body);
}

#[test]
fn level_b_full_http_search_raw_formatted_multiline_sql_returns_csv() {
    let (status, body) = run_http_search(
        Some("text/plain"),
        "SELECT\n  usage_system\nFROM\n  cpu\nWHERE\n  hostname = 'host_1'",
    );

    assert_search_csv(status, &body);
}

#[test]
fn level_b_full_http_search_raw_crlf_sql_returns_csv() {
    let (status, body) = run_http_search(
        Some("text/plain"),
        "SELECT usage_system\r\nFROM cpu\r\nWHERE hostname = 'host_1'",
    );

    assert_search_csv(status, &body);
}

#[test]
fn level_b_full_http_search_raw_single_statement_with_trailing_semicolon_returns_csv() {
    let (status, body) = run_http_search(
        Some("text/plain"),
        "SELECT usage_system FROM cpu WHERE hostname = 'host_1';",
    );

    assert_search_csv(status, &body);
}

#[test]
fn level_b_full_http_search_raw_two_statements_json_returns_results() {
    let resp = run_http_search_with_uri(
        Some("text/plain"),
        "SELECT usage_system,usage_user FROM cpu WHERE hostname = 'host_18';\n\
         SELECT usage_idle,usage_nice FROM cpu WHERE hostname = 'host_19';",
        "/search?encoding_format=application%2Fjson",
    );

    assert_multi_statement_json(&resp);
}

#[test]
fn level_b_full_http_search_json_two_statements_json_returns_results() {
    let resp = run_http_search_with_uri(
        Some("application/json"),
        r#"{"sql":"SELECT usage_system FROM cpu WHERE hostname = 'host_18'; SELECT usage_idle FROM cpu WHERE hostname = 'host_19';"}"#,
        "/search?encoding_format=application%2Fjson",
    );

    assert_eq!(resp.status, StatusCode::OK, "body:\n{}", resp.body);
    assert_eq!(resp.content_type, "application/json");
    let body: serde_json::Value = serde_json::from_str(&resp.body).unwrap();
    let results = body["results"].as_array().unwrap();
    assert_eq!(results.len(), 2, "body:\n{}", resp.body);
    assert_eq!(results[0]["statement_index"], 0);
    assert_eq!(results[1]["statement_index"], 1);
    assert_eq!(results[0]["columns"], serde_json::json!(["usage_system"]));
    assert_eq!(results[1]["columns"], serde_json::json!(["usage_idle"]));
    assert_eq!(results[0]["rows"], serde_json::json!([[18.1]]));
    assert_eq!(results[1]["rows"], serde_json::json!([[19.3]]));
}

#[test]
fn level_b_full_http_search_raw_two_statements_csv_returns_multipart() {
    let resp = run_http_search_with_uri(
        Some("text/plain"),
        "SELECT usage_system,usage_user FROM cpu WHERE hostname = 'host_18';\n\
         SELECT usage_idle,usage_nice FROM cpu WHERE hostname = 'host_19';",
        "/search?chunked=true&chunk_size=50000&encoding_format=application%2Fcsv",
    );

    assert_multi_statement_multipart_csv(&resp);
}

#[test]
fn level_b_full_http_search_semicolon_inside_string_literal_is_one_statement() {
    let (status, body) = run_http_search(
        Some("text/plain"),
        "SELECT usage_system FROM cpu WHERE hostname = 'host;18';",
    );

    assert_eq!(status, StatusCode::OK, "body:\n{body}");
    assert!(
        body.contains("usage_system"),
        "CSV header should include usage_system; got:\n{body}"
    );
    assert!(
        body.contains("77.7"),
        "CSV should include the semicolon-host row; got:\n{body}"
    );
    assert!(
        !body.contains("multipart/mixed"),
        "single statement must not become multipart; got:\n{body}"
    );
}

#[test]
fn level_b_full_http_search_empty_raw_sql_returns_clear_error() {
    let (status, body) = run_http_search(Some("text/plain"), " \n\t ");

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.contains("/search SQL body is empty"),
        "empty SQL error should be clear; got:\n{body}"
    );
}

#[test]
fn level_b_full_http_search_invalid_json_returns_clear_error() {
    let (status, body) = run_http_search(Some("application/json"), "SELECT * FROM cpu");

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body.contains("/search JSON parse error"),
        "JSON parse error should be clear; got:\n{body}"
    );
}

fn run_http_search(content_type: Option<&str>, request_body: &str) -> (StatusCode, String) {
    let resp = run_http_search_with_uri(
        content_type,
        request_body,
        "/search?chunked=true&chunk_size=50000&encoding_format=application%2Fcsv",
    );
    (resp.status, resp.body)
}

fn run_http_search_with_uri(
    content_type: Option<&str>,
    request_body: &str,
    uri: &str,
) -> SearchHttpResponse {
    let dir = tempfile::tempdir().unwrap();
    let shard = open_shard(dir.path());
    let mut pts = vec![
        point(
            "cpu",
            &[("hostname", "host_1")],
            vec![("usage_system", RawVal::F64(42.5))],
            100,
        ),
        point(
            "cpu",
            &[("hostname", "host_18")],
            vec![
                ("usage_system", RawVal::F64(18.1)),
                ("usage_user", RawVal::F64(18.2)),
            ],
            100,
        ),
        point(
            "cpu",
            &[("hostname", "host_19")],
            vec![
                ("usage_idle", RawVal::F64(19.3)),
                ("usage_nice", RawVal::F64(19.4)),
            ],
            100,
        ),
        point(
            "cpu",
            &[("hostname", "host;18")],
            vec![("usage_system", RawVal::F64(77.7))],
            100,
        ),
    ];
    shard.write_points(&mut pts).unwrap();
    let service = HttpInstance::new(shard).unwrap();

    let rt = new_runtime();
    rt.block_on(async move {
        // Bind an ephemeral port, then run the real server on it.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(run_http_server(listener, service));

        // Minimal HTTP/1 client over a TcpStream (existing hyper deps, no reqwest).
        let stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        let io = TokioIo::new(stream);
        let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await.unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });

        let mut builder = Request::builder().method(Method::POST).uri(uri);
        if let Some(content_type) = content_type {
            builder = builder.header("content-type", content_type);
        }
        let req = builder
            .body(Full::new(Bytes::from(request_body.to_string())))
            .unwrap();
        let resp = sender.send_request(req).await.unwrap();
        let status = resp.status();
        let content_type = resp
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .to_string();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        SearchHttpResponse {
            status,
            content_type,
            body: String::from_utf8(bytes.to_vec()).unwrap(),
        }
    })
}

fn assert_search_csv(status: StatusCode, body: &str) {
    assert_eq!(status, 200, "search must return 200; body:\n{body}");
    // CSV: header columns + the one data row (tag value + field value).
    assert!(
        body.contains("usage_system"),
        "CSV header should include usage_system; got:\n{body}"
    );
    assert!(
        body.contains("42.5"),
        "CSV should include the field value; got:\n{body}"
    );
}

fn assert_multi_statement_json(resp: &SearchHttpResponse) {
    assert_eq!(resp.status, StatusCode::OK, "body:\n{}", resp.body);
    assert_eq!(resp.content_type, "application/json");
    let body: serde_json::Value = serde_json::from_str(&resp.body).unwrap();
    let results = body["results"].as_array().unwrap();
    assert_eq!(results.len(), 2, "body:\n{}", resp.body);
    assert_eq!(results[0]["statement_index"], 0);
    assert_eq!(results[1]["statement_index"], 1);
    assert_eq!(
        results[0]["columns"],
        serde_json::json!(["usage_system", "usage_user"])
    );
    assert_eq!(
        results[1]["columns"],
        serde_json::json!(["usage_idle", "usage_nice"])
    );
    assert_eq!(results[0]["rows"], serde_json::json!([[18.1, 18.2]]));
    assert_eq!(results[1]["rows"], serde_json::json!([[19.3, 19.4]]));
}

fn assert_multi_statement_multipart_csv(resp: &SearchHttpResponse) {
    assert_eq!(resp.status, StatusCode::OK, "body:\n{}", resp.body);
    assert!(
        resp.content_type
            .starts_with("multipart/mixed; boundary=reefsdb-search-boundary"),
        "unexpected content type: {}",
        resp.content_type
    );
    assert_eq!(
        resp.body.matches("Content-Type: application/csv").count(),
        2,
        "multipart body should contain one CSV part per statement:\n{}",
        resp.body
    );
    assert!(resp.body.contains("X-ReefsDB-Statement-Index: 0"));
    assert!(resp.body.contains("X-ReefsDB-Statement-Index: 1"));
    assert!(resp.body.contains("usage_system,usage_user"));
    assert!(resp.body.contains("18.1,18.2"));
    assert!(resp.body.contains("usage_idle,usage_nice"));
    assert!(resp.body.contains("19.3,19.4"));
    assert!(resp.body.contains("--reefsdb-search-boundary--"));
#[test]
fn level_c_full_http_search_streams_large_result() {
    let dir = tempfile::tempdir().unwrap();
    let shard = open_shard(dir.path());

    // More rows than the default row bound (batch_size = 8192) in one series, so
    // the scan emits several batches and the CSV is assembled from multiple
    // streamed chunks. This pins down the streaming `/search` contract: the
    // response is chunked (no up-front Content-Length), the CSV header appears
    // exactly ONCE across all chunks, and every row survives.
    const N: i64 = 9000;
    let mut pts = Vec::with_capacity(N as usize);
    for t in 0..N {
        pts.push(point(
            "cpu",
            &[("host", "a")],
            vec![("usage", RawVal::F64(t as f64))],
            t,
        ));
    }
    shard.write_points(&mut pts).unwrap();
    let service = HttpInstance::new(shard).unwrap();

    let rt = new_runtime();
    let (status, has_content_length, body) = rt.block_on(async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(run_http_server(listener, service));

        let stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        let io = TokioIo::new(stream);
        let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await.unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });

        let req = Request::builder()
            .method(Method::POST)
            .uri("/search")
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(r#"{"sql":"SELECT * FROM cpu"}"#)))
            .unwrap();
        let resp = sender.send_request(req).await.unwrap();
        let status = resp.status();
        // A streamed (chunked) body carries no up-front Content-Length; the old
        // buffer-everything path returned a single `full()` body that did.
        let has_content_length = resp.headers().contains_key("content-length");
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        (
            status,
            has_content_length,
            String::from_utf8(bytes.to_vec()).unwrap(),
        )
    });

    assert_eq!(status, 200, "search must return 200");
    assert!(
        !has_content_length,
        "a streamed /search response must use chunked transfer (no Content-Length)"
    );
    let lines: Vec<&str> = body.lines().filter(|l| !l.trim().is_empty()).collect();
    // The schema is `time | tags | fields`, so the CSV header starts with "time,".
    // Data rows start with a formatted timestamp, never "time,".
    let header_lines = lines.iter().filter(|l| l.starts_with("time,")).count();
    let data_lines = lines.len() - header_lines;
    assert_eq!(
        header_lines, 1,
        "the CSV header must appear exactly once across the streamed chunks; got {header_lines}"
    );
    assert_eq!(
        data_lines,
        N as usize,
        "every row must survive the streamed CSV; got {data_lines}"
    );
}

// ── /update and /delete (outside-in over the real HTTP stack) ────────────────

/// Sends one `POST` over a fresh HTTP/1 connection and returns (status, body).
async fn http_post(port: u16, path: &str, content_type: &str, body: &str) -> (hyper::StatusCode, String) {
    let stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await.unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let req = Request::builder()
        .method(Method::POST)
        .uri(path)
        .header("content-type", content_type)
        .body(Full::new(Bytes::copy_from_slice(body.as_bytes())))
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

/// Non-null `f64` values of `name` across all batches, in row order.
fn f64_col(batches: &[RecordBatch], name: &str) -> Vec<f64> {
    let mut out = Vec::new();
    for b in batches {
        let idx = b.schema().index_of(name).unwrap();
        let col = b
            .column(idx)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        for i in 0..col.len() {
            if col.is_valid(i) {
                out.push(col.value(i));
            }
        }
    }
    out
}

/// Non-null string values of `name` across all batches, in row order.
fn str_col(batches: &[RecordBatch], name: &str) -> Vec<String> {
    let mut out = Vec::new();
    for b in batches {
        let idx = b.schema().index_of(name).unwrap();
        let col = b.column(idx).as_any().downcast_ref::<StringArray>().unwrap();
        for i in 0..col.len() {
            if col.is_valid(i) {
                out.push(col.value(i).to_string());
            }
        }
    }
    out
}

#[test]
fn update_overwrites_existing_point_via_http() {
    let dir = tempfile::tempdir().unwrap();
    let shard = open_shard(dir.path());
    let service = HttpInstance::new(shard).unwrap();
    // Keep a handle to the executor to read the shard back after the server
    // (which consumes `service`) has been spawned.
    let qe = Arc::clone(&service.query_executor);

    let rt = new_runtime();
    let (usages, up_status, up_body) = rt.block_on(async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(run_http_server(listener, service));

        // Insert, then update the SAME (series, timestamp) with a new value.
        let (ws, _) = http_post(port, "/write", "text/plain", "cpu,host=a usage=1.0 100").await;
        assert_eq!(ws, 204, "initial write must return 204");
        let (us, ub) = http_post(port, "/update", "text/plain", "cpu,host=a usage=9.0 100").await;

        let mut stream = qe
            .query_sql("datafusion", "SELECT usage FROM cpu", None)
            .await
            .unwrap();
        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        (f64_col(&batches, "usage"), us, ub)
    });

    assert_eq!(up_status, 200, "update must return 200; body: {up_body}");
    assert!(
        up_body.contains("upserted"),
        "update body should report the upsert; got: {up_body}"
    );
    assert_eq!(
        usages,
        vec![9.0],
        "update must overwrite the point at the same (series, timestamp)"
    );
}

#[test]
fn delete_removes_points_in_time_range_via_http() {
    let dir = tempfile::tempdir().unwrap();
    let shard = open_shard(dir.path());
    let service = HttpInstance::new(shard).unwrap();
    let qe = Arc::clone(&service.query_executor);

    let rt = new_runtime();
    let (usages, del_status) = rt.block_on(async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(run_http_server(listener, service));

        let (ws, _) = http_post(
            port,
            "/write",
            "text/plain",
            "cpu,host=a usage=1.0 100\ncpu,host=a usage=2.0 200\ncpu,host=a usage=3.0 300",
        )
        .await;
        assert_eq!(ws, 204);

        // Delete the inclusive range [100, 200]; the point at 300 must survive.
        let (ds, _) = http_post(
            port,
            "/delete",
            "application/json",
            r#"{"measurement":"cpu","start_time":100,"end_time":200}"#,
        )
        .await;

        let mut stream = qe
            .query_sql("datafusion", "SELECT usage FROM cpu", None)
            .await
            .unwrap();
        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        let mut usages = f64_col(&batches, "usage");
        usages.sort_by(|a, b| a.partial_cmp(b).unwrap());
        (usages, ds)
    });

    assert_eq!(del_status, 204, "delete must return 204");
    assert_eq!(
        usages,
        vec![3.0],
        "only the point outside the deleted range must remain"
    );
}

#[test]
fn delete_with_condition_scopes_to_one_series_via_http() {
    let dir = tempfile::tempdir().unwrap();
    let shard = open_shard(dir.path());
    let service = HttpInstance::new(shard).unwrap();
    let qe = Arc::clone(&service.query_executor);

    let rt = new_runtime();
    let (hosts, usages, del_status) = rt.block_on(async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(run_http_server(listener, service));

        let (ws, _) = http_post(
            port,
            "/write",
            "text/plain",
            "cpu,host=a usage=1.0 100\ncpu,host=b usage=2.0 100",
        )
        .await;
        assert_eq!(ws, 204);

        // Delete only the host=a series over a range covering its point.
        let (ds, _) = http_post(
            port,
            "/delete",
            "application/json",
            r#"{"measurement":"cpu","condition":{"lhs":"host","rhs":"a","op":"="},"start_time":0,"end_time":1000}"#,
        )
        .await;

        let mut stream = qe
            .query_sql("datafusion", "SELECT host, usage FROM cpu", None)
            .await
            .unwrap();
        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        (str_col(&batches, "host"), f64_col(&batches, "usage"), ds)
    });

    assert_eq!(del_status, 204, "delete must return 204");
    assert_eq!(
        hosts,
        vec!["b".to_string()],
        "only the untargeted series (host=b) must survive"
    );
    assert_eq!(usages, vec![2.0], "host=b's value must be intact");
}
