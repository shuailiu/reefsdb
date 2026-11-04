// Regression tests for the query_df read path (design test #1 + review follow-ups).
//
// Bug 1 (the original): the old `ShardTableProvider` keyed rows by timestamp
// alone, so two distinct series (different tags) sharing a timestamp collided
// and one row was silently dropped, and tags never became columns. query_df
// keys rows by (tag-set identity, time) and emits tag columns.
//
// Bug 2 (sparse tags, found in review): grouping the engine merge by the UNION
// of a measurement's tag keys made `Tags::subset().unwrap()` panic for any
// series missing a union-only key. `Tags::subset` now skips absent keys.
//
// NOTE on runtimes: the engine's write/read paths call tokio `block_on` on the
// global runtime internally, which PANICS if invoked from a tokio async context.
// So these are plain `#[test]`s: blocking engine ops (write, register) run on
// the plain test thread, and only the async DataFusion query is driven via an
// explicit runtime. (The provider offloads its engine read onto a std::thread
// for the same reason — see table_provider.rs.)
//
// COVERAGE GAP (documented): every test here reads CACHE-ONLY data (no flush
// between write and query). With a single cache cursor `Iterators::merge`
// short-circuits at len()==1 (query_iterator.rs:169/429), so the multi-cursor
// (cache + TSM) sorted-merge heap — and the `window()`/`interval` path the
// `interval: None` fix guards against a t%0 divide-by-zero — is NEVER entered.
// The on-disk TSM mmap read path and vlog are likewise untouched.
//
// This IS reachable: `Shard::create_snapshot(skip_cache_ok)` (shard.rs:1869)
// forces cache->TSM. A multi-cursor test (write, create_snapshot, write more,
// query) is the highest-value follow-up — it would cover the exact path that
// once panicked.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use common_util::runtime::global::{RuntimeOptions, init_global_runtimes};
use common_util::time;
use datafusion::arrow::array::{
    Array, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray, UInt64Array,
};
use datafusion::logical_expr::{Expr, col, lit};
use datafusion::physical_plan::{collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::scalar::ScalarValue;
use models::{Fields, RawVal, Tags};
use query_df::config::ReefsExecConfig;
use tsdb::engine::EngineOptions;
use tsdb::series_file::SeriesFile;
use tsdb::shard::Shard;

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

fn open_shard(base: &Path) -> Arc<Shard> {
    // The shard read path fans out many blocking tasks on the global runtime,
    // so it must be live and adequately provisioned (Default = 512 blocking).
    // Safe to call repeatedly: init_global_runtimes is guarded by a Once.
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

/// Runs an arbitrary SQL statement through query_df and returns the batches.
/// Blocking engine setup must already be done on the plain test thread; only
/// the async DataFusion query is driven here.
fn query_sql(shard: &Arc<Shard>, sql: &str) -> Vec<RecordBatch> {
    query_sql_shards(std::slice::from_ref(shard), sql)
}

/// Like `query_sql` but registers several shards (one DataFusion partition each).
fn query_sql_shards(shards: &[Arc<Shard>], sql: &str) -> Vec<RecordBatch> {
    let ctx = SessionContext::new();
    query_df::install_schema(&ctx, shards.to_vec()).unwrap();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let sql = sql.to_string();
    rt.block_on(async move {
        let df = ctx.sql(&sql).await.unwrap();
        df.collect().await.unwrap()
    })
}

/// Runs `SELECT * FROM <measurement>` through query_df and returns the batches.
fn query_all(shard: &Arc<Shard>, measurement: &str) -> Vec<RecordBatch> {
    query_sql(shard, &format!("SELECT * FROM {measurement}"))
}

/// Runs `SELECT * FROM <measurement> WHERE <predicate>` through query_df and
/// returns both the result batches and the rendered physical plan. The plan
/// string lets a test assert *where* a predicate is applied (scan vs FilterExec).
fn query_with_filter(
    shard: &Arc<Shard>,
    measurement: &str,
    predicate: Expr,
) -> (Vec<RecordBatch>, String) {
    let ctx = SessionContext::new();
    query_df::install_schema(&ctx, vec![Arc::clone(shard)]).unwrap();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let measurement = measurement.to_string();
    rt.block_on(async move {
        let df = ctx
            .table(&measurement)
            .await
            .unwrap()
            .filter(predicate)
            .unwrap();
        // Plan once; render it, then execute that same plan.
        let plan = df.create_physical_plan().await.unwrap();
        let plan_str = displayable(plan.as_ref()).indent(true).to_string();
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        (batches, plan_str)
    })
}

fn f64_column(batches: &[RecordBatch], name: &str) -> Vec<f64> {
    let mut out = Vec::new();
    for b in batches {
        let idx = b
            .schema()
            .index_of(name)
            .unwrap_or_else(|_| panic!("column `{name}` must exist; schema = {:?}", b.schema()));
        let col = b
            .column(idx)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap_or_else(|| panic!("column `{name}` must be Float64"));
        for i in 0..col.len() {
            if col.is_valid(i) {
                out.push(col.value(i));
            }
        }
    }
    out
}

fn i64_column(batches: &[RecordBatch], name: &str) -> Vec<i64> {
    let mut out = Vec::new();
    for b in batches {
        let idx = b.schema().index_of(name).unwrap();
        let col = b
            .column(idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap_or_else(|| panic!("column `{name}` must be Int64"));
        for i in 0..col.len() {
            if col.is_valid(i) {
                out.push(col.value(i));
            }
        }
    }
    out
}

fn u64_column(batches: &[RecordBatch], name: &str) -> Vec<u64> {
    let mut out = Vec::new();
    for b in batches {
        let idx = b.schema().index_of(name).unwrap();
        let col = b
            .column(idx)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap_or_else(|| panic!("column `{name}` must be UInt64"));
        for i in 0..col.len() {
            if col.is_valid(i) {
                out.push(col.value(i));
            }
        }
    }
    out
}

fn bool_column(batches: &[RecordBatch], name: &str) -> Vec<bool> {
    let mut out = Vec::new();
    for b in batches {
        let idx = b.schema().index_of(name).unwrap();
        let col = b
            .column(idx)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap_or_else(|| panic!("column `{name}` must be Boolean"));
        for i in 0..col.len() {
            if col.is_valid(i) {
                out.push(col.value(i));
            }
        }
    }
    out
}

fn string_column(batches: &[RecordBatch], name: &str) -> Vec<Option<String>> {
    let mut out = Vec::new();
    for b in batches {
        let idx = b
            .schema()
            .index_of(name)
            .unwrap_or_else(|_| panic!("column `{name}` must exist; schema = {:?}", b.schema()));
        let col = b
            .column(idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap_or_else(|| panic!("column `{name}` must be Utf8"));
        for i in 0..col.len() {
            out.push(if col.is_valid(i) {
                Some(col.value(i).to_string())
            } else {
                None
            });
        }
    }
    out
}

#[test]
fn distinct_series_sharing_a_timestamp_do_not_collide() {
    let dir = tempfile::tempdir().unwrap();
    let shard = open_shard(dir.path());

    // cpu, tag `host`:
    //   host=a usage=1.0 @100 ; host=b usage=2.0 @100 (SAME ts) ; host=a usage=1.5 @200
    let mut pts = vec![
        point(
            "cpu",
            &[("host", "a")],
            vec![("usage", RawVal::F64(1.0))],
            100,
        ),
        point(
            "cpu",
            &[("host", "b")],
            vec![("usage", RawVal::F64(2.0))],
            100,
        ),
        point(
            "cpu",
            &[("host", "a")],
            vec![("usage", RawVal::F64(1.5))],
            200,
        ),
    ];
    shard.write_points(&mut pts).unwrap();

    let batches = query_all(&shard, "cpu");

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        total_rows, 3,
        "expected 3 rows (2 series, one shared timestamp); {} means series collided",
        total_rows
    );

    let mut hosts: Vec<String> = string_column(&batches, "host")
        .into_iter()
        .flatten()
        .collect();
    hosts.sort();
    assert_eq!(
        hosts,
        vec!["a".to_string(), "a".to_string(), "b".to_string()],
        "host column should hold both series (a twice, b once)"
    );
}

#[test]
fn sparse_tag_series_do_not_panic_and_keep_all_rows() {
    let dir = tempfile::tempdir().unwrap();
    let shard = open_shard(dir.path());

    // Heterogeneous tag sets within one measurement: host=a has only `host`,
    // host=b also has `region`. Grouping by the union {host,region} previously
    // panicked in Tags::subset for the host=a series (missing `region`).
    let mut pts = vec![
        point(
            "cpu",
            &[("host", "a")],
            vec![("usage", RawVal::F64(1.0))],
            100,
        ),
        point(
            "cpu",
            &[("host", "b"), ("region", "west")],
            vec![("usage", RawVal::F64(2.0))],
            200,
        ),
    ];
    shard.write_points(&mut pts).unwrap();

    let batches = query_all(&shard, "cpu");

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        total_rows, 2,
        "both sparse-tag series must survive (no panic, no collapse); got {}",
        total_rows
    );

    let mut hosts: Vec<String> = string_column(&batches, "host")
        .into_iter()
        .flatten()
        .collect();
    hosts.sort();
    assert_eq!(hosts, vec!["a".to_string(), "b".to_string()]);

    // `region` is a real column: present (west) for the series that has it,
    // null for the series that does not.
    let regions = string_column(&batches, "region");
    assert_eq!(regions.len(), 2, "region column must have one cell per row");
    assert!(
        regions.contains(&Some("west".to_string())),
        "region must be `west` for the series that has it; got {regions:?}"
    );
    assert!(
        regions.contains(&None),
        "region must be null for the series missing it; got {regions:?}"
    );
}

#[test]
fn time_predicate_is_pushed_into_the_scan_and_narrows_rows() {
    let dir = tempfile::tempdir().unwrap();
    let shard = open_shard(dir.path());

    // One series, three points one second apart. The query keeps only ts >= 200s.
    let mut pts = vec![
        point(
            "cpu",
            &[("host", "a")],
            vec![("usage", RawVal::F64(1.0))],
            100,
        ),
        point(
            "cpu",
            &[("host", "a")],
            vec![("usage", RawVal::F64(2.0))],
            200,
        ),
        point(
            "cpu",
            &[("host", "a")],
            vec![("usage", RawVal::F64(3.0))],
            300,
        ),
    ];
    shard.write_points(&mut pts).unwrap();

    // The `time` column is Timestamp(ns); points were written in whole seconds,
    // so 200s == 200 * 1e9 ns. Same type as the column => no cast wrapper, so the
    // predicate translator sees a plain `Column >= TimestampNanosecond`.
    const NS_PER_S: i64 = 1_000_000_000;
    let predicate = col("time").gt_eq(lit(ScalarValue::TimestampNanosecond(
        Some(200 * NS_PER_S),
        None,
    )));
    let (batches, plan) = query_with_filter(&shard, "cpu", predicate);

    // The provider reports `Exact` for time comparisons, so DataFusion drops the
    // FilterExec entirely. With NO residual filter in the plan, a correct 2-row
    // result can only come from the scan honoring [start, end] — this is what
    // proves the push-down actually engaged, not merely that some filter ran.
    assert!(
        !plan.contains("FilterExec"),
        "time predicate must be pushed into the scan (Exact, no FilterExec); plan:\n{plan}"
    );

    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        total, 2,
        "time>=200s must drop the @100s row (scan honored start_time); got {total}\n{plan}"
    );

    // The survivors are exactly the @200s and @300s rows.
    let mut usage = f64_column(&batches, "usage");
    usage.sort_by(|a, b| a.partial_cmp(b).unwrap());
    assert_eq!(usage, vec![2.0, 3.0], "wrong rows survived the push-down");
}

#[test]
fn tag_equality_is_pushed_to_the_index_and_filters_rows() {
    let dir = tempfile::tempdir().unwrap();
    let shard = open_shard(dir.path());

    // Two series; query keeps only host=a.
    let mut pts = vec![
        point(
            "cpu",
            &[("host", "a")],
            vec![("usage", RawVal::F64(1.0))],
            100,
        ),
        point(
            "cpu",
            &[("host", "b")],
            vec![("usage", RawVal::F64(2.0))],
            200,
        ),
    ];
    shard.write_points(&mut pts).unwrap();

    // host is a Utf8 tag column; `host = 'a'` translates to a tag-equality prune.
    let predicate = col("host").eq(lit("a"));
    let (batches, plan) = query_with_filter(&shard, "cpu", predicate);

    // The prune reached the scan (Inexact): SeriesScanExec shows the pushed tag,
    // and a FilterExec remains (Inexact => DataFusion re-applies for exact rows).
    assert!(
        plan.contains("tags=[host=a]"),
        "tag predicate must be pushed to the scan; plan:\n{plan}"
    );
    assert!(
        plan.contains("FilterExec"),
        "tag push-down is Inexact, so the FilterExec must remain; plan:\n{plan}"
    );

    // Exactly the host=a row survives (and only it).
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        total, 1,
        "host='a' must keep exactly the one host=a row; got {total}\n{plan}"
    );
    let hosts: Vec<Option<String>> = string_column(&batches, "host");
    assert_eq!(hosts, vec![Some("a".to_string())]);
    let usage = f64_column(&batches, "usage");
    assert_eq!(usage, vec![1.0], "wrong row survived the tag prune");
}

#[test]
fn multiple_shards_are_scanned_as_partitions_and_unioned() {
    // Two independent shards, each holding a different series of the same
    // measurement. The backend exposes one DataFusion partition per shard and
    // DataFusion unions them, so the query must see rows from BOTH shards.
    let dir1 = tempfile::tempdir().unwrap();
    let dir2 = tempfile::tempdir().unwrap();
    let shard1 = open_shard(dir1.path());
    let shard2 = open_shard(dir2.path());

    let mut p1 = vec![point(
        "cpu",
        &[("host", "a")],
        vec![("usage", RawVal::F64(1.0))],
        100,
    )];
    let mut p2 = vec![point(
        "cpu",
        &[("host", "b")],
        vec![("usage", RawVal::F64(2.0))],
        200,
    )];
    shard1.write_points(&mut p1).unwrap();
    shard2.write_points(&mut p2).unwrap();

    let batches = query_sql_shards(&[shard1, shard2], "SELECT * FROM cpu");

    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        total, 2,
        "both shards' rows must survive the union; got {total}"
    );

    let mut hosts: Vec<String> = string_column(&batches, "host")
        .into_iter()
        .flatten()
        .collect();
    hosts.sort();
    assert_eq!(hosts, vec!["a".to_string(), "b".to_string()]);

    let mut usage = f64_column(&batches, "usage");
    usage.sort_by(|x, y| x.partial_cmp(y).unwrap());
    assert_eq!(usage, vec![1.0, 2.0]);
}

#[test]
fn schema_resolves_distinct_measurements_lazily() {
    // Two different measurements in one shard. The lazy SchemaProvider must
    // resolve each one independently and on demand (query_sql goes through
    // install_schema), each with its own field columns.
    let dir = tempfile::tempdir().unwrap();
    let shard = open_shard(dir.path());

    let mut pts = vec![
        point(
            "cpu",
            &[("host", "a")],
            vec![("usage", RawVal::F64(1.0))],
            100,
        ),
        point(
            "mem",
            &[("host", "a")],
            vec![("used", RawVal::F64(9.0))],
            100,
        ),
    ];
    shard.write_points(&mut pts).unwrap();

    let cpu = query_sql(&shard, "SELECT * FROM cpu");
    assert_eq!(cpu.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    assert_eq!(f64_column(&cpu, "usage"), vec![1.0]);

    let mem = query_sql(&shard, "SELECT * FROM mem");
    assert_eq!(mem.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    assert_eq!(f64_column(&mem, "used"), vec![9.0]);
}

#[test]
fn multi_field_row_pivots_all_field_types() {
    // One point with five fields of five different types exercises the
    // multi-field pivot (all values land in ONE row) AND every typed column
    // builder (Float64 / Int64 / UInt64 / Boolean / Utf8).
    let dir = tempfile::tempdir().unwrap();
    let shard = open_shard(dir.path());

    let mut pts = vec![point(
        "cpu",
        &[("host", "a")],
        vec![
            ("usage", RawVal::F64(1.5)),
            ("count", RawVal::I64(7)),
            ("amount", RawVal::U64(9)),
            ("flag", RawVal::Bool(true)),
            ("label", RawVal::String("x".to_string())),
        ],
        100,
    )];
    shard.write_points(&mut pts).unwrap();

    let batches = query_all(&shard, "cpu");
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);

    // Each typed reader downcasts, so a wrong column type fails here.
    assert_eq!(f64_column(&batches, "usage"), vec![1.5]);
    assert_eq!(i64_column(&batches, "count"), vec![7]);
    assert_eq!(u64_column(&batches, "amount"), vec![9]);
    assert_eq!(bool_column(&batches, "flag"), vec![true]);
    assert_eq!(
        string_column(&batches, "label"),
        vec![Some("x".to_string())]
    );
}

#[test]
fn projection_returns_only_requested_columns() {
    let dir = tempfile::tempdir().unwrap();
    let shard = open_shard(dir.path());

    let mut pts = vec![point(
        "cpu",
        &[("host", "a")],
        vec![("usage", RawVal::F64(1.0)), ("count", RawVal::I64(7))],
        100,
    )];
    shard.write_points(&mut pts).unwrap();

    let batches = query_sql(&shard, "SELECT host, usage FROM cpu");
    assert!(!batches.is_empty());
    let names: Vec<String> = batches[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(names, vec!["host".to_string(), "usage".to_string()]);
    assert_eq!(f64_column(&batches, "usage"), vec![1.0]);
    // The unprojected `time` and `count` columns are gone.
    assert!(batches[0].schema().index_of("time").is_err());
    assert!(batches[0].schema().index_of("count").is_err());
}

#[test]
fn group_by_aggregation_runs_on_top_of_the_scan() {
    // DataFusion's AggregateExec/SortExec run on top of our scan — proves the
    // "full SQL via DataFusion" breadth actually works end to end on our data.
    let dir = tempfile::tempdir().unwrap();
    let shard = open_shard(dir.path());

    let mut pts = vec![
        point(
            "cpu",
            &[("host", "a")],
            vec![("usage", RawVal::F64(1.0))],
            100,
        ),
        point(
            "cpu",
            &[("host", "a")],
            vec![("usage", RawVal::F64(3.0))],
            200,
        ),
        point(
            "cpu",
            &[("host", "b")],
            vec![("usage", RawVal::F64(10.0))],
            100,
        ),
    ];
    shard.write_points(&mut pts).unwrap();

    let batches = query_sql(
        &shard,
        "SELECT host, COUNT(*) AS c, SUM(usage) AS s FROM cpu GROUP BY host ORDER BY host",
    );

    let hosts: Vec<String> = string_column(&batches, "host")
        .into_iter()
        .flatten()
        .collect();
    assert_eq!(hosts, vec!["a".to_string(), "b".to_string()]);
    assert_eq!(i64_column(&batches, "c"), vec![2, 1]);
    assert_eq!(f64_column(&batches, "s"), vec![4.0, 10.0]);
}

#[test]
fn limit_is_honored_through_the_streaming_exec() {
    let dir = tempfile::tempdir().unwrap();
    let shard = open_shard(dir.path());

    let mut pts = vec![
        point(
            "cpu",
            &[("host", "a")],
            vec![("usage", RawVal::F64(1.0))],
            100,
        ),
        point(
            "cpu",
            &[("host", "a")],
            vec![("usage", RawVal::F64(2.0))],
            200,
        ),
        point(
            "cpu",
            &[("host", "a")],
            vec![("usage", RawVal::F64(3.0))],
            300,
        ),
    ];
    shard.write_points(&mut pts).unwrap();

    // LIMIT flows TableProvider::scan(limit) -> SeriesScanExec.fetch -> run_scan
    // truncation (DataFusion also caps with GlobalLimitExec; double-limit is
    // idempotent). Either way the row count must be capped.
    let batches = query_sql(&shard, "SELECT * FROM cpu LIMIT 2");
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 2, "LIMIT 2 must cap the result; got {total}");
}

#[test]
fn large_result_streams_in_multiple_bounded_batches() {
    let dir = tempfile::tempdir().unwrap();
    let shard = open_shard(dir.path());

    // More rows than the default row bound (`datafusion.execution.batch_size` =
    // 8192) in one series, so the scan must emit more than one bounded chunk —
    // exercising the streaming transport, not just a single MemoryExec-style
    // batch. (These rows are narrow, ~17 bytes each, so the row bound flushes
    // first, not the 1 MiB `reefs.max_batch_bytes` byte bound.)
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

    let batches = query_all(&shard, "cpu");
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        total, N as usize,
        "all rows must survive across chunks; got {total}"
    );
    assert!(
        batches.len() >= 2,
        "a > BATCH_ROWS result should stream in multiple bounded batches; got {} batch(es)",
        batches.len()
    );
}

/// Executes the `SeriesScanExec` LEAF directly and returns its raw batches.
/// `df.collect()` would insert a `CoalesceBatchesExec` that re-batches to
/// `batch_size` and hide the byte-bound flushing, so we resolve the table
/// provider and run *only* the scan (`collect` concatenates the plan's own
/// partition streams without coalescing). The `SessionConfig` carries the batch
/// knobs the scan reads — exactly the production path (`SeriesScanExec::execute`
/// reads `batch_size` + `reefs.max_batch_bytes` off the `TaskContext`).
fn scan_leaf_batches(
    shard: &Arc<Shard>,
    measurement: &str,
    config: SessionConfig,
) -> Vec<RecordBatch> {
    let ctx = SessionContext::new_with_config(config);
    query_df::install_schema(&ctx, vec![Arc::clone(shard)]).unwrap();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let measurement = measurement.to_string();
    rt.block_on(async move {
        let catalog = ctx.catalog("datafusion").unwrap();
        let schema = catalog.schema("public").unwrap();
        let provider = schema.table(&measurement).await.unwrap().unwrap();
        let state = ctx.state();
        let plan = provider.scan(&state, None, &[], None).await.unwrap();
        collect(plan, ctx.task_ctx()).await.unwrap()
    })
}

#[test]
fn byte_budget_flushes_one_row_per_batch() {
    let dir = tempfile::tempdir().unwrap();
    let shard = open_shard(dir.path());
    const N: usize = 5;
    let mut pts = Vec::with_capacity(N);
    for t in 0..N as i64 {
        pts.push(point(
            "cpu",
            &[("host", "a")],
            vec![("usage", RawVal::F64(t as f64))],
            t,
        ));
    }
    shard.write_points(&mut pts).unwrap();

    // A 1-byte budget: every (non-empty) row exceeds it, so the scan flushes
    // after each row even though the row bound (default batch_size = 8192) is far
    // off. Proves `reefs.max_batch_bytes` is read from the session and drives the
    // flush — and that at least one row is always emitted (no zero-row batches).
    let mut ext = ReefsExecConfig::default();
    ext.max_batch_bytes = 1;
    let mut config = SessionConfig::new();
    config.options_mut().extensions.insert(ext);

    let batches = scan_leaf_batches(&shard, "cpu", config);
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, N, "all rows must survive; got {total}");
    assert_eq!(
        batches.len(),
        N,
        "a 1-byte budget must flush one row per batch; got {} batch(es)",
        batches.len()
    );
}

#[test]
fn row_bound_flushes_when_under_the_byte_budget() {
    let dir = tempfile::tempdir().unwrap();
    let shard = open_shard(dir.path());
    const N: usize = 5;
    let mut pts = Vec::with_capacity(N);
    for t in 0..N as i64 {
        pts.push(point(
            "cpu",
            &[("host", "a")],
            vec![("usage", RawVal::F64(t as f64))],
            t,
        ));
    }
    shard.write_points(&mut pts).unwrap();

    // batch_size = 2 rows, with the default 1 MiB byte budget (never reached by 5
    // narrow rows, and the `reefs` extension is intentionally NOT registered so
    // the scan falls back to `DEFAULT_MAX_BATCH_BYTES`): the ROW bound drives
    // flushing -> ceil(5/2) = 3 batches. Proves the built-in
    // `datafusion.execution.batch_size` is read from the session.
    let config = SessionConfig::new().with_batch_size(2);

    let batches = scan_leaf_batches(&shard, "cpu", config);
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, N, "all rows must survive; got {total}");
    assert_eq!(
        batches.len(),
        3,
        "batch_size=2 over 5 rows must yield ceil(5/2)=3 batches; got {}",
        batches.len()
    );
}

#[test]
fn multi_cursor_merge_across_cache_and_tsm_keeps_series_separate() {
    // Closes the documented COVERAGE GAP (see the module header): every other
    // test reads cache-only data, where `Iterators::merge` short-circuits at
    // len()==1 and NEVER enters the sorted-merge heap — the exact path the whole
    // streaming pivot's correctness (distinct series at a shared timestamp must
    // not collide) and the `interval: None` divide-by-zero guard depend on.
    //
    // Forcing a cache->TSM snapshot between two writes puts one batch ONLY on
    // disk and the next ONLY in a fresh cache, so a query must merge a TSM cursor
    // and a cache cursor PER SERIES. The timestamps interleave (TSM at even
    // seconds, cache at odd), so the correct sorted result is unobtainable unless
    // both cursors are actually read and merged — the test passing therefore
    // proves the multi-cursor path ran.
    let dir = tempfile::tempdir().unwrap();
    let shard = open_shard(dir.path());

    // Batch 1 -> flushed to an on-disk TSM file. Two series (host=a, host=b)
    // sharing every timestamp; `usage` encodes (series, time) as base + t.
    let mut batch1 = Vec::new();
    for t in [0i64, 2, 4] {
        batch1.push(point(
            "cpu",
            &[("host", "a")],
            vec![("usage", RawVal::F64(10.0 + t as f64))],
            t,
        ));
        batch1.push(point(
            "cpu",
            &[("host", "b")],
            vec![("usage", RawVal::F64(20.0 + t as f64))],
            t,
        ));
    }
    shard.write_points(&mut batch1).unwrap();

    // Force cache -> TSM: clears the active cache, so batch 1 now lives ONLY on
    // disk and the next write lands in a fresh cache.
    shard.create_snapshot(false).unwrap();

    // Batch 2 -> stays in cache, at the odd seconds between batch 1's timestamps.
    let mut batch2 = Vec::new();
    for t in [1i64, 3, 5] {
        batch2.push(point(
            "cpu",
            &[("host", "a")],
            vec![("usage", RawVal::F64(10.0 + t as f64))],
            t,
        ));
        batch2.push(point(
            "cpu",
            &[("host", "b")],
            vec![("usage", RawVal::F64(20.0 + t as f64))],
            t,
        ));
    }
    shard.write_points(&mut batch2).unwrap();

    let batches = query_all(&shard, "cpu");

    // `usage` has no nulls here, so the host/usage columns stay row-aligned.
    let hosts = string_column(&batches, "host");
    let usages = f64_column(&batches, "usage");
    assert_eq!(hosts.len(), 12, "2 series x 6 timestamps = 12 rows");
    assert_eq!(usages.len(), 12, "every row must carry a usage value");

    let mut got: Vec<(String, i64)> = hosts
        .iter()
        .zip(usages.iter())
        .map(|(h, u)| (h.clone().expect("host tag must be present"), u.round() as i64))
        .collect();
    got.sort();

    // base + t for t in 0..=5: host=a -> 10..=15, host=b -> 20..=25. The TSM half
    // (even t) AND the cache half (odd t) must both appear, with no collision
    // between the two series and no dropped/duplicated point.
    let mut expected: Vec<(String, i64)> = Vec::new();
    for (host, base) in [("a", 10), ("b", 20)] {
        for t in 0..=5 {
            expected.push((host.to_string(), base + t));
        }
    }
    expected.sort();

    assert_eq!(
        got, expected,
        "multi-cursor (TSM + cache) merge must keep every point of both series, \
         interleaved and without collision"
    );
}
