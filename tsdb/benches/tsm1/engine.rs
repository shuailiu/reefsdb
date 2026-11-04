#![feature(duration_constructors)]

use std::{
    sync::{Arc, atomic::AtomicI32},
    time::Duration,
};

use common_util::{
    runtime::global::{block_on_global, spawn_blocking_global, spawn_global},
    wait_group::WaitGroup,
};
use criterion::{
    BatchSize, BenchmarkGroup, BenchmarkId, Criterion, black_box, criterion_group, criterion_main,
    measurement::WallTime,
};
use models::Point;
use rand::Rng;
use tsdb::{
    config::DEFAULT_INDEX,
    engine::tsm1::{
        encoding::{BLOCK_FLOAT64, BLOCK_UNSIGNED},
        engine::{
            block_type_to_reefs_ql_type,
            tests::{must_open_engine, must_parse_point_string},
        },
        iterator,
        query_iterator::{self, FloatIterator, QueryIterator},
    },
};

// 96.124 ms
fn bench_clone_values(c: &mut Criterion) {
    let sz = 3600 * 24 * 10;
    let mut points = Vec::with_capacity(sz);

    for i in 0..sz {
        let p = must_parse_point_string(&format!("cpu,host={} value={}i", i, i));
        points.push(p);
    }

    c.bench_function("bench_clone_values", move |b| {
        b.iter_with_large_drop(|| points.clone())
    });
}

// golang: 746.5 ns/op
// rust:   744.79 ps
fn bench_block_type_to_reefs_ql_type(c: &mut Criterion) {
    let t = make_type_type_slice(1000);

    c.bench_function("bench_block_type_to_reefs_ql_type", move |b| {
        b.iter(|| {
            for j in 0..1000 {
                let block_type = block_type_to_reefs_ql_type(t[j]);
            }
        })
    });
}

fn make_type_type_slice(n: usize) -> Vec<u8> {
    let mut r = vec![0u8; n];
    let b = BLOCK_FLOAT64;
    let m = BLOCK_UNSIGNED + 1;
    for i in 0..n {
        r[i] = b % m;
    }
    r
}

// bench_engine_write_points/batch_size_10
// golang: 2.229947 ms/op
// rust:   2.1184 ms
// bench_engine_write_points/batch_size_100
// golang: 2.394235 ms/op
// rust:   2.2567 ms
// bench_engine_write_points/batch_size_1000
// golang: 5.134728 ms/op
// rust:   2.8558 ms
// bench_engine_write_points/batch_size_5000
// golang: 11.434987 ms/op
// rust:   8.3141 ms
// bench_engine_write_points/batch_size_10000
// golang: 17.039714 ms/op
// rust:   19.138 ms
fn bench_engine_write_points(c: &mut Criterion) {
    let mut g = c.benchmark_group("bench_engine_write_points");
    g.sample_size(100);

    let batch_sizes = [10, 100, 1000, 5000, 10000];
    for sz in batch_sizes {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let e = rt.block_on(async {
            let e = must_open_engine("tsi1".to_string());
            e.engine
                .measurement_fields("cpu".as_bytes())
                .create_field_if_not_exists("value".as_bytes(), ql::FLOAT)
                .unwrap();

            Arc::new(e)
        });

        let mut points = Vec::with_capacity(sz);
        for i in 0..sz {
            let p = must_parse_point_string(&format!("cpu,host={} value=1.2", i));
            points.push(p);
        }

        let points = Arc::new(points);
        g.bench_function(&format!("batch_size_{}", sz), |b| {
            b.iter(|| {
                let e = Arc::clone(&e);
                let points = Arc::clone(&points);
                spawn_blocking_global(move || {
                    assert!(e.engine.write_points(&points).is_ok());
                });
            })
        });

        Arc::into_inner(e).unwrap().close();
    }
}

// bench_engine_write_points_parallel/batch_size_1000
// go:   72.234310 ms/op
// rust: 84.761 ms
// bench_engine_write_points_parallel/batch_size_5000
// go:   223.107281 ms/op
// rust: 366.51 ms
// bench_engine_write_points_parallel/batch_size_10000
// go:   399.886204 ms/op
// rust: 475.79 ms
// bench_engine_write_points_parallel/batch_size_25000
// go:   1.313675739 s/op
// rust: 1.1093 s
// bench_engine_write_points_parallel/batch_size_50000
// go:   3.094557023 s/op
// rust: 5.0115 s
// bench_engine_write_points_parallel/batch_size_75000
// go:   4.540678084 s/op
// rust: 6.5059 s
// bench_engine_write_points_parallel/batch_size_100000
// go:   6.430116639 s/op
// rust: 8.6560 s
// bench_engine_write_points_parallel/batch_size_200000
// go:   15.667133933 s/op
// rust: 19.010 s

// use global runtime:
/*
bench_engine_write_points_parallel/batch_size_1000
                        time:   [70.898 ms 76.244 ms 82.062 ms]
                        change: [-36.977% -28.413% -19.381%] (p = 0.00 < 0.05)
                        Performance has improved.
Found 7 outliers among 100 measurements (7.00%)
  5 (5.00%) high mild
  2 (2.00%) high severe
Benchmarking bench_engine_write_points_parallel/batch_size_5000: Warming up for 3.0000 s
Warning: Unable to complete 100 samples in 5.0s. You may wish to increase target time to 25.7s, or reduce sample count to 10.
bench_engine_write_points_parallel/batch_size_5000
                        time:   [242.69 ms 264.30 ms 287.10 ms]
                        change: [-47.170% -36.237% -23.436%] (p = 0.00 < 0.05)
                        Performance has improved.
Found 2 outliers among 100 measurements (2.00%)
  2 (2.00%) high mild
Benchmarking bench_engine_write_points_parallel/batch_size_10000: Warming up for 3.0000 s
Warning: Unable to complete 100 samples in 5.0s. You may wish to increase target time to 46.0s, or reduce sample count to 10.
bench_engine_write_points_parallel/batch_size_10000
                        time:   [430.30 ms 469.56 ms 510.12 ms]
                        change: [-19.787% -3.6289% +13.902%] (p = 0.72 > 0.05)
                        No change in performance detected.
Benchmarking bench_engine_write_points_parallel/batch_size_25000: Warming up for 3.0000 s
Warning: Unable to complete 100 samples in 5.0s. You may wish to increase target time to 122.3s, or reduce sample count to 10.
bench_engine_write_points_parallel/batch_size_25000
                        time:   [942.73 ms 1.0144 s 1.0905 s]
                        change: [-19.345% -10.878% -0.7921%] (p = 0.03 < 0.05)
                        Change within noise threshold.
Found 1 outliers among 100 measurements (1.00%)
  1 (1.00%) high mild
Benchmarking bench_engine_write_points_parallel/batch_size_50000: Warming up for 3.0000 s
Warning: Unable to complete 100 samples in 5.0s. You may wish to increase target time to 303.4s, or reduce sample count to 10.
bench_engine_write_points_parallel/batch_size_50000
                        time:   [4.2649 s 4.7367 s 5.1959 s]
                        change: [-61.290% -57.153% -52.588%] (p = 0.00 < 0.05)
                        Performance has improved.
Benchmarking bench_engine_write_points_parallel/batch_size_75000: Warming up for 3.0000 s
Warning: Unable to complete 100 samples in 5.0s. You may wish to increase target time to 556.6s, or reduce sample count to 10.
bench_engine_write_points_parallel/batch_size_75000
                        time:   [5.9409 s 6.7333 s 7.5111 s]
                        change: [-12.480% +3.4954% +21.644%] (p = 0.68 > 0.05)
                        No change in performance detected.
Benchmarking bench_engine_write_points_parallel/batch_size_100000: Warming up for 3.0000 s
Warning: Unable to complete 100 samples in 5.0s. You may wish to increase target time to 617.0s, or reduce sample count to 10.
bench_engine_write_points_parallel/batch_size_100000
                        time:   [7.3778 s 8.3387 s 9.3044 s]
                        change: [-19.149% -3.6664% +15.023%] (p = 0.68 > 0.05)
                        No change in performance detected.
Benchmarking bench_engine_write_points_parallel/batch_size_200000: Warming up for 3.0000 s
Warning: Unable to complete 100 samples in 5.0s. You may wish to increase target time to 1374.7s, or reduce sample count to 10.
bench_engine_write_points_parallel/batch_size_200000
                        time:   [29.783 s 32.989 s 36.236 s]
                        change: [+54.399% +73.537% +96.742%] (p = 0.00 < 0.05)
                        Performance has regressed.
*/
fn bench_engine_write_points_parallel(c: &mut Criterion) {
    let mut g = c.benchmark_group("bench_engine_write_points_parallel");
    g.sample_size(100);

    // let batch_sizes = [1000, 5000, 10000, 25000, 50000, 75000, 100000, 200000];
    let batch_sizes = [1000, 5000, 10000];
    // Init global runtime.
    let runtime_opt = common_util::runtime::global::RuntimeOptions::default();
    common_util::runtime::global::init_global_runtimes(&runtime_opt);

    for sz in batch_sizes {
        let e = block_on_global(async {
            let e = must_open_engine("tsi1".to_string());
            e.engine
                .measurement_fields("cpu".as_bytes())
                .create_field_if_not_exists("value".as_bytes(), ql::FLOAT)
                .unwrap();

            Arc::new(e)
        });

        let cpus = num_cpus::get();
        let mut points = Vec::with_capacity(sz * cpus);
        for i in 0..sz * cpus {
            let p = must_parse_point_string(&format!("cpu,host={} value=1.2,other={}i", i, i));
            points.push(p);
        }
        let points = Arc::new(points);

        g.bench_function(&format!("batch_size_{}", sz), |b| {
            b.iter(|| {
                let wg = WaitGroup::new();
                for i in 0..cpus {
                    let wg = wg.clone();
                    wg.add(1);
                    let points = Arc::clone(&points);
                    let e = Arc::clone(&e);
                    let (from, to) = (i * sz, (i + 1) * sz);

                    spawn_blocking_global(move || {
                        assert!(e.engine.write_points(&points.as_slice()[from..to]).is_ok());
                        drop(e);
                        wg.done();
                    });
                }
                wg.wait();
            })
            // b.iter_custom(|iters| {
            //     let mut total_elapsed = Duration::ZERO;
            //     for _i in 0..iters {
            //         black_box({
            //             let start = std::time::Instant::now();
            //             let wg = WaitGroup::new();
            //             for i in 0..cpus {
            //                 let wg = wg.clone();
            //                 wg.add(1);
            //                 let points = Arc::clone(&points);
            //                 let e = Arc::clone(&e);
            //                 let (from, to) = (i * sz, (i + 1) * sz);

            //                 spawn_blocking_global(move || {
            //                     assert!(e.engine.write_points(&points.as_slice()[from..to]).is_ok());
            //                     drop(e);
            //                     wg.done();
            //                 });
            //             }
            //             wg.wait();
            //             total_elapsed += start.elapsed();
            //         });
            //     }
            //     total_elapsed
            // })
        });

        Arc::into_inner(e).unwrap().close();
    }
}

struct GroupOpt {
    name: &'static str,
    modify: fn(&mut query_iterator::IteratorOptions),
}

fn modify_all(opt: &mut query_iterator::IteratorOptions) {}

fn modify_group_by_time_1m_to_1h(opt: &mut query_iterator::IteratorOptions) {
    opt.start_time = 0;
    opt.end_time = Duration::from_hours(1).as_nanos() as i64 - 1;
    opt.interval = query_iterator::Interval {
        duration: Duration::from_mins(1),
        offset: Duration::from_nanos(0),
    };
}

fn modify_group_by_time_1h_to_1d(opt: &mut query_iterator::IteratorOptions) {
    opt.start_time = 0;
    opt.end_time = 24 * Duration::from_hours(1).as_nanos() as i64 - 1;
    opt.interval = query_iterator::Interval {
        duration: Duration::from_hours(1),
        offset: Duration::from_nanos(0),
    };
}

fn modify_group_by_time_1m_to_1d(opt: &mut query_iterator::IteratorOptions) {
    opt.start_time = 0;
    opt.end_time = 24 * Duration::from_hours(1).as_nanos() as i64 - 1;
    opt.interval = query_iterator::Interval {
        duration: Duration::from_mins(1),
        offset: Duration::from_nanos(0),
    };
}

fn modify_group_by_host(opt: &mut query_iterator::IteratorOptions) {
    opt.dimensions = vec!["host".to_string()];
}

fn modify_group_by_host_and_time_1m_to_1h(opt: &mut query_iterator::IteratorOptions) {
    opt.dimensions = vec!["host".to_string()];
    opt.start_time = 0;
    opt.end_time = Duration::from_hours(1).as_nanos() as i64 - 1;
    opt.interval = query_iterator::Interval {
        duration: Duration::from_mins(1),
        offset: Duration::from_nanos(0),
    };
}

fn modify_group_by_host_and_time_1h_to_1d(opt: &mut query_iterator::IteratorOptions) {
    opt.dimensions = vec!["host".to_string()];
    opt.start_time = 0;
    opt.end_time = 24 * Duration::from_hours(1).as_nanos() as i64 - 1;
    opt.interval = query_iterator::Interval {
        duration: Duration::from_hours(1),
        offset: Duration::from_nanos(0),
    };
}

fn modify_group_by_host_and_time_1m_to_1d(opt: &mut query_iterator::IteratorOptions) {
    opt.dimensions = vec!["host".to_string()];
    opt.start_time = 0;
    opt.end_time = 24 * Duration::from_hours(1).as_nanos() as i64 - 1;
    opt.interval = query_iterator::Interval {
        duration: Duration::from_mins(1),
        offset: Duration::from_nanos(0),
    };
}

struct Benchmark {
    name: &'static str,
    opt: query_iterator::IteratorOptions,
}

struct BenchmarkEngine {
    engine: tsdb::engine::tsm1::engine::tests::Engine,
    name: &'static str,
    point_n: i32,
}
const HOST_NAMES: [&str; 10] = ["A", "B", "C", "D", "E", "F", "G", "H", "I", "J"];
struct Size {
    name: &'static str,
    sz: i32,
}
const SIZES: [Size; 3] = [
    Size {
        name: "1K",
        sz: 1000,
    },
    Size {
        name: "100K",
        sz: 100000,
    },
    Size {
        name: "1M",
        sz: 1000000,
    },
];

/// Creates a new engine using the default index and fills it with points.
/// Reuses previous engine if the same parameters were used.
fn must_init_default_benchmark_engine(name: &'static str, point_n: i32) -> BenchmarkEngine {
    const BATCH_SIZE: i32 = 1000;
    if point_n % BATCH_SIZE != 0 {
        panic!(
            "point count ({}) must be a multiple of batch size ({})",
            point_n, BATCH_SIZE
        );
    }

    let e = {
        let e = must_open_engine(DEFAULT_INDEX.to_string());

        // Initialize metadata.
        e.engine
            .measurement_fields("cpu".as_bytes())
            .create_field_if_not_exists("value".as_bytes(), ql::FLOAT)
            .unwrap();
        e.engine
            .create_series_if_not_exists(
                "cpu,host=A".as_bytes(),
                "cpu".as_bytes(),
                models::Tags::from(std::collections::HashMap::from([(
                    "host".as_bytes().to_vec(),
                    "A".as_bytes().to_vec(),
                )])),
            )
            .unwrap();

        // Generate time ascending points with jitterred time & value.
        let mut rng = rand::thread_rng();
        let n: i32 = rng.gen_range(0..10000);
        let mut i = 0;
        while i < point_n {
            let mut buf = String::new();
            for j in 0..BATCH_SIZE {
                let mut is_negative = false;
                let mut timestamp = {
                    let mut t = rng.gen_range::<i64, _>(0..500) - 250;
                    if t < 0 {
                        t = -t;
                        is_negative = true;
                    }
                    ((Duration::from_secs(((i + j) as u64))) + (Duration::from_millis(t as u64)))
                        .as_nanos() as i64
                };
                if is_negative {
                    timestamp = -timestamp;
                }
                let mut p = format!(
                    "cpu,host={} value={} {}",
                    HOST_NAMES[j as usize % HOST_NAMES.len()],
                    100 + rng.gen_range(0..50) - 25,
                    timestamp
                );

                buf += &p;

                if j != point_n - 1 {
                    buf += "\n";
                }
            }

            e.write_points_string(&[&buf]).unwrap();

            i += BATCH_SIZE;
        }

        tsdb::engine::tsm1::engine::Engine::write_snapshot(true, Arc::clone(&e.engine.inner))
            .unwrap();

        e
    };

    BenchmarkEngine {
        engine: e,
        name,
        point_n,
    }
}

/// Reads and discards all points from itr.
fn drain_iter(mut itr: Box<dyn QueryIterator + Send + Sync>) {
    let itr = itr.as_any_mut();
    let mut fitr = {
        if let Some(fitr) = itr.downcast_mut::<query_iterator::FloatMergeIter>() {
            fitr as &mut dyn FloatIterator
        } else if let Some(fitr) = itr.downcast_mut::<query_iterator::FloatInterruptIter>() {
            fitr as &mut dyn FloatIterator
        } else if let Some(fitr) = itr.downcast_mut::<query_iterator::FloatLimitIter>() {
            fitr as &mut dyn FloatIterator
        } else if let Some(fitr) = itr.downcast_mut::<query_iterator::FloatSortedMergeIter>() {
            fitr as &mut dyn FloatIterator
        } else if let Some(fitr) = itr.downcast_mut::<iterator::FloatIter>() {
            fitr as &mut dyn FloatIterator
        } else {
            panic!("invalid iterator");
        }
    };

    while let Some(p) = fitr.next() {}
    fitr.close();
}

// bench_engine_create_iter/limit_all/1K
// golang: 338.949 µs/op
// rust:   611.59 µs
// bench_engine_create_iter/limit_all/100K
// golang: 704.984 µs/op
// rust:   761.67 µs
// bench_engine_create_iter/limit_all/1M
// golang: 0.880417 ms/op
// rust:   1.0091 ms
// bench_engine_create_iter/limit_modify_group_by_time_1m_to_1h/1K
// golang: 321.250 µs/op
// rust:   292.29 µs
// bench_engine_create_iter/limit_modify_group_by_time_1m_to_1h/100K
// golang: 675.602 µs/op
// rust:   760.58 µs
// bench_engine_create_iter/limit_modify_group_by_time_1m_to_1h/1M
// golang:  875.933 µs/op
// rust:    867.81 µs
// bench_engine_create_iter/limit_modify_group_by_time_1h_to_1d/1K
// golang: 328.266 µs/op
// rust:   277.22 µs
// bench_engine_create_iter/limit_modify_group_by_time_1h_to_1d/100K
// golang: 692.746 µs/op
// rust:   967.24 µs
// bench_engine_create_iter/limit_modify_group_by_time_1h_to_1d/1M
// golang: 858.197 µs/op
// rust:   770.57 µs
// bench_engine_create_iter/limit_modify_group_by_time_1m_to_1d/1K
// golang: 325.714 µs/op
// rust:   295.13 µs
// bench_engine_create_iter/limit_modify_group_by_time_1m_to_1d/100K
// golang: 715.876 µs/op
// rust:   750.40 µs
// bench_engine_create_iter/limit_modify_group_by_time_1m_to_1d/1M
// golang: 927.291 µs/op
// rust:   859.97 µs
// bench_engine_create_iter/limit_modify_group_by_host/1K
// golang: 404.397 µs/op
// rust:   282.74 µs
// bench_engine_create_iter/limit_modify_group_by_host/100K
// golang: 1039.994 µs/op
// rust:   745.64 µs
// bench_engine_create_iter/limit_modify_group_by_host/1M
// golang: 1419.014 µs/op
// rust:   862.59 µs
// bench_engine_create_iter/limit_modify_group_by_host_and_time_1m_to_1h/1K
// golang: 406.217 µs/op
// rust:   283.74 µs
// bench_engine_create_iter/limit_modify_group_by_host_and_time_1m_to_1h/100K
// golang: 1163.471 µs/op
// rust:   780.40 µs
// bench_engine_create_iter/limit_modify_group_by_host_and_time_1m_to_1h/1M
// golang: 1455.150 µs/op
// rust:   855.38 µs
// bench_engine_create_iter/limit_modify_group_by_host_and_time_1h_to_1d/1K
// golang: 427.577 µs/op
// rust:   304.91 µs
// bench_engine_create_iter/limit_modify_group_by_host_and_time_1h_to_1d/100K
// golang: 1019.330 µs/op
// rust:   737.63 µs
// bench_engine_create_iter/limit_modify_group_by_host_and_time_1h_to_1d/1M
// golang: 1346.186 µs/op
// rust:   851.24 µs
// bench_engine_create_iter/limit_modify_group_by_host_and_time_1m_to_1d/1K
// golang: 381.852 µs/op
// rust:   288.05 µs
// bench_engine_create_iter/limit_modify_group_by_host_and_time_1m_to_1d/100K
// golang: 1130.142 µs/op
// rust:   815.93 µs
// bench_engine_create_iter/limit_modify_group_by_host_and_time_1m_to_1d/1M
// golang: 1408.362 µs/op
// rust:   831.06 µs
fn bench_engine_create_iter(c: &mut Criterion) {
    // Init global runtime.
    let runtime_opt = common_util::runtime::global::RuntimeOptions::default();
    common_util::runtime::global::init_global_runtimes(&runtime_opt);

    let mut benchmarks: [Benchmark; 1] = [
        // {
        //     name: "Count",
        //     opt: query.IteratorOptions{
        //         Expr:      query IR call "count(value)",
        //         Ascending: true,
        //         StartTime: query minimum time,
        //         EndTime:   query maximum time,
        //     },
        // },
        // {
        //     name: "First",
        //     opt: query.IteratorOptions{
        //         Expr:      query IR call "first(value)",
        //         Ascending: true,
        //         StartTime: query minimum time,
        //         EndTime:   query maximum time,
        //     },
        // },
        // {
        //     name: "Last",
        //     opt: query.IteratorOptions{
        //         Expr:      query IR call "last(value)",
        //         Ascending: true,
        //         StartTime: query minimum time,
        //         EndTime:   query maximum time,
        //     },
        // },
        Benchmark {
            name: "limit",
            opt: query_iterator::IteratorOptions {
                expr: query_iterator::VarRef {
                    val: "value",
                    typ: ql::UNKNOWN,
                },
                dimensions: vec!["host".to_string()],
                start_time: ql::QL_MIN_TIME,
                end_time: ql::QL_MAX_TIME,
                ascending: true,
                limit: 10,
                ..Default::default()
            },
        },
    ];

    let mut benchmark_variants: [GroupOpt; 8] = [
        GroupOpt {
            name: "all",
            modify: modify_all,
        },
        GroupOpt {
            name: "modify_group_by_time_1m_to_1h",
            modify: modify_group_by_time_1m_to_1h,
        },
        GroupOpt {
            name: "modify_group_by_time_1h_to_1d",
            modify: modify_group_by_time_1h_to_1d,
        },
        GroupOpt {
            name: "modify_group_by_time_1m_to_1d",
            modify: modify_group_by_time_1m_to_1d,
        },
        GroupOpt {
            name: "modify_group_by_host",
            modify: modify_group_by_host,
        },
        GroupOpt {
            name: "modify_group_by_host_and_time_1m_to_1h",
            modify: modify_group_by_host_and_time_1m_to_1h,
        },
        GroupOpt {
            name: "modify_group_by_host_and_time_1h_to_1d",
            modify: modify_group_by_host_and_time_1h_to_1d,
        },
        GroupOpt {
            name: "modify_group_by_host_and_time_1m_to_1d",
            modify: modify_group_by_host_and_time_1m_to_1d,
        },
    ];

    let mut g = c.benchmark_group("bench_engine_create_iter");
    g.sample_size(100);

    let rt = tokio::runtime::Runtime::new().unwrap();

    let mut engines = vec![];
    for sz in SIZES.iter() {
        let e = must_init_default_benchmark_engine(sz.name, sz.sz);
        engines.push(e);
    }

    for tt in benchmarks.iter_mut() {
        for variant in benchmark_variants.iter() {
            let name = tt.name.to_string() + "_" + variant.name;
            (variant.modify)(&mut tt.opt);
            for e in engines.iter() {
                g.bench_function(name.clone() + "/" + e.name, |b| {
                    b.iter(move || {
                        let iter = e
                            .engine
                            .engine
                            .create_iterator("cpu", tt.opt.clone())
                            .unwrap()
                            .unwrap();
                        drain_iter(iter);
                    });
                });
            }
        }
    }

    for mut e in engines {
        e.engine.close();
    }
}

criterion_group!(
    benches,
    // bench_clone_values,
    // bench_block_type_to_reefs_ql_type,
    // bench_engine_write_points,
    bench_engine_write_points_parallel,
    // bench_engine_create_iter,
);
criterion_main!(benches);
