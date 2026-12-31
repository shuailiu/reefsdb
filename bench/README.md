# FGCL benchmarks

Run the examples from the repository root on Linux x86-64. Use a dedicated
benchmark instance and start each independent run with an empty data directory,
bucket or keyspace. The scripts write to a running server and never reset it.

| Directory | Contents |
| --- | --- |
| [bin/](bin/) | TSBS generator and loaders for ReefsDB, InfluxDB 2.x and Cassandra, [MIT license](bin/LICENSE) and SHA-256 checksums |
| [dataset/](dataset/) | Resumable trace downloads, CSV-to-line-protocol converters and CPU-Only generation |
| [bench_scripts/](bench_scripts/) | Shared runner, k6 HTTP clients and the [Cassandra CQL client and schema](bench_scripts/cassandra/) |

The clients require Bash 5.1+, GNU coreutils, Python 3, wget, tar and gzip.
Install k6 for mixed ReefsDB and InfluxDB runs. The HTTP clients use JavaScript
BigInt and k6's `--summary-export` option and were tested with k6 2.3.0.
Cassandra runs require Go 1.22+ and use the native CQL protocol.

The generator and HTTP loaders come from `greptime_tsbs/bin-integer`.
This build generates integer CPU fields and posts ReefsDB writes to `/write`.
The archived Cassandra loader comes from `tsbs/bin/tsbs_load_cassandra` at `3434017`.
Verify the binaries with `(cd bench/bin && sha256sum -c SHA256SUMS)`.

## Prepare the datasets

Use the same LP files for all three engines.
Choose a directory with enough space for the raw inputs and generated files.
Allow roughly 120 GiB for all three datasets together, plus separate space
for the database. Run only the commands for the datasets you need.

```bash
DATA="$PWD/bench/data"
bench/dataset/prepare.sh cpu-only "$DATA"
bench/dataset/prepare.sh alibaba  "$DATA"
bench/dataset/prepare.sh google   "$DATA"
```

| Dataset | Output under `$DATA` | Input and layout |
| --- | --- | --- |
| TSBS CPU-Only | `influx_data_1000host_10field_1s_1day.lp` | Influx format, seed 123, 1,000 hosts, ten fields per line, every second for 2026-01-01 UTC |
| Alibaba Cluster Trace 2018 | `alibaba_machine_usage_300m.lp` | [machine_usage.tar.gz](https://aliopentrace.oss-cn-beijing.aliyuncs.com/v2018Traces/machine_usage.tar.gz) extracted to `machine_usage.csv`. Up to five float fields per input row, one per LP line, capped at 300 million lines |
| Google Cluster Trace 2011 | `google_task_usage_20files.lp` | [task_usage](https://storage.googleapis.com/clusterdata-2011-2/task_usage/part-00000-of-00500.csv.gz) parts 00000–00019 of 00500 in `source_data/`. Each valid row produces 14 float lines and one integer line |

Rerun the same command to resume a download. Completed raw files are reused.
Conversion restarts from the beginning and publishes the final LP file only
after success. Move an existing LP file before regenerating it. By default,
`bench/data/` and `bench/results/` are ignored by Git.

The converters can also read existing input files directly. For example,
these commands produce a small Alibaba sample and the ten-part Google input
used by the historical runs.

```bash
python3 bench/dataset/convert_alibaba_machine_usage_to_lp.py \
  --input "$DATA/machine_usage.csv" --output "$DATA/alibaba_sample.lp" --limit 10000
python3 bench/dataset/convert_google_to_lp.py \
  --input-dir "$DATA/source_data" --output "$DATA/google_10parts.lp" --parts 10
```

Alibaba timestamps are relative seconds added to 2026-01-01 UTC. Google
timestamps are microseconds multiplied by 1,000. Both converters rotate the
`machine_bucket` tag once per output group, keeping the fields of a source row
together. Google continues the rotation across file boundaries.

## Start a target

### ReefsDB

Build the server with the repository's Rust toolchain, a C toolchain, make
and protoc. The server reads `config/example/config.toml` relative to its
working directory. This example uses a fresh directory, binds to loopback
and enables the vLog engine required for FGCL. The repository example has
vLog disabled by default.

```bash
cargo build --release -p server
ROOT=$PWD
RUN=$(mktemp -d)
mkdir -p "$RUN/config/example"
sed -e 's/^vlog_enabled = false/vlog_enabled = true/' \
    -e 's/^engine_path = .*/engine_path = ".\/engine"/' \
    -e 's/^http_bind_address = .*/http_bind_address = "127.0.0.1:3000"/' \
    config/example/config.toml > "$RUN/config/example/config.toml"
echo "Run directory: $RUN"
(cd "$RUN" && exec "$ROOT/target/release/server")
```

For disk experiments, place the run directory on the SSD under test.
Run clients in a second terminal. Set `REEFSDB_URL` for a different server.
The default is `http://127.0.0.1:3000`.

### InfluxDB 2.x

Start a Flux-enabled instance and create an organization and an empty bucket
with retention covering the input timestamps, including the Google trace near
the Unix epoch. Use a token with read and write access to the bucket.

```bash
export INFLUXDB_URL=http://127.0.0.1:8086
export INFLUX_ORG=bench INFLUX_BUCKET=fgcl
read -rsp 'InfluxDB token: ' INFLUX_TOKEN
echo
export INFLUX_TOKEN
```

The loader takes its token as a command-line argument. Use a dedicated token
on a trusted benchmark host. The runner omits the token from its summary.

### Cassandra with TWCS

Use a dedicated, single-node Cassandra instance with native CQL access and
no authentication. Apply the [example schema](bench_scripts/cassandra/schema.cql)
once on a fresh instance. It creates the `tsbs_flush` keyspace (replication
factor 1) and two TWCS tables, `series_bigint` and `series_double`. The
schema sets `durable_writes = false` to disable commit logging for this
experiment. This setting can lose writes on failure.

```bash
export CASSANDRA_HOSTS=127.0.0.1:9042
export CASSANDRA_KEYSPACE=tsbs_flush
cqlsh 127.0.0.1 9042 -f bench/bench_scripts/cassandra/schema.cql
```

For another keyspace, use its name in both the schema and
`CASSANDRA_KEYSPACE`. The runner only writes to existing tables.

The runner builds the [Go client](bench_scripts/cassandra/cassandra_query_bench.go)
into `bench/bin/cassandra_bench` before timing the run. The first build needs
access to the dependencies listed in `go.mod`. The [CQL writer](bench_scripts/cassandra/load.go)
reads the same numeric LP files as the HTTP loaders and inserts each field
into the corresponding table using logged batches. No intermediate dataset
is needed. CPU queries recover each host's full tag set from the first 1,000
LP lines. Google timestamps stay relative to the Unix epoch.

The original `bench/bin/tsbs_load_cassandra` is included for reference. It
expects TSBS Cassandra CSV and closes its session before the first write
in this build. Use `run.sh cassandra` for LP workloads. It uses the Go client
for both writes and queries. Its throughput includes LP parsing and reflects
this client implementation.

## Run a workload

`bench/bench_scripts/run.sh ENGINE WORKLOAD FILE.lp LIMIT` runs one workload.
Use `reefsdb`, `influxdb` or `cassandra` for `ENGINE`. `LIMIT` counts input
LP lines before field expansion. Use `0` to read the whole file. The HTTP
loaders default to 3,000 lines per batch with gzip disabled. The Cassandra
loader fixes its batch size at 100 field points. Cassandra reads and writes
use consistency `ONE`.

| Workload | Write workers | Query workers (k6 virtual users or Go goroutines) |
| --- | ---: | ---: |
| `write-only` | 32 | 0 |
| `write-heavy` | 24 | 8 |
| `query-heavy` | 8 | 24 |

Choose one command per fresh instance, bucket or keyspace. The first example
is a short write-only check. Mixed runs need enough input for queries to overlap writes.

```bash
DATA="$PWD/bench/data"
CPU="$DATA/influx_data_1000host_10field_1s_1day.lp"
GOOGLE="$DATA/google_task_usage_20files.lp"
ALIBABA="$DATA/alibaba_machine_usage_300m.lp"

bench/bench_scripts/run.sh reefsdb write-only "$CPU" 10000
bench/bench_scripts/run.sh reefsdb write-heavy "$GOOGLE" 377285475
bench/bench_scripts/run.sh reefsdb query-heavy "$ALIBABA" 300000000
bench/bench_scripts/run.sh influxdb write-heavy "$CPU" 86400000
bench/bench_scripts/run.sh cassandra write-only "$CPU" 86400000
bench/bench_scripts/run.sh cassandra write-heavy "$GOOGLE" 377285475
bench/bench_scripts/run.sh cassandra query-heavy "$ALIBABA" 300000000
```

### Historical input sizes

The original Google input was named `google_cluster_data_2021_10files.lp`.
Its 377,285,475 lines correspond to parts 00000–00009. The preparation command
downloads and converts **20 parts**. Apply the limits below to the resulting
file to select the same prefixes as the historical experiment. A limit of
`0` on that file uses all 20 parts.

| Dataset | 20% | 40% | 60% | 80% | 100% |
| --- | ---: | ---: | ---: | ---: | ---: |
| CPU-Only | 17280000 | 34560000 | 51840000 | 69120000 | 86400000 |
| Google | 75457095 | 150914190 | 226371285 | 301828380 | 377285475 |
| Alibaba | 60000000 | 120000000 | 180000000 | 240000000 | 300000000 |

### Mixed workloads

The writer starts first. After three seconds, the query client repeatedly chooses
a random series and a random start time at one-second resolution. The runner
detects the dataset from the first LP measurement. Each query reads a ten-hour
half-open interval. The Cassandra client splits a query at UTC midnight to
address each daily partition and measures the combined latency.

| Dataset | Measurement and field | Series selector |
| --- | --- | --- |
| CPU-Only | `cpu.usage_system` | `hostname=host_0` through `host_999` |
| Google | `task_usage.cpu_rate` | `machine_bucket=1` through `1000` |
| Alibaba | `alibaba_machine_usage.cpu_util_percent` | `machine_bucket=0` through `1999` |

The paper specifies **10 hours**. The archived mixed-run logs record **12
hours**. To select that window, prefix a mixed command with `WINDOW_HOURS=12`.
The runner uses the original Google time span for positive limits up to
377,285,475 and the 20-part span for larger limits or `0`. Use the historical
limit when running a separate ten-part file. Queries may cover times that
have not yet been written.

All targets support `WORKERS`, `START_DELAY_SEC` and `REQUEST_TIMEOUT` (default
`60s`). For HTTP, set `BATCH_SIZE`, `K6_VUS` and `K6_DURATION`. For Cassandra,
set `QUERY_WORKERS`, `QUERY_DURATION` and `WRITE_TIMEOUT` (default `10s`).
The query duration defaults to `60m` and must outlast the load. For smaller
inputs, set `START_NS` and `END_NS` to Unix nanoseconds covering at least one
full query window. The end is exclusive.

## Read the results

Each run creates a unique directory under `bench/results/` or `RESULTS_DIR`.
The runner interrupts the query client when writes end. A k6 exit code of
105 after this signal is expected. An early exit of either process invalidates a mixed run.

- `summary.log` records parameters, exit codes, write rates and mixed-run
  query statistics.
- `tsbs_load.log` reports field-point throughput in metrics/s. The HTTP loaders
  also report rows/s. For Cassandra, `lp_lines` and `field_points` record both
  counts. One CPU-Only line contains ten metrics. Each trace line contains one.
- `cassandra_query.log` reports successful and failed logical queries,
  `rows_total`, QPS, average latency (`avg`) and percentiles in milliseconds.
  The latency statistics cover successful logical queries.
- `k6_query.log` and `k6_summary.json` contain the mixed-run latency
  distributions. `avg_http_ms` measures the mean HTTP request duration.
  `avg_iteration_ms` includes client-side query construction and checks.

## Storage experiments

Keep `vlog_enabled = true` and restart on fresh storage after each configuration
change. Use `vlog_compact_plan = "lazy"` for FGCL and `"default"` for the
full-size write-only ablation. The main experiments use
`storage_wal_enabled = false`. Repeat the full-size FGCL write-only runs with
it set to `true` for WAL sensitivity. Disabling durability is an experimental
setting and can lose data on failure.

For the CPU-Only write-only budget sweep, keep WAL off and the file-count
thresholds fixed. Set `vlog_level_1_max_size_per_compact` to the reference
Level 1 budget multiplied by 0.2, 0.4, 0.6, 1 or 2. Set the corresponding
Level 2, 3 and 4 byte budgets to 1.5, 2 and 4 times that Level 1 value.

Write amplification is `(flush_bytes + compaction_bytes) / flush_bytes`,
excluding WAL traffic. Normalized peak disk footprint is
`max_data_dir_disk_bytes / flush_bytes`. These require engine counters and
peak directory measurements collected separately. The clients here measure
foreground workloads for ReefsDB, InfluxDB and Cassandra-TWCS.
