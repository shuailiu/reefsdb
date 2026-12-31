#!/usr/bin/env bash
# One write workload with optional concurrent HTTP or CQL queries. Requires Bash 5.1+.
set -euo pipefail

usage() {
    echo "Usage: $0 {reefsdb|influxdb|cassandra} {write-only|write-heavy|query-heavy} FILE.lp LIMIT" >&2
    echo "LIMIT counts LP lines. Use 0 for the whole file." >&2
    exit 2
}
fail() { echo "Error: $*" >&2; exit 1; }

[[ $# == 4 ]] || usage
engine=$1 workload=$2 file=$3 limit=$4
[[ $limit =~ ^(0|[1-9][0-9]*)$ ]] || usage
[[ -f $file && -r $file && -s $file ]] || fail "Cannot read a nonempty LP file at $file"
bench=$(cd -- "$(dirname -- "$0")/.." && pwd)
case "$workload" in
    write-only)  workers=${WORKERS:-32}; vus=0 ;;
    write-heavy) workers=${WORKERS:-24}; vus=8 ;;
    query-heavy) workers=${WORKERS:-8};  vus=24 ;;
    *) usage ;;
esac
[[ $workers =~ ^[1-9][0-9]*$ ]] || fail "Invalid WORKERS"

extra=()
case "$engine" in
    reefsdb)
        url=${REEFSDB_URL:-http://127.0.0.1:3000}
        loader="$bench/bin/tsbs_load_reefsdb"
        ;;
    influxdb)
        url=${INFLUXDB_URL:-http://127.0.0.1:8086}
        loader="$bench/bin/tsbs_load_influx2"
        : "${INFLUX_ORG:?Set INFLUX_ORG}" "${INFLUX_BUCKET:?Set INFLUX_BUCKET}" "${INFLUX_TOKEN:?Set INFLUX_TOKEN}"
        extra=(--org-id="$INFLUX_ORG" --db-name="$INFLUX_BUCKET" --auth-token="$INFLUX_TOKEN")
        ;;
    cassandra)
        url=${CASSANDRA_HOSTS:-127.0.0.1:9042}
        keyspace=${CASSANDRA_KEYSPACE:-tsbs_flush}
        loader="$bench/bin/cassandra_bench"
        command -v go >/dev/null || fail "Install Go 1.22+ for the Cassandra benchmark"
        go build -C "$bench/bench_scripts/cassandra" -o "$loader" .
        ;;
    *) usage ;;
esac
url=${url%/}
[[ -x $loader ]] || fail "Missing executable $loader"
if [[ $engine == cassandra ]]; then
    batch=100 # Field points per logged CQL batch.
    load_cmd=("$loader" load --file="$file" --limit="$limit" --hosts="$url" --db-name="$keyspace"
              --workers="$workers" --write-timeout="${WRITE_TIMEOUT:-10s}")
    query_client=cassandra
else
    batch=${BATCH_SIZE:-3000}
    [[ $batch =~ ^[1-9][0-9]*$ ]] || fail "Invalid BATCH_SIZE"
    load_cmd=("$loader" --urls="$url" --file="$file" --gzip=false --do-create-db=false
              --batch-size="$batch" --workers="$workers" --limit="$limit" "${extra[@]}")
    query_client=k6
fi

if [[ $workload != write-only ]]; then
    # Read the measurement so that input paths and historical filenames both work.
    case "$(head -n 1 -- "$file")" in
        cpu,*) data=cpu-only ;;
        alibaba_machine_usage,*) data=alibaba ;;
        task_usage,*) data=google ;;
        *) fail "Unknown measurement for mixed workload" ;;
    esac
    if (( limit > 0 && limit <= 377285475 )); then
        export GOOGLE_PARTS=10
    else
        export GOOGLE_PARTS=20
    fi
    delay=${START_DELAY_SEC:-3}
    export WINDOW_HOURS=${WINDOW_HOURS:-10} REQUEST_TIMEOUT=${REQUEST_TIMEOUT:-60s}
    if [[ $engine == cassandra ]]; then
        vus=${QUERY_WORKERS:-$vus}
        duration=${QUERY_DURATION:-60m}
        query_cmd=("$loader" -ADDR "$url" -KEYSPACE "$keyspace" -DATA "$data" -cpu_lp "$file"
                   -WORKERS "$vus" -DURATION "$duration" -WINDOW_HOURS "$WINDOW_HOURS"
                   -timeout "$REQUEST_TIMEOUT" -CONSISTENCY ONE)
        if [[ $data == google && $GOOGLE_PARTS == 10 ]]; then
            END_NS=${END_NS:-50712000000000}
        fi
        if [[ -n ${START_NS:-} ]]; then query_cmd+=(-START_NS "$START_NS"); fi
        if [[ -n ${END_NS:-} ]]; then query_cmd+=(-END_NS "$END_NS"); fi
    else
        command -v k6 >/dev/null || fail "Install k6 for mixed HTTP workloads"
        vus=${K6_VUS:-$vus}
        duration=${K6_DURATION:-60m}
    fi
    [[ $vus =~ ^[1-9][0-9]*$ ]] || fail "Invalid query concurrency"
fi

results=${RESULTS_DIR:-"$bench/results"}
mkdir -p -- "$results"
dir=$(mktemp -d "$results/${engine}_${workload}_$(date +%Y%m%d_%H%M%S)_XXXXXX")
summary="$dir/summary.log"
{
    echo "log_dir=$dir"
    echo "engine=$engine url=$url workload=$workload"
    echo "file=$file limit=$limit workers=$workers batch_size=$batch"
    if [[ $engine == cassandra ]]; then echo "keyspace=$keyspace consistency=ONE"; fi
    if [[ $workload != write-only ]]; then
        echo "data=$data query_client=$query_client query_workers=$vus duration=$duration delay_sec=$delay timeout=$REQUEST_TIMEOUT"
        echo "window_hours=$WINDOW_HOURS start_ns=${START_NS:-default} end_ns=${END_NS:-default}"
    fi
} | tee "$summary"

writer='' reader=''
cleanup() {
    if [[ -n $reader ]]; then kill -INT "$reader" 2>/dev/null || true; fi
    if [[ -n $writer ]]; then kill -TERM "$writer" 2>/dev/null || true; fi
    wait || true
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

"${load_cmd[@]}" > "$dir/tsbs_load.log" 2>&1 &
writer=$!
writer_status=0
if [[ $workload == write-only ]]; then
    wait "$writer" || writer_status=$?
else
    sleep "$delay"
    kill -0 "$writer" 2>/dev/null || fail "Loader stopped before queries started. Check $dir/tsbs_load.log"
    query_log="$dir/${query_client}_query.log"
    if [[ $query_client == k6 ]]; then
        query_cmd=(k6 run --quiet --no-usage-report --vus "$vus" --duration "$duration"
                   --summary-export "$dir/k6_summary.json" "$bench/bench_scripts/k6_${engine}_query_random.js")
    fi
    DATA="$data" TARGET_URL="$url" "${query_cmd[@]}" > "$query_log" 2>&1 &
    reader=$!
    wait -n -p finished "$writer" "$reader" || writer_status=$?
    if [[ $finished == "$reader" ]]; then
        reader=''
        fail "Query client stopped before the load finished. Check $query_log and the query duration"
    fi
fi
writer=''
if [[ $engine == cassandra ]]; then
    echo "cassandra_load_exit_code=$writer_status" >> "$summary"
else
    echo "tsbs_exit_code=$writer_status" >> "$summary"
fi
if [[ -n $reader ]]; then
    # Both clients print their summary on SIGINT.
    reader_status=0
    kill -INT "$reader" 2>/dev/null || fail "Query client exited early. Check $query_log"
    wait "$reader" || reader_status=$?
    reader=''
    echo "${query_client}_exit_code=$reader_status" >> "$summary"
    case "$query_client:$reader_status" in
        *:0|k6:105|k6:130) ;;
        *) fail "Query client failed. Check $query_log" ;;
    esac
fi
(( writer_status == 0 )) || fail "Load failed. Check $dir/tsbs_load.log"
grep '^loaded ' "$dir/tsbs_load.log" | tee -a "$summary"
if [[ $engine == cassandra ]]; then
    grep '^lp_lines=' "$dir/tsbs_load.log" | tee -a "$summary"
    if [[ $workload != write-only ]]; then
        grep -E '^(queries_total|queries_success|queries_failed|rows_total|qps|avg)=' "$query_log" | tee -a "$summary"
        grep -q '^rows_total=[1-9]' "$query_log" || fail "No rows returned. Check $query_log"
    fi
    exit 0
fi
if [[ $limit != 0 ]] && ! grep -q "^loaded $limit rows " "$dir/tsbs_load.log"; then
    fail "Loader did not load the requested number of rows"
fi
if [[ $workload != write-only ]]; then
    python3 - "$dir/k6_summary.json" <<'PY' | tee -a "$summary"
import json
import sys

with open(sys.argv[1], encoding="utf-8") as src:
    result = json.load(src)
check = result["root_group"]["checks"].get("status is 200", {})
if not check.get("passes"):
    raise SystemExit("No successful queries. Check k6_query.log and the start delay.")
hits = result["metrics"]["queries_with_data"]["count"]
print(f"queries_ok={check['passes']} queries_failed={check['fails']} queries_with_data={hits}")
if not hits:
    raise SystemExit("All queries returned empty results. Check the filters and time bounds.")
print(f"avg_http_ms={result['metrics']['http_req_duration']['avg']:.3f}")
print(f"avg_iteration_ms={result['metrics']['iteration_duration']['avg']:.3f}")
PY
fi
