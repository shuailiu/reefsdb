#!/usr/bin/env bash
# One TSBS load with optional concurrent k6 queries. Requires Bash 5.1+.
set -euo pipefail

usage() {
    echo "Usage: $0 {reefsdb|influxdb} {write-only|write-heavy|query-heavy} FILE.lp LIMIT" >&2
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
    write-heavy) workers=${WORKERS:-24}; vus=${K6_VUS:-8} ;;
    query-heavy) workers=${WORKERS:-8};  vus=${K6_VUS:-24} ;;
    *) usage ;;
esac
batch=${BATCH_SIZE:-3000}
[[ $workers =~ ^[1-9][0-9]*$ && $batch =~ ^[1-9][0-9]*$ ]] || fail "Invalid WORKERS or BATCH_SIZE"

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
    *) usage ;;
esac
url=${url%/}
[[ -x $loader ]] || fail "Missing executable $loader"

if [[ $workload != write-only ]]; then
    command -v k6 >/dev/null || fail "Install k6 to run mixed workloads"
    [[ $vus =~ ^[1-9][0-9]*$ ]] || fail "Invalid K6_VUS"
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
    duration=${K6_DURATION:-60m}
    delay=${START_DELAY_SEC:-3}
    export WINDOW_HOURS=${WINDOW_HOURS:-10} REQUEST_TIMEOUT=${REQUEST_TIMEOUT:-60s}
fi

results=${RESULTS_DIR:-"$bench/results"}
mkdir -p -- "$results"
dir=$(mktemp -d "$results/${engine}_${workload}_$(date +%Y%m%d_%H%M%S)_XXXXXX")
summary="$dir/summary.log"
{
    echo "log_dir=$dir"
    echo "engine=$engine url=$url workload=$workload"
    echo "file=$file limit=$limit workers=$workers batch_size=$batch"
    if [[ $workload != write-only ]]; then
        echo "data=$data k6_vus=$vus duration=$duration delay_sec=$delay timeout=$REQUEST_TIMEOUT"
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

"$loader" --urls="$url" --file="$file" --gzip=false --do-create-db=false \
    --batch-size="$batch" --workers="$workers" --limit="$limit" "${extra[@]}" \
    > "$dir/tsbs_load.log" 2>&1 &
writer=$!
writer_status=0
if [[ $workload == write-only ]]; then
    wait "$writer" || writer_status=$?
else
    sleep "$delay"
    kill -0 "$writer" 2>/dev/null || fail "Loader stopped before k6 started. Check $dir/tsbs_load.log"
    DATA="$data" TARGET_URL="$url" k6 run --quiet --no-usage-report \
        --vus "$vus" --duration "$duration" --summary-export "$dir/k6_summary.json" \
        "$bench/bench_scripts/k6_${engine}_query_random.js" > "$dir/k6_query.log" 2>&1 &
    reader=$!
    wait -n -p finished "$writer" "$reader" || writer_status=$?
    if [[ $finished == "$reader" ]]; then
        reader=''
        fail "k6 stopped before the load finished. Check $dir/k6_query.log and K6_DURATION"
    fi
fi
writer=''
echo "tsbs_exit_code=$writer_status" >> "$summary"
if [[ -n $reader ]]; then
    # Interrupt k6 so it prints its summary as soon as ingestion ends.
    reader_status=0
    kill -INT "$reader" 2>/dev/null || fail "k6 exited early. Check $dir/k6_query.log"
    wait "$reader" || reader_status=$?
    reader=''
    echo "k6_exit_code=$reader_status" >> "$summary"
    case $reader_status in
        0|105|130) ;;  # normal exit or our SIGINT
        *) fail "k6 failed. Check $dir/k6_query.log" ;;
    esac
fi
(( writer_status == 0 )) || fail "TSBS failed. Check $dir/tsbs_load.log"
grep '^loaded ' "$dir/tsbs_load.log" | tee -a "$summary"
if [[ $limit != 0 ]] && ! grep -q "^loaded $limit rows " "$dir/tsbs_load.log"; then
    fail "TSBS did not load the requested number of rows"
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
