#!/usr/bin/env bash
# Prepare one complete FGCL input in a caller-selected directory.
set -euo pipefail

if [[ $# != 2 || ! $1 =~ ^(alibaba|google|cpu-only)$ ]]; then
    echo "Usage: $0 {alibaba|google|cpu-only} DATA_DIR" >&2
    exit 2
fi

here=$(cd -- "$(dirname -- "$0")" && pwd)
mkdir -p -- "$2"
cd -- "$2"

# Keep partial downloads resumable, separate from complete input files.
download() {
    local url=$1 path=$2
    if [[ ! -s $path ]]; then
        wget -c --retry-connrefused --tries=0 --timeout=50 -O "$path.part" "$url"
        mv -- "$path.part" "$path"
    fi
}

case "$1" in
    alibaba) lp=alibaba_machine_usage_300m.lp ;;
    google) lp=google_task_usage_20files.lp ;;
    cpu-only) lp=influx_data_1000host_10field_1s_1day.lp ;;
esac
if [[ -e $lp ]]; then
    echo "Output already exists: $PWD/$lp. Use another directory or move the file." >&2
    exit 1
fi

case "$1" in
    alibaba)
        if [[ ! -s machine_usage.csv ]]; then
            download https://aliopentrace.oss-cn-beijing.aliyuncs.com/v2018Traces/machine_usage.tar.gz machine_usage.tar.gz
            tar -xOzf machine_usage.tar.gz machine_usage.csv > machine_usage.csv.part
            mv machine_usage.csv.part machine_usage.csv
        fi
        python3 "$here/convert_alibaba_machine_usage_to_lp.py" --input machine_usage.csv --output "$lp.part"
        ;;
    google)
        mkdir -p source_data
        for ((i = 0; i < 20; i++)); do
            printf -v name 'part-%05d-of-00500.csv.gz' "$i"
            download "https://storage.googleapis.com/clusterdata-2011-2/task_usage/$name" "source_data/$name"
        done
        python3 "$here/convert_google_to_lp.py" --input-dir source_data --output "$lp.part"
        ;;
    cpu-only)
        "$here/../bin/tsbs_generate_data" \
            --format=influx --use-case=cpu-only --seed=123 --scale=1000 \
            --max-metric-count=10 --log-interval=1s \
            --timestamp-start=2026-01-01T00:00:00Z \
            --timestamp-end=2026-01-02T00:00:00Z > "$lp.part"
        ;;
esac
if [[ ! -s $lp.part ]]; then
    echo "Empty output for $1" >&2
    exit 1
fi
mv -- "$lp.part" "$lp"
echo "Prepared $PWD/$lp"
