#!/usr/bin/env python3
"""Convert consecutive Google task_usage parts to the FGCL line protocol layout."""

import argparse
import csv
import gzip
import math
from pathlib import Path

MACHINE_BUCKETS = 1000
FLOAT_FIELDS = (
    (5, "cpu_rate"),
    (6, "canonical_memory_usage"),
    (7, "assigned_memory_usage"),
    (8, "unmapped_page_cache"),
    (9, "total_page_cache"),
    (10, "maximum_memory_usage"),
    (11, "disk_io_time"),
    (12, "local_disk_space_usage"),
    (13, "maximum_cpu_rate"),
    (14, "maximum_disk_io_time"),
    (15, "cpi"),
    (16, "mai"),
    (17, "sample_portion"),
    (19, "sampled_cpu_usage"),
)


def number(text):
    try:
        value = float(text)
    except ValueError:
        return 0.0
    return value if math.isfinite(value) else 0.0


def convert(parts, output):
    groups = 0
    for part in parts:
        print(f"Processing {part}", flush=True)
        with gzip.open(part, "rt", newline="", encoding="utf-8") as source:
            for row in csv.reader(source):
                if len(row) < 20:
                    continue
                timestamp = int(number(row[0])) * 1000  # microseconds to nanoseconds
                # Keep the rotation across part boundaries, starting at bucket 1.
                prefix = f"task_usage,machine_bucket={groups % MACHINE_BUCKETS + 1}"
                for column, field in FLOAT_FIELDS:
                    output.write(f"{prefix} {field}={number(row[column])} {timestamp}\n")
                output.write(f"{prefix} aggregation_type={int(number(row[18]))}i {timestamp}\n")
                groups += 1
    return groups * (len(FLOAT_FIELDS) + 1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, default=Path("source_data"))
    parser.add_argument("--output", default="google_task_usage_20files.lp")
    parser.add_argument("--parts", type=int, default=20, help="number of parts starting at 00000")
    args = parser.parse_args()
    if not 1 <= args.parts <= 20:
        parser.error("--parts must be in 1..20")
    parts = [args.input_dir / f"part-{i:05d}-of-00500.csv.gz" for i in range(args.parts)]
    for part in parts:
        if not part.is_file():
            parser.error(f"missing part: {part}")

    with open(args.output, "w", encoding="utf-8", buffering=64 * 1024 * 1024) as output:
        points = convert(parts, output)
    if not points:
        raise SystemExit("No valid task_usage rows")
    print(f"Wrote {points:,} lines to {args.output}")


if __name__ == "__main__":
    main()
