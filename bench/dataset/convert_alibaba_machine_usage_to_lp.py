#!/usr/bin/env python3
"""Convert Alibaba 2018 machine_usage rows to the FGCL line protocol layout."""

import argparse
import csv
import math
from datetime import datetime, timezone

BASE_NS = int(datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp()) * 1_000_000_000
MACHINE_BUCKETS = 2000
FIELDS = (
    (2, "cpu_util_percent"),
    (3, "mem_util_percent"),
    (6, "net_in"),
    (7, "net_out"),
    (8, "disk_io_percent"),
)


def convert(source, output, limit):
    groups = points = 0
    for row in csv.reader(source):
        if len(row) < 9:
            continue
        try:
            timestamp = BASE_NS + int(float(row[1])) * 1_000_000_000
        except (ValueError, OverflowError):
            continue

        # Round-robin per nonempty row. All its fields share a bucket.
        bucket = groups % MACHINE_BUCKETS
        before = points
        for column, field in FIELDS:
            try:
                value = float(row[column])
            except ValueError:
                continue
            if not math.isfinite(value):
                continue
            output.write(f"alibaba_machine_usage,machine_bucket={bucket} {field}={value} {timestamp}\n")
            points += 1
            if points == limit:
                return points
        if points > before:
            groups += 1
    return points


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default="machine_usage.csv")
    parser.add_argument("--output", default="alibaba_machine_usage_300m.lp")
    parser.add_argument("--limit", type=int, default=300_000_000, help="maximum LP lines")
    args = parser.parse_args()
    if args.limit <= 0:
        parser.error("--limit must be positive")

    with open(args.input, newline="", encoding="utf-8") as source, \
            open(args.output, "w", encoding="utf-8", buffering=64 * 1024 * 1024) as output:
        points = convert(source, output, args.limit)
    print(f"Wrote {points:,} lines to {args.output}")
    if points < args.limit:
        raise SystemExit(f"Input ended before the requested {args.limit:,} lines")


if __name__ == "__main__":
    main()
