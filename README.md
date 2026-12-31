# ReefsDB

This repository contains the source code of ReefsDB, originally presented in:

> [**ReefsDB: An Efficient Design and Implementation of Time-Series Store on SSDs**](https://dl.acm.org/doi/10.1145/3748777.3748783)

ReefsDB is a time-series storage engine written in Rust. It reimplements the core storage design of InfluxDB's TSM engine and extends it with a WiscKey-style key-value separation architecture for SSD-oriented storage.

The key-value separation design is inspired by:

> [**WiscKey: Separating Keys from Values in SSD-Conscious Storage**](https://dl.acm.org/doi/abs/10.1145/3033273)

ReefsDB stores time-series data blocks separately from compact metadata and indexes, providing an SSD-optimized storage engine for time-series workloads.

## FGCL Branch

This branch contains the implementation used for:

> **FGCL: Fine-Grained Cross-Level Compaction for SSD-Optimized Time-Series Stores**

This branch may no longer be actively maintained. Future development of ReefsDB will primarily continue on the `master` branch, which contains the standalone storage engine core.

## Build

```bash
git clone https://github.com/shuailiu/reefsdb.git
cd reefsdb
git checkout fgcl
cargo build --release
```

## FGCL benchmarks

The [benchmark guide](bench/README.md) covers the bundled TSBS tools, preparation
of the CPU-Only, Google and Alibaba datasets, and write-only, write-heavy and
query-heavy runs against ReefsDB, InfluxDB 2.x and Cassandra with Time Window
Compaction Strategy (TWCS). All three clients use the same line protocol files.
The guide lists input sizes and explains how to interpret the benchmark logs.

## License

ReefsDB is released under the Apache License 2.0. The bundled TSBS tools have
their own [MIT license](bench/bin/LICENSE).
