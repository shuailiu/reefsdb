# ReefsDB

This repository contains the source code of ReefsDB, originally presented in:

> [**ReefsDB: An Efficient Design and Implementation of Time-Series Store on SSDs**](https://dl.acm.org/doi/10.1145/3748777.3748783)

ReefsDB is a time-series storage engine written in Rust. It reimplements the core storage design of InfluxDB's TSM engine and extends it with a WiscKey-style key-value separation architecture for SSD-oriented storage.

The key-value separation design is inspired by:

> [**WiscKey: Separating Keys from Values in SSD-Conscious Storage**](https://dl.acm.org/doi/abs/10.1145/3033273)

ReefsDB stores time-series data blocks separately from compact metadata and indexes, providing an SSD-optimized storage engine for time-series workloads.

## Build

```bash
git clone https://github.com/shuailiu/reefsdb.git
cd reefsdb
cargo build --release
```

## License

ReefsDB is released under the Apache License 2.0.