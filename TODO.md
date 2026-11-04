1. improve series_set benchmark performance;
2. improve hll benchmark performance;
3. improve bench_log_file_add_series_list、run_measurement_has_series_benchmarks
4. WaitGroup needs async ?
5. WAL must be re-write (including benchmark).
6. tsm1/cache benchmark, how to bench parallel ?
7. close file before rename on Windows ?
8. SyncDir ?
9. std::ptr::copy -> split_at_mut and copy_from_slice ?
10. optimize extend_from_slice / extend
11. when encode values, use unsafe raw pointer to avoid bounds checking
12. REEFSDB_SERIES_TYPE_CHECK_ENABLED -> impl raidx tree
13. Eable SIMD: https://github.com/RoDmitry/atoi_simd