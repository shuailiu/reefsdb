use std::{path::Path, sync::Arc};

use crate::{
    db::{DrainWaitOutcome, LeasedFloatIterator, LeasedQueryIterator, ReefsDb},
    query::{
        query_iterator,
        storage_ir::{
            ColumnKind, ColumnRef, MeasurementRef, OutputOrder, SeriesProjection,
            StorageProjection, StorageScan, TimeOrder, TimeRange,
        },
    },
    runtime::execution::{DefaultTokioExecutor, DefaultTokioExecutorOptions, ExecutorRef},
    series::{MEASUREMENT_SCHEMA_FILE_NAME, MeasurementSchemaRegistry, series_file::SeriesFile},
    storage::{EngineOptions, StorageOptions, active_cursor as iterator},
};

fn test_executor() -> ExecutorRef {
    Arc::new(DefaultTokioExecutor::new(DefaultTokioExecutorOptions::default()).unwrap())
}

fn open_series_file(path: &Path, executor: ExecutorRef) -> Arc<SeriesFile> {
    let mut series_file = SeriesFile::new_with_executor(path, executor);
    series_file.open().unwrap();
    Arc::new(series_file)
}

fn open_reefsdb(root: &Path, series_file: Arc<SeriesFile>, executor: ExecutorRef) -> Arc<ReefsDb> {
    let measurement_schemas = Arc::new(
        MeasurementSchemaRegistry::open(series_file.path().join(MEASUREMENT_SCHEMA_FILE_NAME))
            .unwrap(),
    );
    let mut options =
        EngineOptions::new_with_executor(StorageOptions::default(), Arc::clone(&executor));
    options.shard_id = 7;
    options.compaction_disabled = true;
    options.monitor_disabled = true;
    options.config.wal_dir = root.join("wal").to_string_lossy().into_owned();
    let reefsdb = Arc::new(
        ReefsDb::new_with_executor(
            root.join("data"),
            root.join("wal"),
            root.join("vlog"),
            root.join("vlog_index_wal"),
            series_file,
            measurement_schemas,
            options,
            executor,
        )
        .unwrap(),
    );
    reefsdb.open().unwrap();
    reefsdb
}

fn value_scan() -> StorageScan {
    let value = ColumnRef::new("value", ColumnKind::Field(Some(crate::models::FLOAT)));
    StorageScan {
        measurement: MeasurementRef::new("cpu"),
        projection: StorageProjection {
            primary_column: Some(value.clone()),
            returned_columns: vec![value],
            row_domain_columns: Vec::new(),
            series: SeriesProjection::new(vec!["host".to_string()], vec!["host".to_string()]),
        },
        time_range: TimeRange::all(),
        predicate: None,
        time_order: TimeOrder::Ascending,
        output_order: OutputOrder::TimeOrdered,
        execution: Default::default(),
        cancellation: None,
    }
}

macro_rules! try_float_iterator {
    ($iterator:expr, $ty:ty) => {
        match $iterator.try_downcast_float::<$ty>() {
            Ok(iterator) => return iterator,
            Err(iterator) => iterator,
        }
    };
}

fn float_iterator(iterator: LeasedQueryIterator) -> LeasedFloatIterator {
    let iterator = try_float_iterator!(iterator, query_iterator::FloatMergeIter);
    let iterator = try_float_iterator!(iterator, query_iterator::FloatInterruptIter);
    let iterator = try_float_iterator!(iterator, query_iterator::FloatLimitIter);
    let iterator = try_float_iterator!(iterator, query_iterator::FloatSortedMergeIter);
    let iterator = try_float_iterator!(iterator, iterator::FloatIter);
    let _iterator = try_float_iterator!(iterator, iterator::FloatLimitIter);
    panic!("unexpected float iterator type")
}

fn scan_values(reefsdb: &Arc<ReefsDb>) -> Vec<(i64, f64)> {
    let iterator = reefsdb
        .create_storage_iterator(value_scan())
        .unwrap()
        .unwrap();
    let mut iterator = float_iterator(iterator);
    let values = std::iter::from_fn(|| query_iterator::FloatIterator::next(&mut iterator))
        .map(|point| (point.time(), point.value()))
        .collect();
    query_iterator::QueryIterator::close(&mut iterator);
    values
}

#[test]
fn standalone_reefsdb_write_scan_snapshot_reopen_and_delete() {
    let root = tempfile::tempdir().unwrap();
    let executor = test_executor();
    let series_path = root.path().join("_series");
    let series_file = open_series_file(&series_path, Arc::clone(&executor));
    let reefsdb = open_reefsdb(root.path(), Arc::clone(&series_file), Arc::clone(&executor));
    let (mut points, _) = crate::models::points::parse_points_string(
        "cpu,host=a value=1.0 10\ncpu,host=a value=2.0 20\ncpu,host=a value=3.0 30",
    )
    .unwrap();
    reefsdb.write_points(&mut points).unwrap();
    assert_eq!(reefsdb.measurement_names().unwrap(), vec![b"cpu".to_vec()]);
    let schema = reefsdb.measurement_schema("cpu").unwrap().unwrap();
    assert_eq!(
        schema.tag_keys().iter().cloned().collect::<Vec<_>>(),
        vec!["host"]
    );
    assert_eq!(schema.fields().get("value"), Some(&crate::models::FLOAT));
    assert_eq!(scan_values(&reefsdb), vec![(10, 1.0), (20, 2.0), (30, 3.0)]);

    let snapshot = reefsdb.create_snapshot(false).unwrap();
    assert!(snapshot.exists());
    reefsdb.close().unwrap();
    series_file.close().unwrap();

    let reopened_series_file = open_series_file(&series_path, Arc::clone(&executor));
    let reopened = open_reefsdb(root.path(), Arc::clone(&reopened_series_file), executor);
    assert_eq!(reopened.measurement_schema("cpu").unwrap(), Some(schema));
    assert_eq!(
        scan_values(&reopened),
        vec![(10, 1.0), (20, 2.0), (30, 3.0)]
    );

    reopened
        .delete_series_range_by_measurement(
            b"cpu",
            Some(|_name: &[u8], _tags: &crate::models::Tags| (15, 25, true)),
        )
        .unwrap();
    assert_eq!(scan_values(&reopened), vec![(10, 1.0), (30, 3.0)]);

    reopened.close().unwrap();
    reopened_series_file.close().unwrap();
}

#[test]
fn standalone_reefsdb_compaction_and_lifecycle_facades() {
    let root = tempfile::tempdir().unwrap();
    let executor = test_executor();
    let series_file = open_series_file(&root.path().join("_series"), Arc::clone(&executor));
    let reefsdb = open_reefsdb(root.path(), Arc::clone(&series_file), executor);

    reefsdb.set_compactions_enabled(false);
    reefsdb.set_compactions_enabled(true);
    reefsdb.schedule_full_compaction().unwrap();

    let lease = reefsdb.acquire_operation().unwrap();
    let lease_clone = lease.clone();
    assert_eq!(reefsdb.active_operation_count(), 1);
    reefsdb.begin_retention_drain();
    assert!(reefsdb.acquire_operation().is_err());
    assert!(lease.measurement_names().unwrap().is_empty());
    drop(lease);
    assert_eq!(reefsdb.active_operation_count(), 1);
    drop(lease_clone);
    assert_eq!(reefsdb.active_operation_count(), 0);
    assert_eq!(
        reefsdb.wait_for_drain(None, || false),
        DrainWaitOutcome::Drained
    );
    reefsdb.close_after_drain().unwrap();
    series_file.close().unwrap();
}
