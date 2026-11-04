// The single storage-facing port (see design §2.2).
//
// `ScanPort` is the one trait we keep behind an interface so the DataFusion side
// (table_provider / future streaming exec) never touches tsdb engine internals,
// and so the scan path can be exercised with a mock. It is object-safe on
// purpose: it returns an erased `Box<dyn Iterator>` rather than an associated
// type, so `Arc<dyn ScanPort>` compiles.

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use tokio_util::sync::CancellationToken;

use crate::error::PortError;

/// One scan request. Everything here is plain data + arrow + a generic
/// cancellation token; no DataFusion or tsdb-engine types cross this boundary.
pub struct ScanRequest {
    /// Measurement (table) name, UTF-8.
    pub measurement: String,
    /// The full (unprojected) output schema: `time | tags... | fields...`.
    pub output_schema: SchemaRef,
    /// Which partition (shard) to scan: `0..partition_count()`. Each partition
    /// reads exactly one shard so DataFusion can drive them concurrently and
    /// union the results. Single-shard deployments always pass `0`.
    pub partition: usize,
    /// Inclusive time bounds (nanoseconds) pushed down from the query's WHERE.
    /// Default to the full range (QL_MIN_TIME..=QL_MAX_TIME) when there is no
    /// time predicate; fed straight to `IteratorOptions.start_time/end_time`.
    pub start_time: i64,
    pub end_time: i64,
    /// AND-ed `tag = value` equalities pushed down to prune series at the TSI
    /// index. Plain data (not a DataFusion/ql Expr), mirroring how the time
    /// predicate crosses as bounds; the adapter builds the engine condition.
    /// Empty = no tag prune.
    pub tag_equals: Vec<(String, String)>,
    /// Soft cap on rows per emitted `RecordBatch`, read from the session's
    /// `datafusion.execution.batch_size` (default 8192). The scan flushes at
    /// this many rows OR `max_batch_bytes`, whichever comes first.
    pub batch_rows: usize,
    /// Soft cap on the estimated byte size of one emitted `RecordBatch`, read
    /// from the session's `reefs.max_batch_bytes`. Bounds peak memory for
    /// wide-row measurements, where a fixed row count would yield arbitrarily
    /// large batches. See `crate::config::ReefsExecConfig`.
    pub max_batch_bytes: usize,
    /// Cancellation signal wired into the engine's `IteratorOptions.interrupt`,
    /// so cancelling it aborts the in-flight merge mid-iteration (e.g. when the
    /// consuming DataFusion stream is dropped). A generic `tokio_util` primitive,
    /// not a DataFusion/tsdb type, so it does not breach the port boundary.
    pub interrupt: CancellationToken,
}

/// Produces `RecordBatch`es for one measurement, one partition (shard) at a time.
///
/// The returned iterator is synchronous because the underlying shard I/O is
/// blocking; the async/blocking seam (a non-tokio thread) lives on the
/// DataFusion side (`SeriesScanExec`). The iterator yields bounded chunks.
pub trait ScanPort: Send + Sync {
    /// Number of partitions (shards) this port can scan. The exec advertises this
    /// to DataFusion as its output partitioning; `req.partition` must be `< this`.
    fn partition_count(&self) -> usize;

    fn scan(
        &self,
        req: ScanRequest,
    ) -> Result<Box<dyn Iterator<Item = Result<RecordBatch, PortError>> + Send>, PortError>;
}
