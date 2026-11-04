// Query-execution config that the storage scan reads from the session.
//
// DataFusion's built-in `datafusion.execution.batch_size` bounds an output
// `RecordBatch` by ROW COUNT only. A fixed row count ignores row WIDTH: a
// measurement with many/long string fields produces a far larger batch than one
// with a single integer field, so peak scan memory swings with the schema. This
// extension adds the missing BYTE budget; the scan flushes a batch as soon as
// EITHER bound is hit, so peak memory stays bounded regardless of row width.
//
// Both knobs come from the upper layer the same way: `batch_size` via the
// standard `datafusion.execution.batch_size`, this one via the `reefs.*`
// namespace. `query_executor::new_query_context` registers this extension's
// default, so an operator can override `reefs.max_batch_bytes` through the same
// `datafusion_config` map that feeds `batch_size` — neither value is hard-coded
// in the scan operator.

use datafusion::config::ConfigExtension;

/// Default byte budget for one output `RecordBatch`. Also the fallback used when
/// the `reefs` extension is not registered on the session (e.g. the
/// `install_schema` test path, which builds a bare `SessionContext`).
pub const DEFAULT_MAX_BATCH_BYTES: usize = 1024 * 1024;

datafusion::common::extensions_options! {
    /// ReefsDB-specific execution options, namespaced `reefs.*`.
    pub struct ReefsExecConfig {
        /// Soft upper bound, in bytes, on a single output `RecordBatch`. The scan
        /// flushes as soon as EITHER the row count reaches
        /// `datafusion.execution.batch_size` OR the accumulated estimated size
        /// reaches this. The size is ESTIMATED (sum of per-value sizes: 8 bytes
        /// for fixed-width types, 1 for bool, UTF-8 byte length for strings and
        /// tags; Arrow offset/validity padding is ignored), so a real batch may
        /// be modestly larger. At least one row is always emitted, so a single
        /// oversized row still makes progress.
        pub max_batch_bytes: usize, default = 1024 * 1024
    }
}

impl ConfigExtension for ReefsExecConfig {
    const PREFIX: &'static str = "reefs";
}
