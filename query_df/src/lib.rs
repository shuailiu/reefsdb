// query_df — the DataFusion integration layer for ReefsDB.
//
// This is the only crate that depends on DataFusion. It exposes the storage
// (tsdb) to DataFusion through a small, decoupled set of modules:
//   * `error`          — error boundary (PortError / Error -> DataFusionError).
//   * `scan`           — the one storage port (`ScanPort`) + `ScanRequest`.
//   * `schema`         — single-source Arrow schema (delegates to tsdb::metadata).
//   * `adapter`        — the only module touching tsdb engine internals; wraps a
//                        shard, implements `ScanPort`, pivots merged iterators
//                        into a tag-aware RecordBatch.
//   * `table_provider` — DataFusion `TableProvider`, datafusion-side only.
//
// See .claude/design/datafusion-integration.md (second part) for the full
// architecture and the ADRs behind these boundaries.
//
// `predicate` does time/tag push-down (P2.1/P2.4a); `exec` streams via
// `SeriesScanExec` (P2.2) with per-shard partitioning (T1); `catalog` resolves
// measurements lazily via a `SchemaProvider` (vs the old per-request register
// loop). Still deferred: bounded-peak streaming-merge pivot (P2.x).

pub mod adapter;
pub mod catalog;
pub mod config;
pub mod error;
pub mod exec;
pub mod predicate;
pub mod scan;
pub mod schema;
pub mod table_provider;

use std::sync::Arc;

use datafusion::prelude::SessionContext;
use tsdb::shard::{Shard, Shards};

use crate::adapter::ShardBackend;
use crate::catalog::ReefsSchemaProvider;
use crate::error::{Error, PortError};

/// Installs a lazy `SchemaProvider` over `shards` as the default (`public`)
/// schema of `ctx`, so any `FROM <measurement>` resolves on demand.
///
/// This replaces the old per-request "register every measurement" loop: only the
/// tables a query references get a `TableProvider` built. Metadata is the
/// cross-shard union and each table scans one partition per shard. Install once
/// and reuse the `SessionContext` across requests — resolution stays live, so
/// measurements that appear later are still visible.
pub fn install_schema(ctx: &SessionContext, shards: Vec<Arc<Shard>>) -> Result<(), Error> {
    let backend = Arc::new(ShardBackend::new(Shards(shards)));
    let schema_provider = Arc::new(ReefsSchemaProvider::new(backend));

    let catalog = ctx.catalog("datafusion").ok_or_else(|| {
        Error::from(PortError::storage(
            "default catalog 'datafusion' is missing",
        ))
    })?;
    catalog
        .register_schema("public", schema_provider)
        .map_err(|e| Error::from(PortError::storage(e)))?;

    Ok(())
}
