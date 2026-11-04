// DataFusion `SchemaProvider` over the shard backend (design §13).
//
// This replaces the per-request "register every measurement" loop. A `/search`
// used to build a `TableProvider` for EVERY measurement on EVERY request (even a
// query touching one table). Here measurements resolve LAZILY: the SQL planner
// calls `table(name)` only for the tables a query actually references, so we
// build just those providers.
//
// Resolution is always live (no stale cache): `table_names` / `table` read the
// backend's current metadata each call, so measurements/fields that appear after
// the schema is installed are still visible. The metadata methods do no tokio
// `block_on`, so they are safe to call from this async trait on a worker thread.

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::{SchemaProvider, TableProvider};
use datafusion::error::{DataFusionError, Result as DFResult};

use crate::adapter::ShardBackend;
use crate::scan::ScanPort;
use crate::schema;
use crate::table_provider::ReefsTableProvider;

/// Lazily resolves measurements to `ReefsTableProvider`s, backed by a set of
/// shards (see [`ShardBackend`]).
pub struct ReefsSchemaProvider {
    backend: Arc<ShardBackend>,
}

impl ReefsSchemaProvider {
    pub fn new(backend: Arc<ShardBackend>) -> Self {
        Self { backend }
    }

    /// Returns the first shard held by the backend.
    pub fn shard(&self) -> &Arc<tsdb::shard::Shard> {
        self.backend.first_shard()
    }

    /// Builds the `TableProvider` for one measurement, or `None` if it has no
    /// fields (no usable schema yet).
    fn build_table(&self, name: &str) -> DFResult<Option<Arc<dyn TableProvider>>> {
        let (fields, dims) = self
            .backend
            .field_dimensions(name)
            .map_err(DataFusionError::from)?;
        if fields.is_empty() {
            return Ok(None);
        }
        let schema = schema::build_schema(&fields, &dims);
        // `.clone()` (not `Arc::clone`) so the unsize coercion lands on the
        // result; `Arc::clone(&self.backend)` would infer the arg as
        // `&Arc<dyn ScanPort>` and fail.
        let port: Arc<dyn ScanPort> = self.backend.clone();
        let provider = ReefsTableProvider::new(port, name.to_string(), schema, dims);
        Ok(Some(Arc::new(provider) as Arc<dyn TableProvider>))
    }
}

impl fmt::Debug for ReefsSchemaProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReefsSchemaProvider")
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl SchemaProvider for ReefsSchemaProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn table_names(&self) -> Vec<String> {
        // The trait method is infallible; surface a metadata error as an empty
        // list rather than a panic.
        self.backend.measurement_names().unwrap_or_default()
    }

    async fn table(&self, name: &str) -> DFResult<Option<Arc<dyn TableProvider>>> {
        // The work is synchronous metadata reads (no tokio block_on); building it
        // here is safe on a worker thread.
        self.build_table(name)
    }

    fn table_exist(&self, name: &str) -> bool {
        self.backend
            .measurement_names()
            .map(|names| names.iter().any(|n| n == name))
            .unwrap_or(false)
    }
}
