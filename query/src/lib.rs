pub mod analyzer;
pub mod exec;
pub mod extension;
pub mod frontend;
pub mod logical_optimizer;
mod memory_pool;
pub mod physical_optimizer;

use crate::exec::context::QueryConfig;
use arrow::{
    datatypes::{DataType, Field, SchemaRef},
    record_batch::RecordBatch,
};
use async_trait::async_trait;
use datafusion::{
    common::not_impl_err,
    error::DataFusionError,
    physical_plan::{SendableRecordBatchStream, Statistics},
    prelude::SessionContext,
};
use exec::IOxSessionContext;
pub use extension::Extension;
use futures::TryStreamExt;
use std::{
    any::Any,
    fmt::Debug,
    sync::{Arc, LazyLock},
};
use trace::{ctx::SpanContext, span::Span};

/// `QueryNamespace` is the main trait implemented by the IOx subsystems that store actual data.
///
/// Namespaces store data organized by partitions and each partition stores data in Chunks.
pub trait QueryNamespace: Debug + Send + Sync {
    /// Retention cutoff time.
    ///
    /// This gives the timestamp (NOT the duration) at which data should be cut off. This should result in an additional
    /// filter of the following form:
    ///
    /// ```text
    /// time >= retention_time_ns
    /// ```
    ///
    /// Returns `None` if now retention policy was defined.
    fn retention_time_ns(&self) -> Option<i64>;

    // /// Record that particular type of query was run / planned
    // fn record_query(
    //     &self,
    //     span_ctx: Option<&SpanContext>,
    //     query_type: &'static str,
    //     query_text: QueryText,
    //     query_params: StatementParams,
    //     auth_id: Option<String>,
    // ) -> QueryCompletedToken<StateReceived>;

    /// Returns a new execution context suitable for running queries
    fn new_query_context(
        &self,
        span_ctx: Option<SpanContext>,
        query_config: Option<&QueryConfig>,
    ) -> IOxSessionContext {
        self.new_extended_query_context(None, span_ctx, query_config)
    }

    /// Returns a new execution context suitable for running queries
    /// with a particular extension.
    fn new_extended_query_context(
        &self,
        extension: Option<Arc<dyn Extension>>,
        span_ctx: Option<SpanContext>,
        query_config: Option<&QueryConfig>,
    ) -> IOxSessionContext;
}

/// Trait that allows the query engine (which includes flight and storage/InfluxRPC) to access a
/// virtual set of namespaces.
///
/// This is the only entry point for the query engine. This trait and the traits reachable by it (e.g.
/// [`QueryNamespace`]) are the only way to access the catalog and payload data.
#[async_trait]
pub trait QueryDatabase: Debug + Send + Sync + 'static {
    /// Get namespace if it exists.
    ///
    /// System tables may contain debug information depending on `include_debug_info_tables`.
    async fn namespace(
        &self,
        name: &str,
        span: Option<Span>,
        include_debug_info_tables: bool,
    ) -> Result<Option<Arc<dyn QueryNamespace>>, DataFusionError>;

    // /// List all namespaces
    // async fn list_namespaces(
    //     &self,
    //     _span: Option<Span>,
    // ) -> Result<Vec<Namespace>, DataFusionError> {
    //     not_impl_err!("QueryDatabase::list_namespaces is only used in InfluxDB 3 Core/Enterprise")
    // }
    //
    // /// Acquire concurrency-limiting execution semaphore
    // async fn acquire_execution_semaphore(
    //     &self,
    //     span: Option<Span>,
    // ) -> InstrumentedAsyncOwnedSemaphorePermit;
    //
    // /// Return the query log entries
    // fn query_log(&self) -> QueryLogEntries;
}
