mod query_planner;

//use crate::query_planner::Planner;
use arrow::array::{ArrayRef, StringBuilder, StringViewBuilder, StructArray};
use arrow::datatypes::{Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use arrow_array::{Array, BooleanArray};
use async_trait::async_trait;
// use data_types::{Namespace, NamespaceId};
use datafusion::catalog::{CatalogProvider, SchemaProvider, Session};
use datafusion::common::arrow::array::StringArray;
use datafusion::common::arrow::datatypes::{DataType, Field, Schema as DatafusionSchema};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::{TableProviderFilterPushDown, UserDefinedLogicalNode};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::Expr;
// use datafusion_util::MemoryStream;
// use datafusion_util::config::DEFAULT_SCHEMA;
// use influxdb3_cache::distinct_cache::{DISTINCT_CACHE_UDTF_NAME, DistinctCacheFunction};
// use influxdb3_cache::last_cache::{LAST_CACHE_UDTF_NAME, LastCacheFunction};
// use influxdb3_catalog::catalog::{Catalog, DatabaseSchema, TableDefinition};
// use influxdb3_internal_api::query_executor::{QueryExecutor, QueryExecutorError};
// use influxdb3_processing_engine::ProcessingEngineManagerImpl;
// use influxdb3_sys_events::SysEventStore;
// use influxdb3_system_tables::{
//     AllSystemSchemaTablesProvider, SYSTEM_SCHEMA_NAME, SystemSchemaProvider,
// };
// use influxdb3_telemetry::store::TelemetryStore;
// use influxdb3_write::{ChunkFilter, WriteBuffer};
use query::{Extension, QueryDatabase, QueryNamespace};
// use query::exec::{Executor, IOxSessionContext, QueryConfig};
// use query::provider::ProviderBuilder;
// use query::query_log::QueryLog;
// use query::query_log::QueryText;
// use query::query_log::StateReceived;
// use query::query_log::{QueryCompletedToken, QueryLogEntries};
// use query::{QueryChunk, QueryNamespace};
// use iox_query_params::StatementParams;
// use iox_time::TimeProvider;
// use metric::Registry;
// use observability_deps::tracing::{debug, info};
use crate::query_planner::Planner;
use internal_api::query_executor::{QueryExecutor, QueryExecutorError};
use metric::Registry;
use query::exec::{Executor, IOxSessionContext, QueryConfig};
use query_df::catalog::ReefsSchemaProvider;
use query_df::table_provider::ReefsTableProvider;
use std::any::Any;
use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::{Arc, OnceLock};
use trace::span::{Span, SpanRecorder};
use trace::{ctx::SpanContext, span::MetaValue};
use tracing::{debug, info};
use tsdb::shard::Shard;
// use trace_http::ctx::RequestLogContext;
// use tracker::{
//     AsyncSemaphoreMetrics, InstrumentedAsyncOwnedSemaphorePermit, InstrumentedAsyncSemaphore,
// };

#[derive(Debug)]
pub struct QueryExecutorImpl {
    // catalog: Arc<Catalog>,
    // write_buffer: Arc<dyn WriteBuffer>,
    write_buffer: Arc<ReefsSchemaProvider>,
    exec: Arc<Executor>,
    datafusion_config: Arc<HashMap<String, String>>,
    // query_execution_semaphore: Arc<InstrumentedAsyncSemaphore>,
    // query_log: Arc<QueryLog>,
    // telemetry_store: Arc<TelemetryStore>,
    // sys_events_store: Arc<SysEventStore>,
    // started_with_auth: bool,
    // /// Uses `Arc<OnceLock<...>>` for post-construction initialization, since
    // /// ProcessingEngineManagerImpl requires a QueryExecutor reference to initialize.
    // processing_engine: Arc<OnceLock<Arc<ProcessingEngineManagerImpl>>>,
}
impl Clone for QueryExecutorImpl {
    fn clone(&self) -> Self {
        Self {
            // catalog: Arc::clone(&self.catalog),
            write_buffer: Arc::clone(&self.write_buffer),
            exec: Arc::clone(&self.exec),
            datafusion_config: Arc::clone(&self.datafusion_config),
            // query_execution_semaphore: Arc::clone(&self.query_execution_semaphore),
            // query_log: Arc::clone(&self.query_log),
            // telemetry_store: Arc::clone(&self.telemetry_store),
            // sys_events_store: Arc::clone(&self.sys_events_store),
            // started_with_auth: self.started_with_auth,
            // processing_engine: Arc::clone(&self.processing_engine),
        }
    }
}

#[derive(Debug)]
pub struct CreateQueryExecutorArgs {
    // pub catalog: Arc<Catalog>,
    pub write_buffer: Arc<ReefsSchemaProvider>,
    pub exec: Arc<Executor>,
    pub metrics: Arc<Registry>,
    // pub time_provider: Arc<dyn TimeProvider>,
    pub datafusion_config: Arc<HashMap<String, String>>,
    // pub query_log_size: usize,
    // pub telemetry_store: Arc<TelemetryStore>,
    // pub sys_events_store: Arc<SysEventStore>,
    // pub started_with_auth: bool,
    // pub max_concurrent_queries: usize,
}
impl QueryExecutorImpl {
    pub fn new(
        CreateQueryExecutorArgs {
            write_buffer,
            exec,
            metrics,
            datafusion_config,
        }: CreateQueryExecutorArgs,
    ) -> Self {
        Self {
            write_buffer,
            exec,
            datafusion_config,
        }
    }
}

#[async_trait]
impl QueryExecutor for QueryExecutorImpl {
    async fn query_sql(
        &self,
        database: &str,
        query: &str,
        // params: Option<StatementParams>,
        span_ctx: Option<SpanContext>,
        // external_span_ctx: Option<RequestLogContext>,
    ) -> Result<SendableRecordBatchStream, QueryExecutorError> {
        info!(%database, %query,  "executing sql query");
        let db = self.get_db_namespace(database, &span_ctx).await?;
        let span_ctxt = span_ctx
            .clone()
            .map(|span| span.child("query_database_sql"));
        let mut recorder = SpanRecorder::new(span_ctxt);
        recorder.set_metadata("query", MetaValue::String(query.to_string().into()));

        query_database_sql(db, query, span_ctx).await
    }

    fn show_databases(
        &self,
        include_deleted: bool,
    ) -> Result<SendableRecordBatchStream, QueryExecutorError> {
        unimplemented!()
    }

    async fn show_retention_policies(
        &self,
        database: Option<&str>,
        _span_ctx: Option<SpanContext>,
    ) -> Result<SendableRecordBatchStream, QueryExecutorError> {
        unimplemented!()
    }

    fn upcast(&self) -> Arc<dyn QueryDatabase + 'static> {
        unimplemented!()
    }
}

// NOTE: this method is separated out as it is called from a separate query executor
// implementation in Enterprise
async fn query_database_sql(
    db: Arc<dyn QueryNamespace>,
    query: &str,
    span_ctx: Option<SpanContext>,
) -> Result<SendableRecordBatchStream, QueryExecutorError> {
    // NOTE - we use the default query configuration on the IOxSessionContext here:
    let ctx = db.new_query_context(span_ctx, Default::default());
    let planner = Planner::new(&ctx);
    let query = query.to_string();

    // Perform query planning on a separate threadpool than the IO runtime that is servicing
    // this request by using `IOxSessionContext::run`.
    let plan = ctx
        .run(async move { planner.sql(query).await })
        .await
        .map_err(|_| QueryExecutorError::DatabaseNotFound {
            db_name: "".to_string(),
        })?;

    match ctx.execute_stream(Arc::clone(&plan)).await {
        Ok(query_results) => Ok(query_results),
        Err(err) => Err(QueryExecutorError::ExecuteStream(err)),
    }
}
// This implementation is for the Flight service
#[async_trait]
impl QueryDatabase for QueryExecutorImpl {
    async fn namespace(
        &self,
        name: &str,
        span: Option<Span>,
        // We expose the `system` tables by default in the monolithic versions of InfluxDB 3
        _include_debug_info_tables: bool,
    ) -> Result<Option<Arc<dyn QueryNamespace>>, DataFusionError> {
        let _span_recorder = SpanRecorder::new(span);
        // let db_schema = self.catalog.db_schema(name).ok_or_else(|| {
        //     DataFusionError::External(Box::new(QueryExecutorError::DatabaseNotFound {
        //         db_name: name.into(),
        //     }))
        // })?;
        // let system_schema_provider = Arc::new(SystemSchemaProvider::AllSystemSchemaTables(
        //     AllSystemSchemaTablesProvider::new(
        //         Arc::clone(&db_schema),
        //         Arc::clone(&self.query_log),
        //         Arc::clone(&self.write_buffer),
        //         Arc::clone(&self.sys_events_store),
        //         Arc::clone(&self.write_buffer.catalog()),
        //         self.started_with_auth,
        //         self.processing_engine.get().cloned(),
        //     ),
        // ));
        Ok(Some(Arc::new(Database::new(CreateDatabaseArgs {
            // db_schema,
            write_buffer: Arc::clone(&self.write_buffer),
            exec: Arc::clone(&self.exec),
            datafusion_config: Arc::clone(&self.datafusion_config),
            // query_log: Arc::clone(&self.query_log),
            // system_schema_provider,
        }))))
    }
}

#[derive(Debug, Clone)]
pub struct Database {
    // db_schema: Arc<DatabaseSchema>,
    // write_buffer: Arc<Shard>,
    exec: Arc<Executor>,
    datafusion_config: Arc<HashMap<String, String>>,
    // query_log: Arc<QueryLog>,
    // system_schema_provider: Arc<SystemSchemaProvider>,
    write_buffer: Arc<ReefsSchemaProvider>,
}
#[derive(Debug)]
pub struct CreateDatabaseArgs {
    // db_schema: Arc<DatabaseSchema>,
    // write_buffer: Arc<Shard>,
    exec: Arc<Executor>,
    datafusion_config: Arc<HashMap<String, String>>,
    // query_log: Arc<QueryLog>,
    // system_schema_provider: Arc<SystemSchemaProvider>,
    write_buffer: Arc<ReefsSchemaProvider>,
}

impl Database {
    pub fn new(
        CreateDatabaseArgs {
            write_buffer,
            exec,
            datafusion_config,
        }: CreateDatabaseArgs,
    ) -> Self {
        Self {
            write_buffer,
            exec,
            datafusion_config,
        }
    }

    fn from_namespace(db: &Self) -> Self {
        Self {
            write_buffer: Arc::clone(&db.write_buffer),
            exec: Arc::clone(&db.exec),
            datafusion_config: Arc::clone(&db.datafusion_config),
        }
    }

    async fn query_table(
        &self,
        table_name: &str,
    ) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        // let table_name: Arc<str> = table_name.into();
        // self.db_schema
        //     .table_definition(Arc::clone(&table_name))
        //     .map(|table_def| {
        //         Arc::new(QueryTable {
        //             db_schema: Arc::clone(&self.db_schema),
        //             table_def,
        //             write_buffer: Arc::clone(&self.write_buffer),
        //         })
        //     })

        // Arc::new(QueryTable {
        //     write_buffer: Arc::clone(&self.write_buffer),
        // })

        self.write_buffer.table(table_name).await
    }
}

#[async_trait]
impl QueryNamespace for Database {
    fn retention_time_ns(&self) -> Option<i64> {
        None
    }

    fn new_query_context(
        &self,
        span_ctx: Option<SpanContext>,
        _config: Option<&QueryConfig>,
    ) -> IOxSessionContext {
        let mut cfg = self
            .exec
            .new_session_config()
            .with_default_catalog(Arc::new(Self::from_namespace(self)))
            .with_span_context(span_ctx)
            // Register the `reefs.*` config namespace so the scan can read
            // `reefs.max_batch_bytes` (and an operator can override it via the
            // `datafusion_config` map below, same as `batch_size`).
            .with_extension(query_df::config::ReefsExecConfig::default());

        for (k, v) in self.datafusion_config.as_ref() {
            cfg = cfg.with_config_option(k, v);
        }

        let ctx = cfg.build();
        ctx
    }

    fn new_extended_query_context(
        &self,
        _extension: Option<Arc<dyn Extension + 'static>>,
        _span_ctx: Option<SpanContext>,
        _query_config: Option<&QueryConfig>,
    ) -> IOxSessionContext {
        unimplemented!();
    }
}

impl CatalogProvider for Database {
    fn as_any(&self) -> &dyn Any {
        self as &dyn Any
    }

    fn schema_names(&self) -> Vec<String> {
        debug!("Database as CatalogProvider::schema_names");
        vec![]
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        debug!(schema_name = %name, "Database as CatalogProvider::schema");
        // match name {
        //     DEFAULT_SCHEMA => Some(Arc::new(Self::from_namespace(self))),
        //     SYSTEM_SCHEMA_NAME => Some(Arc::clone(&self.system_schema_provider) as _),
        //     _ => None,
        // }
        Some(Arc::new(Self::from_namespace(self)))
    }
}

#[async_trait]
impl SchemaProvider for Database {
    fn as_any(&self) -> &dyn Any {
        self as &dyn Any
    }

    fn table_names(&self) -> Vec<String> {
        // let mut names = self
        //     .db_schema
        //     .table_names()
        //     .iter()
        //     .map(|t| t.to_string())
        //     .collect::<Vec<_>>();
        // names.sort();
        // names

        self.write_buffer.table_names()
    }

    async fn table(
        &self,
        table_name: &str,
    ) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        self.query_table(table_name).await
    }

    fn table_exist(&self, name: &str) -> bool {
        //self.db_schema.table_name_to_id(name).is_some()
        self.write_buffer.table_exist(name)
    }
}

#[derive(Debug)]
pub struct QueryTable {
    // db_schema: Arc<DatabaseSchema>,
    // table_def: Arc<TableDefinition>,
    write_buffer: Arc<Shard>,
}

impl QueryTable {
    // fn chunks(
    //     &self,
    //     ctx: &dyn Session,
    //     projection: Option<&Vec<usize>>,
    //     filters: &[Expr],
    //     _limit: Option<usize>,
    // ) -> Result<Vec<Arc<dyn QueryChunk>>, DataFusionError> {
    //     let mut buffer_filter = ChunkFilter::new(&self.table_def, filters)
    //         .map_err(|error| DataFusionError::External(Box::new(error)))?;
    //
    //     let catalog = self.write_buffer.catalog();
    //     let retention_period_cutoff = match self
    //         .db_schema
    //         .get_retention_period_cutoff_ts_nanos(catalog.time_provider())
    //     {
    //         Some(time) => time,
    //         None => {
    //             return self.write_buffer.get_table_chunks(
    //                 Arc::clone(&self.db_schema),
    //                 Arc::clone(&self.table_def),
    //                 &buffer_filter,
    //                 projection,
    //                 ctx,
    //             );
    //         }
    //     };
    //
    //     buffer_filter.time_lower_bound_ns = buffer_filter
    //         .time_lower_bound_ns
    //         .map(|lb| lb.max(retention_period_cutoff))
    //         .or(Some(retention_period_cutoff));
    //
    //     self.write_buffer.get_table_chunks(
    //         Arc::clone(&self.db_schema),
    //         Arc::clone(&self.table_def),
    //         &buffer_filter,
    //         projection,
    //         ctx,
    //     )
    // }
}

#[async_trait]
impl TableProvider for QueryTable {
    fn as_any(&self) -> &dyn Any {
        self as &dyn Any
    }

    fn schema(&self) -> SchemaRef {
        //self.table_def.schema.as_arrow()
        SchemaRef::from(Schema::empty())
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::common::Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        ctx: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        // let filters = filters.to_vec();
        // debug!(
        //     ?projection,
        //     ?filters,
        //     ?limit,
        //     "QueryTable as TableProvider::scan"
        // );
        // let mut builder = ProviderBuilder::new(
        //     Arc::clone(&self.table_def.table_name),
        //     self.table_def.schema.clone(),
        // );
        //
        // let chunks = self.chunks(ctx, projection, &filters, limit)?;
        // for chunk in chunks {
        //     builder = builder.add_chunk(chunk);
        // }
        //
        // // NOTE: this build method is, at time of writing, infallible, but handle the error anyway.
        // let provider = builder
        //     .build()
        //     .map_err(|e| DataFusionError::Internal(format!("unexpected error: {e:?}")))?;
        //
        // provider.scan(ctx, projection, &filters, limit).await

        unimplemented!()
    }
}
