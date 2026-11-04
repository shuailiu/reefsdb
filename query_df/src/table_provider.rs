// DataFusion `TableProvider` for one measurement.
//
// This is the DataFusion-facing half: it knows nothing about tsdb engine types.
// It translates the query's filters into a pushed-down time range (P2.1) and
// builds the streaming physical `SeriesScanExec` (P2.2), which owns the runtime
// seam and applies projection/LIMIT. This stays a thin logical->physical bridge.

use crate::exec::SeriesScanExec;
use crate::scan::ScanPort;
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::logical_expr::Expr;
use datafusion::{
    arrow::datatypes::SchemaRef,
    datasource::{TableProvider, TableType},
    logical_expr::{Expr as DFExpr, TableProviderFilterPushDown},
    physical_plan::ExecutionPlan,
};
use std::any::Any;
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

pub struct ReefsTableProvider {
    scan_port: Arc<dyn ScanPort>,
    measurement: String,
    schema: SchemaRef,
    /// Tag-key set for this measurement, used to recognize which filter columns
    /// are tags (so a same-named string field is never pushed as a tag prune).
    tag_keys: HashSet<String>,
}

impl ReefsTableProvider {
    pub fn new(
        scan_port: Arc<dyn ScanPort>,
        measurement: String,
        schema: SchemaRef,
        tag_keys: HashSet<String>,
    ) -> Self {
        Self {
            scan_port,
            measurement,
            schema,
            tag_keys,
        }
    }
}

impl fmt::Debug for ReefsTableProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReefsTableProvider")
            .field("measurement", &self.measurement)
            .field("schema", &self.schema)
            .finish()
    }
}
#[async_trait]
impl TableProvider for ReefsTableProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let scan_port = Arc::clone(&self.scan_port);
        let measurement = self.measurement.clone();
        let schema = Arc::clone(&self.schema);
        let projection = projection.cloned();
        // Translate WHERE into a pushed-down time range + tag-equality series
        // prunes. Non-pushable filters stay in the plan, and tag prunes are only
        // Inexact, so correctness never depends on translation completeness.
        let pushdown =
            crate::predicate::translate(filters, tsdb::metadata::TIME_COLUMN_NAME, &self.tag_keys);
        let bounds = pushdown.time;
        let tag_equals = pushdown.tag_equals;
        let partition_count = scan_port.partition_count();
        Ok(Arc::new(SeriesScanExec::new(
            scan_port,
            measurement,
            schema,
            projection,
            bounds.start,
            bounds.end,
            tag_equals,
            partition_count,
            limit,
        )?))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&DFExpr],
    ) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> {
        // Exact for time comparisons the scan fully applies (it narrows the
        // iterator's [start_time, end_time]). Inexact for `tag = value`: the scan
        // prunes those series at the TSI index, but the FilterExec still
        // re-applies for exact semantics. Everything else is left to DataFusion.
        Ok(filters
            .iter()
            .map(|&f| {
                if crate::predicate::is_pushable_time(f, tsdb::metadata::TIME_COLUMN_NAME) {
                    TableProviderFilterPushDown::Exact
                } else if crate::predicate::is_pushable_tag(f, &self.tag_keys) {
                    TableProviderFilterPushDown::Inexact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }
}
