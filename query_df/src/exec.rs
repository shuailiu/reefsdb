// Streaming physical operator for one measurement (design §11 P2.2).
//
// Replaces P1's `MemoryExec`. `SeriesScanExec` owns the runtime seam: a plain
// (non-tokio) OS thread drives the blocking `ScanPort`, because the engine's
// read path calls tokio `block_on` internally, which panics under ANY tokio
// context (a worker thread OR `spawn_blocking`). The thread feeds bounded
// `RecordBatch` chunks through DataFusion's `RecordBatchReceiverStream`; the
// returned stream carries a `CancellationToken` drop-guard, so dropping the
// stream (client disconnect, LIMIT satisfied, error upstream) cancels the SAME
// token wired into `IteratorOptions.interrupt` and aborts the engine merge
// mid-iteration — fixing P1's dead `CancellationToken::new()`.
//
// MEMORY: the `ScanPort` is now a true streaming pivot (adapter::BatchStream,
// design §14): one aux-driven engine iterator yields a fully-assembled row per
// point and flushes a `RecordBatch` every BATCH_ROWS, so PEAK memory is
// O(BATCH_ROWS), not O(result cardinality). Combined with the drop-guard cancel
// below, a satisfied downstream LIMIT also stops the engine read early.

use std::any::Any;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::Result as DFResult;
use datafusion::execution::context::TaskContext;
use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchReceiverStreamBuilder;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, RecordBatchStream,
    SendableRecordBatchStream,
};
use futures::Stream;
use tokio::sync::mpsc::Sender;
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::scan::{ScanPort, ScanRequest};

/// In-flight batch buffer: how many batches may sit between the producer thread
/// and the consumer before the producer blocks (backpressure / bounded memory).
const CHANNEL_CAP: usize = 2;

/// Physical scan of one measurement, streaming tag-aware `RecordBatch`es.
pub struct SeriesScanExec {
    scan_port: Arc<dyn ScanPort>,
    measurement: String,
    /// Full (unprojected) measurement schema — what the `ScanPort` produces.
    table_schema: SchemaRef,
    /// Output (post-projection) schema — what this operator advertises/produces.
    projected_schema: SchemaRef,
    /// Column indices to keep, or `None` for all. Applied producer-side.
    projection: Option<Arc<Vec<usize>>>,
    /// Inclusive pushed-down time bounds (nanoseconds).
    start_time: i64,
    end_time: i64,
    /// AND-ed `tag = value` series prunes pushed to the TSI index (Inexact).
    tag_equals: Vec<(String, String)>,
    /// LIMIT hint (best effort): stop after this many rows.
    fetch: Option<usize>,
    properties: Arc<PlanProperties>,
}

impl SeriesScanExec {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        scan_port: Arc<dyn ScanPort>,
        measurement: String,
        table_schema: SchemaRef,
        projection: Option<Vec<usize>>,
        start_time: i64,
        end_time: i64,
        tag_equals: Vec<(String, String)>,
        partition_count: usize,
        fetch: Option<usize>,
    ) -> DFResult<Self> {
        let projected_schema = match &projection {
            Some(p) => Arc::new(table_schema.project(p)?),
            None => Arc::clone(&table_schema),
        };
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&projected_schema)),
            // One partition per shard; DataFusion drives them concurrently and
            // unions the output. At least one so the plan is never degenerate.
            Partitioning::UnknownPartitioning(partition_count.max(1)),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Self {
            scan_port,
            measurement,
            table_schema,
            projected_schema,
            projection: projection.map(Arc::new),
            start_time,
            end_time,
            tag_equals,
            fetch,
            properties,
        })
    }
}

impl fmt::Debug for SeriesScanExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SeriesScanExec(measurement={}, bounds=[{}, {}], fetch={:?})",
            self.measurement, self.start_time, self.end_time, self.fetch
        )
    }
}

impl DisplayAs for SeriesScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SeriesScanExec: measurement={}, bounds=[{}, {}]",
            self.measurement, self.start_time, self.end_time
        )?;
        if !self.tag_equals.is_empty() {
            let tags: Vec<String> = self
                .tag_equals
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect();
            write!(f, ", tags=[{}]", tags.join(", "))?;
        }
        if let Some(fetch) = self.fetch {
            write!(f, ", fetch={fetch}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for SeriesScanExec {
    fn name(&self) -> &str {
        "SeriesScanExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![] // leaf
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self) // leaf: nothing to replace
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let builder =
            RecordBatchReceiverStreamBuilder::new(Arc::clone(&self.projected_schema), CHANNEL_CAP);
        let tx = builder.tx();

        // Batch sizing comes from the session config (never hard-coded here): the
        // row bound is DataFusion's built-in `batch_size` (default 8192); the byte
        // bound is our `reefs.max_batch_bytes` extension, or the crate default if
        // the session has no `reefs` extension registered (e.g. the
        // `install_schema` test path that builds a bare `SessionContext`).
        let session_config = context.session_config();
        let batch_rows = session_config.batch_size();
        let max_batch_bytes = session_config
            .options()
            .extensions
            .get::<crate::config::ReefsExecConfig>()
            .map(|c| c.max_batch_bytes)
            .unwrap_or(crate::config::DEFAULT_MAX_BATCH_BYTES);

        let scan_port = Arc::clone(&self.scan_port);
        let measurement = self.measurement.clone();
        let table_schema = Arc::clone(&self.table_schema);
        let projection = self.projection.clone();
        let start_time = self.start_time;
        let end_time = self.end_time;
        let tag_equals = self.tag_equals.clone();
        let fetch = self.fetch;

        // One token shared by the engine iterators (cancel => merge aborts) and
        // the returned stream's drop-guard (drop stream => cancel). `req_token`
        // travels into the engine; `token` stays to arm the guard.
        let token = CancellationToken::new();
        let req_token = token.clone();

        // Plain OS thread (NO tokio context): the engine's internal `block_on`
        // panics otherwise. The thread ends when the scan is exhausted, the
        // consumer drops the receiver, or the token is cancelled — dropping `tx`,
        // which ends the receiver stream.
        std::thread::spawn(move || {
            let result = run_scan(
                scan_port.as_ref(),
                measurement,
                table_schema,
                projection,
                partition,
                start_time,
                end_time,
                tag_equals,
                fetch,
                batch_rows,
                max_batch_bytes,
                req_token,
                &tx,
            );
            if let Err(e) = result {
                // Surface the error to the consumer; ignore if it already left.
                let _ = tx.blocking_send(Err(e));
            }
        });

        Ok(Box::pin(ScanStream {
            inner: builder.build(),
            _cancel: token.drop_guard(),
        }))
    }
}

/// Drives the blocking scan and pushes projected, LIMIT-bounded batches to `tx`.
/// Runs on the dedicated OS thread; never panics on data shape (errors flow to
/// the consumer as `Err`).
#[allow(clippy::too_many_arguments)]
fn run_scan(
    scan_port: &dyn ScanPort,
    measurement: String,
    table_schema: SchemaRef,
    projection: Option<Arc<Vec<usize>>>,
    partition: usize,
    start_time: i64,
    end_time: i64,
    tag_equals: Vec<(String, String)>,
    fetch: Option<usize>,
    batch_rows: usize,
    max_batch_bytes: usize,
    interrupt: CancellationToken,
    tx: &Sender<DFResult<RecordBatch>>,
) -> DFResult<()> {
    let req = ScanRequest {
        measurement,
        output_schema: table_schema,
        partition,
        start_time,
        end_time,
        tag_equals,
        batch_rows,
        max_batch_bytes,
        interrupt,
    };
    let iter = scan_port.scan(req)?;

    let mut emitted = 0usize;
    for batch in iter {
        let batch = batch?;

        // LIMIT (best effort): truncate at the fetch boundary, then stop.
        let batch = match fetch {
            Some(limit) => {
                if emitted >= limit {
                    break;
                }
                let take = (limit - emitted).min(batch.num_rows());
                batch.slice(0, take)
            }
            None => batch,
        };
        let rows = batch.num_rows();

        // Projection (producer-side: fewer columns cross the channel).
        let batch = match &projection {
            Some(p) => batch.project(p)?,
            None => batch,
        };

        // Bounded send; an error means the consumer dropped the stream (its
        // drop-guard has also cancelled `interrupt`), so stop.
        if tx.blocking_send(Ok(batch)).is_err() {
            break;
        }
        emitted += rows;
        if fetch.is_some_and(|limit| emitted >= limit) {
            break;
        }
    }
    Ok(())
}

/// Wraps the receiver stream with a cancellation drop-guard so that dropping the
/// stream aborts the engine merge promptly (not only at the next blocked send).
struct ScanStream {
    inner: SendableRecordBatchStream,
    _cancel: DropGuard,
}

impl Stream for ScanStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // `ScanStream` is `Unpin` (Pin<Box<..>> and DropGuard are Unpin), so we
        // can project to the inner boxed stream and poll it directly.
        self.get_mut().inner.as_mut().poll_next(cx)
    }
}

impl RecordBatchStream for ScanStream {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
}
