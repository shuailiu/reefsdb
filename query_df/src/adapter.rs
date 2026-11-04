// Storage adapter — the ONLY module in query_df allowed to touch tsdb engine
// internals (R5). It wraps a `Shard`, exposes the metadata needed to register
// tables, and implements `ScanPort` by reading the engine's merged iterators and
// pivoting them into a tag-aware Arrow `RecordBatch`.
//
// Correctness fix vs the old bridge (design §3.1 / ADR-3): the merged stream's
// points keep their FULL series tags (the merge only uses `subset(dimensions)`
// for ordering, never overwrites the point — see query_iterator.rs:1519-1563).
// So we key rows by (tag-set identity, time), NOT by time alone. Keying by time
// alone made distinct series collide and silently dropped rows.

use std::any::Any;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use datafusion::arrow::{
    array::{
        ArrayRef, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder,
        TimestampNanosecondArray, UInt64Builder,
    },
    datatypes::SchemaRef,
    record_batch::RecordBatch,
};
use ql::{
    ats::{self, DataType},
    ir::{ConditionalExpression, Expr, Literal, Measurement, VarRef, VarRefDataType, WhereClause},
    query::iterator::IteratorOptions,
};
use tokio_util::sync::CancellationToken;
use tsdb::engine::tsm1::{
    iterator,
    query_iterator::{
        self, BoolIterator, FloatIterator, IntegerIterator, QueryIterator, StringIterator,
        UnsignedIterator,
    },
    query_point::Tags,
};
use tsdb::shard::{Shard, Shards};

use crate::error::PortError;
use crate::scan::{ScanPort, ScanRequest};

/// Target row count per emitted `RecordBatch`. The pivot is still materialized
/// in full (see design §11 P2.2 — bounded-peak streaming pivot is deferred), but
/// slicing it into bounded chunks bounds the *in-flight* (downstream/channel)
/// memory and lets a LIMIT truncate at a batch boundary. Slices are zero-copy.
const BATCH_ROWS: usize = 8192;

/// Concrete `ScanPort` backed by a set of shards.
///
/// Metadata (measurement list, field/tag schema) is the cross-shard UNION
/// (`Shards` already dedups names and merges field types). A scan reads ONE
/// shard per partition (`shards.0[partition]`), so DataFusion drives the shards
/// concurrently and unions them. Today the server passes a single shard
/// (`partition_count() == 1`); multi-shard lights up with no further changes.
pub struct ShardBackend {
    shards: Shards,
}

impl ShardBackend {
    pub fn new(shards: Shards) -> Self {
        Self { shards }
    }

    /// Returns the first shard. Panics if the backend was constructed with no shards.
    pub fn first_shard(&self) -> &Arc<Shard> {
        &self.shards.0[0]
    }

    /// Lists the measurement (table) names across all shards. Non-UTF-8 names are
    /// an error, never a panic.
    pub fn measurement_names(&self) -> Result<Vec<String>, PortError> {
        let raw = self
            .shards
            .measurement_names()
            .map_err(PortError::storage)?;
        raw.into_iter()
            .map(|b| {
                String::from_utf8(b).map_err(|e| {
                    PortError::schema_mismatch(format!("non-utf8 measurement name: {e}"))
                })
            })
            .collect()
    }

    /// Field set (name -> ql type) and tag-key set for a measurement, merged
    /// across all shards. These are the building blocks for the Arrow schema.
    pub fn field_dimensions(
        &self,
        measurement: &str,
    ) -> Result<(HashMap<String, DataType>, HashSet<String>), PortError> {
        self.shards
            .field_dimensions(&[measurement.as_bytes()])
            .map_err(PortError::storage)
    }
}

impl ScanPort for ShardBackend {
    fn partition_count(&self) -> usize {
        // At least one partition so the plan is never degenerate; a 0-shard
        // backend would simply yield an out-of-range error on scan.
        self.shards.0.len().max(1)
    }

    fn scan(
        &self,
        req: ScanRequest,
    ) -> Result<Box<dyn Iterator<Item = Result<RecordBatch, PortError>> + Send>, PortError> {
        // UNION schema (all shards) drives which columns to build; a field absent
        // from this shard just yields a null column.
        let (fields, dims) = self.field_dimensions(&req.measurement)?;
        let shard = self.shards.0.get(req.partition).ok_or_else(|| {
            PortError::schema_mismatch(format!(
                "scan partition {} out of range (have {})",
                req.partition,
                self.shards.0.len()
            ))
        })?;
        // Tag equalities become a WHERE clause that the engine applies at the TSI
        // index, pruning series before iteration (Inexact: FilterExec re-checks).
        let condition = build_tag_condition(&req.tag_equals);
        let batch = collect_record_batch(
            shard,
            &req.measurement,
            &fields,
            &dims,
            &req.output_schema,
            req.start_time,
            req.end_time,
            &req.interrupt,
            condition,
        )?;
        // The port speaks the FULL schema in bounded chunks; projection and
        // LIMIT are the DataFusion side's job (applied in SeriesScanExec).
        Ok(Box::new(chunk_batch(batch, BATCH_ROWS)))
    }
}

/// Builds an AND chain of `tag = value` equalities as an engine `WhereClause`,
/// used to prune series at the TSI index. Each tag is a `VarRef` of type `Tag`
/// (so the index treats it as a tag key, not a field) compared to a string
/// literal. `None` when there are no tag equalities.
fn build_tag_condition(tag_equals: &[(String, String)]) -> Option<WhereClause> {
    let mut acc: Option<ConditionalExpression> = None;
    for (key, value) in tag_equals {
        let lhs = ConditionalExpression::Expr(Box::new(Expr::VarRef(VarRef {
            name: key.clone().into(),
            data_type: Some(VarRefDataType::Tag),
        })));
        let rhs =
            ConditionalExpression::Expr(Box::new(Expr::Literal(Literal::String(value.clone()))));
        let eq = lhs.eq(rhs);
        acc = Some(match acc {
            Some(c) => c.and(eq),
            None => eq,
        });
    }
    acc.map(WhereClause::new)
}
enum FieldValue {
    Float(f64),
    Integer(i64),
    Unsigned(u64),
    Str(String),
    Bool(bool),
}

/// Accumulated data for one output row, identified by (tag-set id, time).
struct RowData {
    /// Full series tags for this row, used to fill the tag columns.
    tags: Tags,
    /// Field name -> value for this (series, time).
    fields: HashMap<String, FieldValue>,
}


fn ql_to_varref(ql_type: DataType) -> VarRefDataType {
    match ql_type {
        ats::FLOAT => VarRefDataType::Float,
        ats::INTEGER => VarRefDataType::Integer,
        ats::UNSIGNED => VarRefDataType::Unsigned,
        ats::STRING => VarRefDataType::String,
        ats::BOOL => VarRefDataType::Boolean,
        _ => VarRefDataType::String,
    }
}

fn measurement_obj(name: &str) -> Measurement {
    Measurement::new(name)
}

// Builds the per-field iterator options. Invariants (design §2.4 / §5.3):
///   * `expr = VarRef(field, type)` so create_iterator builds the correctly
///     typed cursor (not always Float).
///   * `dimensions = all tag keys` so the engine's sorted merge keys on the FULL
///     tag set and keeps distinct series separate. With empty dimensions the
///     merge key is `(name, "", time)`, so two different series sharing a
///     timestamp collide and one point is dropped before we ever see it.
///   * `interval = None` so `IteratorOptions::window` takes its safe
///     `interval.is_none()` early return. A zero-Duration interval instead
///     reaches the `t % duration` path and panics with divide-by-zero on any
///     multi-cursor merge (the merge heap calls `window()` during init), which
///     is essentially all persisted data — only a single cache-only cursor
///     short-circuits the merge and hides it.
fn field_options(
    shard: &Arc<Shard>,
    field_name: &str,
    varref: VarRefDataType,
    dimensions: Vec<String>,
    start_time: i64,
    end_time: i64,
    interrupt: CancellationToken,
    condition: Option<WhereClause>,
) -> IteratorOptions {
    IteratorOptions {
        vlog_enabled: shard.vlog_enabled(),
        expr: Some(Expr::VarRef(VarRef {
            name: field_name.to_owned().into(),
            data_type: Some(varref),
        })),
        dimensions,
        // Tag prune applied at the TSI index (see build_tag_condition). Same
        // condition on every field's iterator so they select the same series.
        condition,
        start_time,
        end_time,
        ascending: true,
        ordered: true,
        // The caller's token (NOT a fresh one): cancelling it aborts the merge
        // mid-iteration. All fields share one token, so one cancel stops the lot.
        interrupt: Some(interrupt),
        interval: None,
        ..Default::default()
    }
}

/// Slices one fully-built batch into `<= rows`-row chunks (zero-copy). An empty
/// result yields no chunks; the stream's schema is carried separately, so that
/// is a correct empty result, not a missing one.
fn chunk_batch(
    batch: RecordBatch,
    rows: usize,
) -> impl Iterator<Item = Result<RecordBatch, PortError>> + Send {
    let total = batch.num_rows();
    let rows = rows.max(1);
    (0..total)
        .step_by(rows)
        .map(move |off| Ok(batch.slice(off, rows.min(total - off))))
}

fn collect_record_batch(
    shard: &Arc<Shard>,
    measurement: &str,
    fields: &HashMap<String, DataType>,
    dims: &HashSet<String>,
    schema: &SchemaRef,
    start_time: i64,
    end_time: i64,
    interrupt: &CancellationToken,
    condition: Option<WhereClause>,
) -> Result<RecordBatch, PortError> {
    let m = measurement_obj(measurement);

    // Group the engine's merge by the full tag set so distinct series are kept
    // separate (see field_options). Sorted for a deterministic merge key.
    let mut dimensions: Vec<String> = dims.iter().cloned().collect();
    dimensions.sort();

    // Rows keyed by (tag-set identity, time) -> sorted by (tags, time) for free.
    let mut rows: BTreeMap<(String, i64), RowData> = BTreeMap::new();

    for (field_name, ql_type) in fields {
        let varref = ql_to_varref(*ql_type);
        let opt = Arc::new(field_options(
            shard,
            field_name,
            varref,
            dimensions.clone(),
            start_time,
            end_time,
            interrupt.clone(),
            condition.clone(),
        ));
        let iter = match shard.create_iterator(&m, opt) {
            Ok(Some(iter)) => iter,
            Ok(None) => continue,
            Err(e) => return Err(PortError::storage(e)),
        };
        collect_field(iter, varref, field_name, &mut rows)?;
    }

    build_batch(schema, fields, &rows)
}

fn collect_field(
    iter: Box<dyn QueryIterator + Sync + Send>,
    varref: VarRefDataType,
    field_name: &str,
    rows: &mut BTreeMap<(String, i64), RowData>,
) -> Result<(), PortError> {
    macro_rules! drain {
        ($downcast:expr, $variant:ident) => {{
            let mut itr = $downcast?;
            while let Some(p) = itr.next() {
                let tags = p.tags();
                let key = (tags.id(), p.time());
                let row = rows.entry(key).or_insert_with(|| RowData {
                    tags,
                    fields: HashMap::new(),
                });
                row.fields
                    .insert(field_name.to_owned(), FieldValue::$variant(p.value()));
            }
            itr.close();
        }};
    }

    match varref {
        VarRefDataType::Integer => drain!(downcast_integer(iter.into_any()), Integer),
        VarRefDataType::Unsigned => drain!(downcast_unsigned(iter.into_any()), Unsigned),
        VarRefDataType::Float => drain!(downcast_float(iter.into_any()), Float),
        VarRefDataType::Boolean => drain!(downcast_bool(iter.into_any()), Bool),
        VarRefDataType::String => drain!(downcast_string(iter.into_any()), Str),
        _ => {}
    }
    Ok(())
}

/// Builds the batch columns in the schema's declared order: `time`, then tag
/// columns (Utf8), then field columns (typed). Tag vs field is decided by which
/// columns are field keys; anything else (besides `time`) is a tag.
fn build_batch(
    schema: &SchemaRef,
    fields: &HashMap<String, DataType>,
    rows: &BTreeMap<(String, i64), RowData>,
) -> Result<RecordBatch, PortError> {
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());

    for f in schema.fields() {
        let name = f.name();
        if name == tsdb::metadata::TIME_COLUMN_NAME {
            let times: Vec<i64> = rows.keys().map(|(_, t)| *t).collect();
            columns.push(Arc::new(TimestampNanosecondArray::from(times)) as ArrayRef);
        } else if let Some(ql_type) = fields.get(name) {
            columns.push(build_field_column(*ql_type, name, rows));
        } else {
            // Tag column (always Utf8).
            let mut b = StringBuilder::new();
            for row in rows.values() {
                match row.tags.value(name) {
                    Some(v) => b.append_value(v),
                    None => b.append_null(),
                }
            }
            columns.push(Arc::new(b.finish()) as ArrayRef);
        }
    }

    RecordBatch::try_new(Arc::clone(schema), columns).map_err(PortError::storage)
}

fn build_field_column(
    ql_type: DataType,
    name: &str,
    rows: &BTreeMap<(String, i64), RowData>,
) -> ArrayRef {
    match ql_type {
        ats::FLOAT => {
            let mut b = Float64Builder::new();
            for r in rows.values() {
                match r.fields.get(name) {
                    Some(FieldValue::Float(v)) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish()) as ArrayRef
        }
        ats::INTEGER => {
            let mut b = Int64Builder::new();
            for r in rows.values() {
                match r.fields.get(name) {
                    Some(FieldValue::Integer(v)) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish()) as ArrayRef
        }
        ats::UNSIGNED => {
            let mut b = UInt64Builder::new();
            for r in rows.values() {
                match r.fields.get(name) {
                    Some(FieldValue::Unsigned(v)) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish()) as ArrayRef
        }
        ats::BOOL => {
            let mut b = BooleanBuilder::new();
            for r in rows.values() {
                match r.fields.get(name) {
                    Some(FieldValue::Bool(v)) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish()) as ArrayRef
        }
        ats::STRING => {
            let mut b = StringBuilder::new();
            for r in rows.values() {
                match r.fields.get(name) {
                    Some(FieldValue::Str(v)) => b.append_value(v),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish()) as ArrayRef
        }
        _ => {
            let mut b = StringBuilder::new();
            for _ in rows.values() {
                b.append_null();
            }
            Arc::new(b.finish()) as ArrayRef
        }
    }
}

// ──────────────────────────────────────────────────────────────────────────────
// Downcast helpers
//
// NOTE: do NOT use `any.type_id()` on Box<dyn Any>; the blanket impl makes it
// report Box<dyn Any> instead of the inner type. Use Box<dyn Any>::downcast::<T>.
// Unknown concrete type -> Err (never panic), so a stray engine iterator type
// surfaces as a DataFusion error instead of aborting the blocking thread.
// ──────────────────────────────────────────────────────────────────────────────

macro_rules! try_downcast {
    ($any:expr, $ty:ty, $trait_obj:ty) => {
        match $any.downcast::<$ty>() {
            Ok(v) => return Ok(v as Box<$trait_obj>),
            Err(a) => a,
        }
    };
}


fn downcast_integer(any: Box<dyn Any>) -> Result<Box<dyn IntegerIterator>, PortError> {
    let any = try_downcast!(any, query_iterator::IntegerMergeIter, dyn IntegerIterator);
    let any = try_downcast!(
        any,
        query_iterator::IntegerInterruptIter,
        dyn IntegerIterator
    );
    let any = try_downcast!(any, query_iterator::IntegerLimitIter, dyn IntegerIterator);
    let any = try_downcast!(
        any,
        query_iterator::IntegerSortedMergeIter,
        dyn IntegerIterator
    );
    let any = try_downcast!(any, iterator::IntegerIter, dyn IntegerIterator);
    let any = try_downcast!(any, iterator::IntegerLimitIter, dyn IntegerIterator);
    let _ = any;
    Err(PortError::schema_mismatch(
        "unknown IntegerIterator concrete type",
    ))
}

fn downcast_unsigned(any: Box<dyn Any>) -> Result<Box<dyn UnsignedIterator>, PortError> {
    let any = try_downcast!(any, query_iterator::UnsignedMergeIter, dyn UnsignedIterator);
    let any = try_downcast!(
        any,
        query_iterator::UnsignedInterruptIter,
        dyn UnsignedIterator
    );
    let any = try_downcast!(any, query_iterator::UnsignedLimitIter, dyn UnsignedIterator);
    let any = try_downcast!(
        any,
        query_iterator::UnsignedSortedMergeIter,
        dyn UnsignedIterator
    );
    let any = try_downcast!(any, iterator::UnsignedIter, dyn UnsignedIterator);
    let any = try_downcast!(any, iterator::UnsignedLimitIter, dyn UnsignedIterator);
    let _ = any;
    Err(PortError::schema_mismatch(
        "unknown UnsignedIterator concrete type",
    ))
}

fn downcast_float(any: Box<dyn Any>) -> Result<Box<dyn FloatIterator>, PortError> {
    let any = try_downcast!(any, query_iterator::FloatMergeIter, dyn FloatIterator);
    let any = try_downcast!(any, query_iterator::FloatInterruptIter, dyn FloatIterator);
    let any = try_downcast!(any, query_iterator::FloatLimitIter, dyn FloatIterator);
    let any = try_downcast!(any, query_iterator::FloatSortedMergeIter, dyn FloatIterator);
    let any = try_downcast!(any, iterator::FloatIter, dyn FloatIterator);
    let any = try_downcast!(any, iterator::FloatLimitIter, dyn FloatIterator);
    let _ = any;
    Err(PortError::schema_mismatch(
        "unknown FloatIterator concrete type",
    ))
}

fn downcast_bool(any: Box<dyn Any>) -> Result<Box<dyn BoolIterator>, PortError> {
    let any = try_downcast!(any, query_iterator::BoolMergeIter, dyn BoolIterator);
    let any = try_downcast!(any, query_iterator::BoolInterruptIter, dyn BoolIterator);
    let any = try_downcast!(any, query_iterator::BoolLimitIter, dyn BoolIterator);
    let any = try_downcast!(any, query_iterator::BoolSortedMergeIter, dyn BoolIterator);
    let any = try_downcast!(any, iterator::BoolIter, dyn BoolIterator);
    let any = try_downcast!(any, iterator::BoolLimitIter, dyn BoolIterator);
    let _ = any;
    Err(PortError::schema_mismatch(
        "unknown BoolIterator concrete type",
    ))
}

fn downcast_string(any: Box<dyn Any>) -> Result<Box<dyn StringIterator>, PortError> {
    let any = try_downcast!(any, query_iterator::StringMergeIter, dyn StringIterator);
    let any = try_downcast!(any, query_iterator::StringInterruptIter, dyn StringIterator);
    let any = try_downcast!(any, query_iterator::StringLimitIter, dyn StringIterator);
    let any = try_downcast!(
        any,
        query_iterator::StringSortedMergeIter,
        dyn StringIterator
    );
    let any = try_downcast!(any, iterator::StringIter, dyn StringIterator);
    let any = try_downcast!(any, iterator::StringLimitIter, dyn StringIterator);
    let _ = any;
    Err(PortError::schema_mismatch(
        "unknown StringIterator concrete type",
    ))
}
