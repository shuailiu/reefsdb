// Arrow schema for a measurement — single source of truth (design §2.5).
//
// We do NOT rebuild the schema here; we delegate to tsdb's
// `metadata::build_arrow_schema`, which is the canonical, tested derivation
// (`time | sorted tags | sorted fields`, time = Timestamp(Nanosecond)). This
// keeps one definition and avoids the schema drift the old bridge introduced by
// hand-rebuilding with Int64 time and no tag columns.

use std::collections::{HashMap, HashSet};

use datafusion::arrow::datatypes::SchemaRef;
use ql::ats::DataType;

/// Builds the Arrow schema for a measurement from its field set and tag keys.
pub fn build_schema(fields: &HashMap<String, DataType>, dims: &HashSet<String>) -> SchemaRef {
    tsdb::metadata::build_arrow_schema(fields, dims)
}
