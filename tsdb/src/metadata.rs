// Metadata helpers that translate the engine's native (ReefsQL) metadata into
// Arrow types, so the values handed back by `Shard`/`Shards` can be plugged
// straight into a DataFusion `TableProvider`.
//
// Tags and fields are merged into a single flat column space; callers tell them
// apart by name (tag and field names are guaranteed not to collide). When the
// distinction itself is needed, use `field_dimensions`, which keeps the tag
// keys and field keys in separate sets.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::datatypes::{DataType as ArrowType, Field, Schema, SchemaRef, TimeUnit};
use ql::ats::{self, DataType};

/// Canonical name of the timestamp column.
pub const TIME_COLUMN_NAME: &str = "time";

/// Arrow data type used for the timestamp column (nanoseconds since the epoch).
pub fn time_arrow_type() -> ArrowType {
    ArrowType::Timestamp(TimeUnit::Nanosecond, None)
}

/// Maps a ReefsQL data type to its Arrow equivalent.
///
/// Strings and tags both become `Utf8`. Anything unrecognised (including
/// `UNKNOWN`) falls back to `Utf8` so an unexpected type never aborts schema
/// construction.
pub fn ql_type_to_arrow(typ: DataType) -> ArrowType {
    match typ {
        ats::FLOAT => ArrowType::Float64,
        ats::INTEGER => ArrowType::Int64,
        ats::UNSIGNED => ArrowType::UInt64,
        ats::BOOL => ArrowType::Boolean,
        ats::STRING | ats::TAG => ArrowType::Utf8,
        ats::TIME => time_arrow_type(),
        _ => ArrowType::Utf8,
    }
}

/// Builds an Arrow schema from a measurement's fields (name -> type) and tag
/// keys (dimensions).
///
/// Layout: a non-nullable `time` column first, then the tag keys as nullable
/// `Utf8` columns, then the field keys with their mapped types (nullable).
/// Tags and fields share one flat column space and are sorted by name within
/// each group so the schema is deterministic. The result is a [`SchemaRef`],
/// ready for `TableProvider::schema()`.
pub fn build_arrow_schema(
    fields: &HashMap<String, DataType>,
    dimensions: &HashSet<String>,
) -> SchemaRef {
    let mut cols: Vec<Field> = Vec::with_capacity(fields.len() + dimensions.len() + 1);

    // Time column (non-nullable).
    cols.push(Field::new(TIME_COLUMN_NAME, time_arrow_type(), false));

    // Tag columns (always Utf8), sorted for a stable schema.
    let mut tag_keys: Vec<&String> = dimensions.iter().collect();
    tag_keys.sort();
    for k in tag_keys {
        cols.push(Field::new(k, ArrowType::Utf8, true));
    }

    // Field columns, sorted for a stable schema.
    let mut field_keys: Vec<(&String, &DataType)> = fields.iter().collect();
    field_keys.sort_by(|a, b| a.0.cmp(b.0));
    for (k, &typ) in field_keys {
        cols.push(Field::new(k, ql_type_to_arrow(typ), true));
    }

    Arc::new(Schema::new(cols))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_primitive_types() {
        assert_eq!(ql_type_to_arrow(ats::FLOAT), ArrowType::Float64);
        assert_eq!(ql_type_to_arrow(ats::INTEGER), ArrowType::Int64);
        assert_eq!(ql_type_to_arrow(ats::UNSIGNED), ArrowType::UInt64);
        assert_eq!(ql_type_to_arrow(ats::BOOL), ArrowType::Boolean);
        assert_eq!(ql_type_to_arrow(ats::STRING), ArrowType::Utf8);
        assert_eq!(ql_type_to_arrow(ats::TAG), ArrowType::Utf8);
        // Unknown falls back to Utf8.
        assert_eq!(ql_type_to_arrow(ats::UNKNOWN), ArrowType::Utf8);
    }

    #[test]
    fn builds_schema_with_time_tags_then_fields() {
        let mut fields = HashMap::new();
        fields.insert("usage".to_string(), ats::FLOAT);
        fields.insert("count".to_string(), ats::INTEGER);

        let mut dims = HashSet::new();
        dims.insert("host".to_string());
        dims.insert("region".to_string());

        let schema = build_arrow_schema(&fields, &dims);

        // time, host, region (tags, sorted), count, usage (fields, sorted)
        let names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
        assert_eq!(names, vec!["time", "host", "region", "count", "usage"]);

        let time = schema.field(0);
        assert!(!time.is_nullable());
        assert_eq!(time.data_type(), &time_arrow_type());

        // Tags are Utf8.
        let host = schema.field_with_name("host").unwrap();
        assert_eq!(host.data_type(), &ArrowType::Utf8);
        assert!(host.is_nullable());

        // Fields keep their mapped type.
        let usage = schema.field_with_name("usage").unwrap();
        assert_eq!(usage.data_type(), &ArrowType::Float64);
    }
}
