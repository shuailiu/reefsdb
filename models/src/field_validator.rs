// Returns the ql::DataType that corresponds to the
// passed in field type. If there is no good match, it returns Unknown.
pub fn data_type_from_models_field_type(field_type: super::points::FieldType) -> ql::DataType {
    match field_type {
        super::points::INTEGER => ql::INTEGER,
        super::points::UNSIGNED => ql::UNSIGNED,
        super::points::FLOAT => ql::FLOAT,
        super::points::BOOL => ql::BOOL,
        super::points::STRING => ql::STRING,
        _ => ql::UNKNOWN,
    }
}
