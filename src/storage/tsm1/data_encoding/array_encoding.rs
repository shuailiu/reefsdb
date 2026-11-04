use snafu::{ResultExt, Snafu, ensure};

use crate::storage::tsm1::{
    cursor::array_values::{BoolArray, FloatArray, IntegerArray, StringArray, UnsignedArray},
    data_encoding::{
        batch_bool::bool_array_decode_all,
        batch_float::float_array_decode_all,
        batch_int::{integer_array_decode_all, unsigned_array_decode_all},
        batch_string::string_array_decode_all,
        batch_timestamp::time_array_decode_all,
        encoding::{
            BLOCK_BOOL, BLOCK_FLOAT64, BLOCK_INTEGER, BLOCK_STRING, BLOCK_UNSIGNED, unpack_block,
            unpack_vlog_index,
        },
    },
    vlog::VLogIndex,
};

/// Error type for Integer.
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum Error {
    /// Encoding error.
    #[snafu(display("{}", source))]
    Encoding {
        source: crate::storage::tsm1::data_encoding::encoding::Error,
    },

    /// BatchTimestamp error.
    #[snafu(display("{}", source))]
    BatchTimestamp {
        source: crate::storage::tsm1::data_encoding::timestamp::Error,
    },

    /// BatchInt error.
    #[snafu(display("{}", source))]
    BatchInt {
        source: crate::storage::tsm1::data_encoding::int::Error,
    },

    /// BatchFloat error.
    #[snafu(display("{}", source))]
    BatchFloat {
        source: crate::storage::tsm1::data_encoding::float::Error,
    },

    /// BatchBool error.
    #[snafu(display("{}", source))]
    BatchBool {
        source: crate::storage::tsm1::data_encoding::bool::Error,
    },

    /// BatchString error.
    #[snafu(display("{}", source))]
    BatchString {
        source: crate::storage::tsm1::data_encoding::string::Error,
    },

    /// String error.
    #[snafu(display("{}", reason))]
    StringErr { reason: String },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Decodes only the timestamp payload from a typed TSM block.
pub fn decode_timestamp_array_block(block: &[u8], expected_block_type: u8) -> Result<Vec<i64>> {
    let block_type = block[0];
    ensure!(
        block_type == expected_block_type,
        StringErrSnafu {
            reason: format!(
                "invalid block type: exp {}, got {}",
                expected_block_type, block_type
            ),
        }
    );

    let (tb, _) = unpack_block(&block[1..]).context(EncodingSnafu)?;
    time_array_decode_all(tb).context(BatchTimestampSnafu)
}

// decode_integer_array_block decodes the integer block from the byte slice
// and writes the values to a.
pub fn decode_integer_array_block(block: &[u8], a: &mut IntegerArray) -> Result<()> {
    let block_type = block[0];
    ensure!(
        block_type == BLOCK_INTEGER,
        StringErrSnafu {
            reason: format!(
                "invalid block type: exp {}, got {}",
                BLOCK_INTEGER, block_type
            ),
        }
    );

    let (tb, vb) = unpack_block(&block[1..]).context(EncodingSnafu)?;

    a.timestamps = time_array_decode_all(tb).context(BatchTimestampSnafu)?;
    a.values = integer_array_decode_all(vb).context(BatchIntSnafu)?;

    Ok(())
}

// decode_unsigned_array_block decodes the unsigned block from the byte slice
// and writes the values to a.
pub fn decode_unsigned_array_block(block: &[u8], a: &mut UnsignedArray) -> Result<()> {
    let block_type = block[0];
    ensure!(
        block_type == BLOCK_UNSIGNED,
        StringErrSnafu {
            reason: format!(
                "invalid block type: exp {}, got {}",
                BLOCK_UNSIGNED, block_type
            ),
        }
    );

    let (tb, vb) = unpack_block(&block[1..]).context(EncodingSnafu)?;

    a.timestamps = time_array_decode_all(tb).context(BatchTimestampSnafu)?;
    a.values = unsigned_array_decode_all(vb).context(BatchIntSnafu)?;

    Ok(())
}

// decode_float_array_block decodes the float block from the byte slice
// and writes the values to a.
pub fn decode_float_array_block(block: &[u8], a: &mut FloatArray) -> Result<()> {
    let block_type = block[0];
    ensure!(
        block_type == BLOCK_FLOAT64,
        StringErrSnafu {
            reason: format!(
                "invalid block type: exp {}, got {}",
                BLOCK_FLOAT64, block_type
            ),
        }
    );

    let (tb, vb) = unpack_block(&block[1..]).context(EncodingSnafu)?;

    a.timestamps = time_array_decode_all(tb).context(BatchTimestampSnafu)?;
    a.values = float_array_decode_all(vb).context(BatchFloatSnafu)?;

    Ok(())
}

// decode_bool_array_block decodes the bool block from the byte slice
// and writes the values to a.
pub fn decode_bool_array_block(block: &[u8], a: &mut BoolArray) -> Result<()> {
    let block_type = block[0];
    ensure!(
        block_type == BLOCK_BOOL,
        StringErrSnafu {
            reason: format!("invalid block type: exp {}, got {}", BLOCK_BOOL, block_type),
        }
    );

    let (tb, vb) = unpack_block(&block[1..]).context(EncodingSnafu)?;

    a.timestamps = time_array_decode_all(tb).context(BatchTimestampSnafu)?;
    a.values = bool_array_decode_all(vb).context(BatchBoolSnafu)?;

    Ok(())
}

// decode_string_array_block decodes the string block from the byte slice
// and writes the values to a.
pub fn decode_string_array_block(block: &[u8], a: &mut StringArray) -> Result<()> {
    let block_type = block[0];
    ensure!(
        block_type == BLOCK_STRING,
        StringErrSnafu {
            reason: format!(
                "invalid block type: exp {}, got {}",
                BLOCK_STRING, block_type
            ),
        }
    );

    let (tb, vb) = unpack_block(&block[1..]).context(EncodingSnafu)?;

    a.timestamps = time_array_decode_all(tb).context(BatchTimestampSnafu)?;
    a.values = string_array_decode_all(vb).context(BatchStringSnafu)?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::models::points::FloatValue;

    use super::{
        decode_float_array_block, decode_string_array_block, decode_timestamp_array_block,
    };
    use crate::{
        storage::tsm1::cursor::array_values::{FloatArray, StringArray},
        storage::tsm1::data_encoding::{
            batch_timestamp::time_array_encode_all,
            encoding::{BLOCK_STRING, pack_block, tests::get_times},
            encoding_values::FloatValues,
        },
    };

    #[test]
    fn test_decode_timestamp_array_block_skips_invalid_string_values() {
        let expected = vec![10, 20, 30];
        let mut encoded_timestamps = expected.clone();
        let timestamp_payload = time_array_encode_all(&mut encoded_timestamps).unwrap();
        let block = pack_block(BLOCK_STRING, &timestamp_payload, &[0xff]);

        assert_eq!(
            decode_timestamp_array_block(&block, BLOCK_STRING).unwrap(),
            expected
        );
        assert!(decode_string_array_block(&block, &mut StringArray::default()).is_err());
    }

    #[test]
    fn test_decode_float_array_block() {
        let value_count = 1000;
        let times = get_times(value_count, 60, 1_000_000_000); // 1 second precision in nanoseconds

        let mut values = vec![];
        for (i, t) in times.iter().enumerate() {
            values.push(FloatValue::new(*t, i as f64));
        }

        let mut values = FloatValues(values);

        let exp = new_float_array_from_values(&values);

        let b = values.encode(&[]).unwrap();

        let mut got = FloatArray::new(exp.len());
        decode_float_array_block(&b, &mut got).unwrap();

        assert_eq!(
            exp, got,
            "unexpected values
exp={:?}
got={:?}",
            exp, got
        );
    }

    fn new_float_array_from_values(v: &FloatValues) -> FloatArray {
        let mut a = FloatArray::new(v.len());
        for (i, val) in v.iter().enumerate() {
            a.timestamps[i] = val.unix_nano;
            a.values[i] = val.value;
        }
        a
    }
}
