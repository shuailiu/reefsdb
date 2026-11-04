pub mod ats;
pub mod ir;
pub use ir::*;
pub mod query;
pub use ats::*;
pub mod token;
pub use token::*;
pub mod internal;
pub mod keywords;
pub mod timestamp;

// // DataType represents the primitive data types available in ReefsQL.
// pub type DataType = u8;
// // Unknown primitive data type.
// pub const UNKNOWN: DataType = 0;
// // Integer means the data type is an integer.
// pub const INTEGER: DataType = 1;
// // Unsigned means the data type is an unsigned integer.
// pub const UNSIGNED: DataType = 2;
// // Float means the data type is a float.
// pub const FLOAT: DataType = 3;
// // Boolean means the data type is a boolean.
// pub const BOOL: DataType = 4;
// // String means the data type is a string of text.
// pub const STRING: DataType = 5;
// // Time means the data type is a time.
// pub const TIME: DataType = 6;
// // Duration means the data type is a duration of time.
// pub const DURATION: DataType = 7;
// // Tag means the data type is a tag.
// pub const TAG: DataType = 8;
// // AnyField means the data type is any field.
// pub const ANY_FIELD: DataType = 9;

// // ZeroTime is the Unix nanosecond timestamp for no time.
// // This time is not used by the query engine or the storage engine as a valid time.
// pub const ZERO_TIME: i64 = i64::MIN;
// // MinTime is the minumum time that can be represented.
// //
// // 1677-09-21 00:12:43.145224194 +0000 UTC
// //
// // The two lowest minimum integers are used as sentinel values.  The
// // minimum value needs to be used as a value lower than any other value for
// // comparisons and another separate value is needed to act as a sentinel
// // default value that is unusable by the user, but usable internally.
// // Because these two values need to be used for a special purpose, we do
// // not allow users to write points at these two times.
// pub const MIN_TIME: i64 = i64::MIN + 2;
// // MaxTime is the maximum time that can be represented.
// //
// // 2262-04-11 23:47:16.854775806 +0000 UTC
// //
// // The highest time represented by a nanosecond needs to be used for an
// // exclusive range in the shard group, so the maximum time needs to be one
// // less than the possible maximum number of nanoseconds representable by an
// // int64 so that we don't lose a point at that one time.
// pub const MAX_TIME: i64 = i64::MAX - 1;
