use std::sync::Arc;

use ql::{VarRef, query::iterator::IteratorOptions};
use snafu::{ResultExt, Snafu, ensure};

use crate::engine::tsm1::{
    engine::Engine,
    query_iterator::{
        BoolIterator, FloatIterScanner, FloatIterator, IntegerIterator, QueryIterator,
        StringIterator, UnsignedIterator, new_iter_scanner,
    },
};

/// Error type for Engine.
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum Error {
    /// Engine error.
    #[snafu(display("engine error: {}", source))]
    Engine {
        source: crate::engine::tsm1::engine::Error,
    },

    /// Query iterator error.
    #[snafu(display("{}", source))]
    QueryIteratorErr {
        source: crate::engine::tsm1::query_iterator::Error,
    },

    /// String error.
    #[snafu(display("{}", reason))]
    StringErr { reason: String },
}

/// Result type for Engine.
pub type Result<T, E = Error> = std::result::Result<T, E>;

// fn build_iter(
//     engine: Arc<Engine>,
//     measurement: &str,
//     mut opt: IteratorOptions,
// ) -> Result<Option<Box<dyn QueryIteratorScanner>>> {
//     // Retrieve the refs to retrieve the auxiliary fields.
//     let mut aux_keys = Vec::with_capacity(opt.aux.len());
//     if !opt.aux.is_empty() {
//         opt.aux.sort_by(|a, b| {
//             if a.val != b.val {
//                 return a.val.cmp(&b.val);
//             }
//             a.typ.cmp(&b.typ)
//         });

//         for v in opt.aux.iter() {
//             aux_keys.push(v.clone());
//         }
//     }

//     // Produce an auxiliary cursor.
//     if !has_valid_type(&aux_keys) {
//         // TODO: implement me
//         // return newNullCursor(fields), nil
//     }

//     let opt = Arc::new(opt);
//     let itr = match build_aux_iter(engine, measurement, Arc::clone(&opt))? {
//         Some(itr) => itr,
//         None => return Ok(None),
//     };

//     // Create a slice with an empty first element.
//     let mut keys = vec![VarRef::default()];
//     keys.append(&mut aux_keys);

//     // TODO:
// }

fn build_aux_iter(
    engine: Arc<Engine>,
    measurement: &str,
    opt: Arc<IteratorOptions>,
) -> Result<Option<Box<dyn QueryIterator + Send + Sync>>> {
    // Note: After we have implement Shards, we should create multi iterators from all shards, and
    // merge to one iterator.
    // But now, we just create a single iterator from one engine.
    let itr = match engine
        .create_iterator(measurement, opt)
        .context(EngineSnafu)?
    {
        Some(itr) => itr,
        None => return Ok(None),
    };

    /*
    // Filter out duplicate rows, if required.
    if opt.dedupe {
        // If there is no group by and it is a float iterator, see if we can use a fast dedupe.
        if itr, ok := input.(FloatIterator); ok && len(opt.Dimensions) == 0 {
            if sz := len(opt.Aux); sz > 0 && sz < 3 {
                input = newFloatFastDedupeIterator(itr)
            } else {
                input = NewDedupeIterator(itr)
            }
        } else {
            input = NewDedupeIterator(input)
        }
    }

    // Apply limit & offset.
    if opt.Limit > 0 || opt.Offset > 0 {
        input = NewLimitIterator(input, opt)
    }
    */

    Ok(Some(itr))
}

// fn cast_itr(itr: Box<dyn IntegerIterator>) -> Option<Iter> {
//     if let Some(iitr) = cast_to_integer_iter(&itr) {
//         return Some(Iter::IntegerIter(itr));
//     }
//     if let Some(iitr) = cast_to_unsigned_iter(&itr) {
//         return Some(Iter::UnsignedIter(itr));
//     }
//     if let Some(iitr) = cast_to_float_iter(&itr) {
//         return Some(Iter::FloatIter(itr));
//     }
//     if let Some(iitr) = cast_to_bool_iter(&itr) {
//         return Some(Iter::BoolIter(itr));
//     }
//     if let Some(iitr) = cast_to_string_iter(&itr) {
//         return Some(Iter::StringIter(itr));
//     }

//     None
// }

pub enum Iter {
    IntegerIter(Box<dyn IntegerIterator>),
    UnsignedIter(Box<dyn UnsignedIterator>),
    FloatIter(Box<dyn FloatIterator>),
    BoolIter(Box<dyn BoolIterator>),
    StringIter(Box<dyn StringIterator>),
}

fn has_valid_type(refs: &[VarRef]) -> bool {
    for vr in refs.iter() {
        if *vr.data_type.as_ref().unwrap() != ql::VarRefDataType::UnKnown {
            return true;
        }
    }
    false
}
