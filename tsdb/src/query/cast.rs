use models::points::Val;
use ql::ir::VarRefDataType;

/// Coerce the underlying interface type to another interface depending on the type.
pub fn cast_to_type(mut v: Val, typ: VarRefDataType) -> Val {
    match typ {
        VarRefDataType::Integer => {
            let (val, ok) = cast_to_integer(&v);
            if ok {
                v = Val::I64(val)
            }
        }
        VarRefDataType::Unsigned => {
            let (val, ok) = cast_to_unsigned(&v);
            if ok {
                v = Val::U64(val)
            }
        }
        VarRefDataType::Float => {
            let (val, ok) = cast_to_float(&v);
            if ok {
                v = Val::F64(val)
            }
        }
        VarRefDataType::Boolean => {
            let (val, ok) = cast_to_bool(&v);
            if ok {
                v = Val::Bool(val)
            }
        }
        VarRefDataType::String => {
            let (val, ok) = cast_to_string(&v);
            if ok {
                v = Val::String(val)
            }
        }
        _ => {}
    }

    v
}

fn cast_to_integer(v: &Val) -> (i64, bool) {
    match v {
        Val::I64(v) => (*v, true),
        Val::U64(v) => (*v as i64, true),
        Val::F64(v) => (*v as i64, true),
        _ => (0, false),
    }
}
fn cast_to_unsigned(v: &Val) -> (u64, bool) {
    match v {
        Val::I64(v) => (*v as u64, true),
        Val::U64(v) => (*v, true),
        Val::F64(v) => (*v as u64, true),
        _ => (0, false),
    }
}

fn cast_to_float(v: &Val) -> (f64, bool) {
    match v {
        Val::I64(v) => (*v as f64, true),
        Val::U64(v) => (*v as f64, true),
        Val::F64(v) => (*v, true),
        _ => (0.0, false),
    }
}

fn cast_to_bool(v: &Val) -> (bool, bool) {
    match v {
        Val::Bool(v) => (*v, true),
        _ => (false, false),
    }
}

fn cast_to_string(v: &Val) -> (String, bool) {
    match v {
        Val::String(v) => (v.clone(), true),
        _ => ("".to_string(), false),
    }
}

// pub fn cast_to_integer_iter(
//     itr: Box<dyn QueryIterator + Send + Sync>,
// ) -> Option<Box<dyn IntegerIterator>> {
//     let itr = itr.as_any_mut();
//     let mut fitr = {
//         if let Some(fitr) = itr.downcast_ref::<query_iterator::IntegerMergeIter>() {
//             Some(Box::new(fitr as &mut dyn IntegerIterator))
//         } else if let Some(fitr) = itr.downcast_ref::<query_iterator::IntegerInterruptIter>() {
//             Some(Box::new(fitr as &mut dyn IntegerIterator))
//         } else if let Some(fitr) = itr.downcast_ref::<query_iterator::IntegerLimitIter>() {
//             Some(Box::new(fitr as &mut dyn IntegerIterator))
//         } else if let Some(fitr) = itr.downcast_ref::<query_iterator::IntegerSortedMergeIter>() {
//             Some(Box::new(fitr as &mut dyn IntegerIterator))
//         } else if let Some(fitr) = itr.downcast_ref::<iterator::IntegerIter>() {
//             Some(Box::new(fitr as &mut dyn IntegerIterator))
//         } else {
//             None
//         }
//     };
// }

// pub fn cast_to_unsigned_iter(
//     itr: Box<dyn QueryIterator + Send + Sync>,
// ) -> Option<Box<dyn UnsignedIterator>> {
//     let itr = itr.as_any_mut();
//     let mut fitr = {
//         if let Some(fitr) = itr.downcast_ref::<query_iterator::UnsignedMergeIter>() {
//             Some(Box::new(fitr as &mut dyn UnsignedIterator))
//         } else if let Some(fitr) = itr.downcast_ref::<query_iterator::UnsignedInterruptIter>() {
//             Some(Box::new(fitr as &mut dyn UnsignedIterator))
//         } else if let Some(fitr) = itr.downcast_ref::<query_iterator::UnsignedLimitIter>() {
//             Some(Box::new(fitr as &mut dyn UnsignedIterator))
//         } else if let Some(fitr) = itr.downcast_ref::<query_iterator::UnsignedSortedMergeIter>() {
//             Some(Box::new(fitr as &mut dyn UnsignedIterator))
//         } else if let Some(fitr) = itr.downcast_ref::<iterator::UnsignedIter>() {
//             Some(Box::new(fitr as &mut dyn UnsignedIterator))
//         } else {
//             None
//         }
//     };
// }

// pub fn cast_to_float_iter(
//     itr: Box<dyn QueryIterator + Send + Sync>,
// ) -> Option<Box<dyn FloatIterator>> {
//     let itr = itr.as_any();
//     let mut fitr = {
//         if let Some(fitr) = itr.downcast_ref::<query_iterator::FloatMergeIter>() {
//             Some(Box::new(fitr as &mut dyn FloatIterator))
//         } else if let Some(fitr) = itr.downcast_ref::<query_iterator::FloatInterruptIter>() {
//             Some(Box::new(fitr as &mut dyn FloatIterator))
//         } else if let Some(fitr) = itr.downcast_ref::<query_iterator::FloatLimitIter>() {
//             Some(Box::new(fitr as &mut dyn FloatIterator))
//         } else if let Some(fitr) = itr.downcast_ref::<query_iterator::FloatSortedMergeIter>() {
//             Some(Box::new(fitr as &mut dyn FloatIterator))
//         } else if let Some(fitr) = itr.downcast_ref::<iterator::FloatIter>() {
//             Some(Box::new(fitr as &mut dyn FloatIterator))
//         } else {
//             None
//         }
//     };
// }

// pub fn cast_to_bool_iter(
//     itr: Box<dyn QueryIterator + Send + Sync>,
// ) -> Option<Box<dyn BoolIterator>> {
//     let itr = itr.as_any_mut();
//     let mut fitr = {
//         if let Some(fitr) = itr.downcast_ref::<query_iterator::BoolMergeIter>() {
//             Some(Box::new(fitr as &mut dyn BoolIterator))
//         } else if let Some(fitr) = itr.downcast_ref::<query_iterator::BoolInterruptIter>() {
//             Some(Box::new(fitr as &mut dyn BoolIterator))
//         } else if let Some(fitr) = itr.downcast_ref::<query_iterator::BoolLimitIter>() {
//             Some(Box::new(fitr as &mut dyn BoolIterator))
//         } else if let Some(fitr) = itr.downcast_ref::<query_iterator::BoolSortedMergeIter>() {
//             Some(Box::new(fitr as &mut dyn BoolIterator))
//         } else if let Some(fitr) = itr.downcast_ref::<iterator::BoolIter>() {
//             Some(Box::new(fitr as &mut dyn BoolIterator))
//         } else {
//             None
//         }
//     };
// }

// pub fn cast_to_string_iter(
//     itr: Box<dyn QueryIterator + Send + Sync>,
// ) -> Option<Box<dyn StringIterator>> {
//     let itr = itr.as_any_mut();
//     let mut fitr = {
//         if let Some(fitr) = itr.downcast_ref::<query_iterator::StringMergeIter>() {
//             Some(Box::new(fitr as &mut dyn StringIterator))
//         } else if let Some(fitr) = itr.downcast_ref::<query_iterator::StringInterruptIter>() {
//             Some(Box::new(fitr as &mut dyn StringIterator))
//         } else if let Some(fitr) = itr.downcast_ref::<query_iterator::StringLimitIter>() {
//             Some(Box::new(fitr as &mut dyn StringIterator))
//         } else if let Some(fitr) = itr.downcast_ref::<query_iterator::StringSortedMergeIter>() {
//             Some(Box::new(fitr as &mut dyn StringIterator))
//         } else if let Some(fitr) = itr.downcast_ref::<iterator::StringIter>() {
//             Some(Box::new(fitr as &mut dyn StringIterator))
//         } else {
//             None
//         }
//     };
// }
