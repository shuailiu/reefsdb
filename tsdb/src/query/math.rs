use ql::ats::{EvalValue, Valuer};

pub struct MathValuer;

impl Valuer for MathValuer {
    fn value(&self, _key: &str) -> Option<EvalValue> {
        None
    }
}
