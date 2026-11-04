use std::{
    collections::HashMap,
    ops::{Deref, DerefMut},
};

use crate::ir::{
    BinaryOperator, ConditionalExpression, ConditionalOperator, Expr, Literal, VarRef,
};

// DataType represents the primitive data types available in ReefsQL.
pub type DataType = u8;

// Float means the data type is a float.
pub const FLOAT: DataType = 0;
// Integer means the data type is an integer.
pub const INTEGER: DataType = 1;
// Unsigned means the data type is an unsigned integer.
pub const UNSIGNED: DataType = 2;
// String means the data type is a string of text.
pub const STRING: DataType = 3;
// Boolean means the data type is a boolean.
pub const BOOL: DataType = 4;
// Field means the data type is a field.
pub const FIELD: DataType = 5;
// Tag means the data type is a tag.
pub const TAG: DataType = 6;
// Time means the data type is a time.
pub const TIME: DataType = 7;
// Unknown primitive data type.
pub const UNKNOWN: DataType = 8;
// Duration means the data type is a duration of time.
pub const DURATION: DataType = 9;
// AnyField means the data type is any field.
pub const ANY_FIELD: DataType = 10;

// ZeroTime is the Unix nanosecond timestamp for no time.
// This time is not used by the query engine or the storage engine as a valid time.
pub const ZERO_TIME: i64 = i64::MIN;
// QL_MIN_TIME is the minumum time that can be represented.
//
// 1677-09-21 00:12:43.145224194 +0000 UTC
//
// The two lowest minimum integers are used as sentinel values.  The
// minimum value needs to be used as a value lower than any other value for
// comparisons and another separate value is needed to act as a sentinel
// default value that is unusable by the user, but usable internally.
// Because these two values need to be used for a special purpose, we do
// not allow users to write points at these two times.
pub const QL_MIN_TIME: i64 = i64::MIN + 2;

// QL_MAX_TIME is the maximum time that can be represented.
//
// 2262-04-11 23:47:16.854775806 +0000 UTC
//
// The highest time represented by a nanosecond needs to be used for an
// exclusive range in the shard group, so the maximum time needs to be one
// less than the possible maximum number of nanoseconds representable by an
// int64 so that we don't lose a point at that one time.
pub const QL_MAX_TIME: i64 = i64::MAX - 1;

/// FillOption represents different options for filling aggregate windows.
#[derive(Default)]
pub enum FillOption {
    // NullFill means that empty aggregate windows will just have null values.
    #[default]
    NullFill,
    // NoFill means that empty aggregate windows will be purged from the result.
    NoFill,
    // NumberFill means that empty aggregate windows will be filled with a provided number.
    NumberFill,
    // PreviousFill means that empty aggregate windows will be filled with whatever the previous aggregate window had.
    PreviousFill,
    // LinearFill means that empty aggregate windows will be filled with whatever a linear value between non null windows.
    LinearFill,
}

// pub trait Expr: Sync + Send {
//     fn as_any(&self) -> &dyn std::any::Any;
// }

// impl Clone for Box<dyn Expr> {
//     fn clone(&self) -> Self {
//         if let Some(var_ref) = self.as_any().downcast_ref::<VarRef>() {
//             return Box::new(var_ref.clone());
//         }
//         if let Some(binary_expr) = self.as_any().downcast_ref::<BinaryExpr>() {
//             return Box::new(binary_expr.clone());
//         }
//         if let Some(binary_expr) = self.as_any().downcast_ref::<StringLiteral>() {
//             return Box::new(binary_expr.clone());
//         }

//         panic!("Cannot downcast Expr type");
//     }
// }

// impl Debug for Box<dyn Expr> {
//     fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
//         match self.as_any().type_id() {
//             id if id == any::TypeId::of::<VarRef>() => write!(f, "Expr type is VarRef"),
//             id if id == any::TypeId::of::<VarRef>() => write!(f, "Expr type is BinaryExpr"),
//             id if id == any::TypeId::of::<VarRef>() => write!(f, "Expr type is StringLiteral"),
//             _ => write!(f, ""),
//         }
//     }
// }

// // Field represents an expression retrieved from a select statement.
// pub struct Field {
//     pub expr: Option<Box<dyn Expr>>,
//     pub alias: String,
// }

// impl Field {
//     /// Returns the name of the field. Returns alias, if set.
//     /// Otherwise uses the function name or variable name.
//     pub fn name(&self) -> String {
//         // Return alias, if set.

//         // Return the function name or variable name, if available.

//         // Otherwise return a blank name.
//         "".to_string()
//     }
// }

// impl Display for Field {
//     fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
//         let str = if let Some(expr) = self.expr {
//             expr.to_string()
//         } else {
//             "".to_string()
//         };

//         if self.alias == "" {
//             return str;
//         }

//         write!(f, "{} AS {}", str, quote_ident(&self.alias))
//     }
// }

// // Call represents a function call.
// pub struct Call {
// 	pub name: String,
// 	args: Vec<Box<dyn Expr>>,
// }

// #[derive(Clone, Default)]
// pub struct VarRef {
//     pub val: String,
//     pub typ: DataType,
// }

// impl Expr for VarRef {
//     fn as_any(&self) -> &dyn std::any::Any {
//         self
//     }
// }

// unsafe impl Sync for VarRef {}
// unsafe impl Send for VarRef {}

// // BinaryExpr represents an operation between two expressions.
// #[derive(Clone)]
// pub struct BinaryExpr {
//     pub op: Token,
//     pub lhs: Option<Box<dyn Expr>>,
//     pub rhs: Option<Box<dyn Expr>>,
// }

// impl Expr for BinaryExpr {
//     fn as_any(&self) -> &dyn std::any::Any {
//         self
//     }
// }

// unsafe impl Sync for BinaryExpr {}
// unsafe impl Send for BinaryExpr {}

// /// StringLiteral represents a string literal.
// #[derive(Clone, Debug)]
// pub struct StringLiteral {
//     pub val: String,
// }

// impl Expr for StringLiteral {
//     fn as_any(&self) -> &dyn std::any::Any {
//         self
//     }
// }

// unsafe impl Sync for StringLiteral {}
// unsafe impl Send for StringLiteral {}

// Field represents an expression retrieved from a select statement.
// pub struct Field {
//     expr: Box<dyn Expr>,
//     alias: String,
// }

// impl Field {
//     /// name returns the name of the field. Returns alias, if set.
//     /// Otherwise uses the function name or variable name.
//     pub fn name(&self) -> &str {
//         // Return alias, if set.
//         if !self.alias.is_empty() {
//             return &self.alias;
//         }

//         // Return the function name or variable name, if available.
//         if let Some(expr) = (*self.expr).as_any().downcast_ref::<VarRef>() {
//             return &expr.val;
//         }
//         // TODO: implement me
//         // case *Call:
//         //     return expr.Name
//         // case *BinaryExpr:
//         //     return BinaryExprName(expr)
//         // case *ParenExpr:
//         //     f := Field{Expr: expr.Expr}
//         //     return f.Name()

//         // Otherwise return a blank name.
//         ""
//     }
// }

#[derive(Clone, Debug, PartialEq)]
pub enum EvalValue {
    Bool(bool),
    I64(i64),
    U64(u64),
    F64(f64),
    String(String),
    Regex(String),
}

impl EvalValue {
    fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(v) => Some(*v),
            _ => None,
        }
    }
}

impl From<bool> for EvalValue {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}

impl From<i64> for EvalValue {
    fn from(v: i64) -> Self {
        Self::I64(v)
    }
}

impl From<u64> for EvalValue {
    fn from(v: u64) -> Self {
        Self::U64(v)
    }
}

impl From<f64> for EvalValue {
    fn from(v: f64) -> Self {
        Self::F64(v)
    }
}

impl From<String> for EvalValue {
    fn from(v: String) -> Self {
        Self::String(v)
    }
}

impl From<&str> for EvalValue {
    fn from(v: &str) -> Self {
        Self::String(v.to_string())
    }
}

pub trait Valuer {
    fn value(&self, key: &str) -> Option<EvalValue>;
}

pub struct MapValuer<'a>(pub &'a HashMap<String, EvalValue>);

impl Valuer for MapValuer<'_> {
    fn value(&self, key: &str) -> Option<EvalValue> {
        self.0.get(key).cloned()
    }
}

pub struct OwnedMapValuer(pub HashMap<String, EvalValue>);

impl Valuer for OwnedMapValuer {
    fn value(&self, key: &str) -> Option<EvalValue> {
        self.0.get(key).cloned()
    }
}

impl Deref for OwnedMapValuer {
    type Target = HashMap<String, EvalValue>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for OwnedMapValuer {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

pub struct MultiValuer<'a>(pub Vec<Box<dyn Valuer + 'a>>);

impl Valuer for MultiValuer<'_> {
    fn value(&self, key: &str) -> Option<EvalValue> {
        self.0.iter().find_map(|valuer| valuer.value(key))
    }
}

pub struct ValuerEval<V: Valuer> {
    pub valuer: V,
    pub integer_float_division: bool,
}

impl<V: Valuer> ValuerEval<V> {
    pub fn new(valuer: V) -> Self {
        Self {
            valuer,
            integer_float_division: false,
        }
    }

    pub fn with_integer_float_division(mut self, enabled: bool) -> Self {
        self.integer_float_division = enabled;
        self
    }

    pub fn eval(&self, expr: &Expr) -> Option<EvalValue> {
        match expr {
            Expr::VarRef(var_ref) => self.eval_var_ref(var_ref),
            Expr::Literal(literal) => literal_to_value(literal),
            Expr::Binary(binary) => {
                let lhs = self.eval(&binary.lhs);
                let rhs = self.eval(&binary.rhs);
                eval_arithmetic_binary(binary.op, lhs, rhs, self.integer_float_division)
            }
            Expr::Nested(expr) => self.eval(expr),
            Expr::BindParameter(_) | Expr::Wildcard(_) | Expr::Distinct(_) | Expr::Call(_) => None,
        }
    }

    pub fn eval_bool(&self, expr: &Expr) -> bool {
        self.eval(expr).and_then(|v| v.as_bool()).unwrap_or(false)
    }

    pub fn eval_condition(&self, expr: &ConditionalExpression) -> Option<EvalValue> {
        match expr {
            ConditionalExpression::Expr(expr) => self.eval(expr),
            ConditionalExpression::Grouped(expr) => self.eval_condition(expr),
            ConditionalExpression::Binary(binary) => {
                let lhs = self.eval_condition(&binary.lhs);
                let rhs = self.eval_condition(&binary.rhs);
                eval_conditional_binary(binary.op, lhs, rhs, self.integer_float_division)
            }
        }
    }

    pub fn eval_condition_bool(&self, expr: &ConditionalExpression) -> bool {
        self.eval_condition(expr)
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
    }

    fn eval_var_ref(&self, var_ref: &VarRef) -> Option<EvalValue> {
        self.valuer.value(&var_ref.name)
    }
}

pub fn eval(expr: &Expr, values: &HashMap<String, EvalValue>) -> Option<EvalValue> {
    ValuerEval::new(MapValuer(values)).eval(expr)
}

pub fn eval_bool(expr: &Expr, values: &HashMap<String, EvalValue>) -> bool {
    ValuerEval::new(MapValuer(values)).eval_bool(expr)
}

pub fn eval_condition(
    expr: &ConditionalExpression,
    values: &HashMap<String, EvalValue>,
) -> Option<EvalValue> {
    ValuerEval::new(MapValuer(values)).eval_condition(expr)
}

pub fn eval_condition_bool(
    expr: &ConditionalExpression,
    values: &HashMap<String, EvalValue>,
) -> bool {
    ValuerEval::new(MapValuer(values)).eval_condition_bool(expr)
}

fn literal_to_value(literal: &Literal) -> Option<EvalValue> {
    match literal {
        Literal::Integer(v) => Some(EvalValue::I64(*v)),
        Literal::Unsigned(v) => Some(EvalValue::U64(*v)),
        Literal::Float(v) => Some(EvalValue::F64(*v)),
        Literal::String(v) => Some(EvalValue::String(v.clone())),
        Literal::Boolean(v) => Some(EvalValue::Bool(*v)),
        Literal::Duration(v) => Some(EvalValue::I64(v.0)),
        Literal::Regex(v) => Some(EvalValue::Regex(v.0.clone())),
        Literal::Timestamp(v) => Some(EvalValue::I64(
            v.timestamp_nanos_opt()
                .unwrap_or_else(|| v.timestamp_micros().saturating_mul(1_000)),
        )),
    }
}

fn eval_arithmetic_binary(
    op: BinaryOperator,
    lhs: Option<EvalValue>,
    rhs: Option<EvalValue>,
    integer_float_division: bool,
) -> Option<EvalValue> {
    let lhs = lhs?;
    let rhs = rhs?;

    match (lhs, rhs) {
        (EvalValue::F64(lhs), EvalValue::F64(rhs)) => eval_f64_binary(op, lhs, rhs),
        (EvalValue::F64(lhs), EvalValue::I64(rhs)) => eval_f64_binary(op, lhs, rhs as f64),
        (EvalValue::F64(lhs), EvalValue::U64(rhs)) => eval_f64_binary(op, lhs, rhs as f64),
        (EvalValue::I64(lhs), EvalValue::F64(rhs)) => eval_f64_binary(op, lhs as f64, rhs),
        (EvalValue::U64(lhs), EvalValue::F64(rhs)) => eval_f64_binary(op, lhs as f64, rhs),
        (EvalValue::I64(lhs), EvalValue::I64(rhs)) => {
            eval_i64_binary(op, lhs, rhs, integer_float_division)
        }
        (EvalValue::U64(lhs), EvalValue::U64(rhs)) => eval_u64_binary(op, lhs, rhs),
        (EvalValue::I64(lhs), EvalValue::U64(rhs)) => eval_u64_binary(op, lhs as u64, rhs),
        (EvalValue::U64(lhs), EvalValue::I64(rhs)) => eval_u64_binary(op, lhs, rhs as u64),
        _ => None,
    }
}

fn eval_conditional_binary(
    op: ConditionalOperator,
    lhs: Option<EvalValue>,
    rhs: Option<EvalValue>,
    integer_float_division: bool,
) -> Option<EvalValue> {
    match op {
        ConditionalOperator::And | ConditionalOperator::Or => {
            let lhs = lhs.and_then(|v| v.as_bool()).unwrap_or(false);
            let rhs = rhs.and_then(|v| v.as_bool()).unwrap_or(false);
            Some(EvalValue::Bool(match op {
                ConditionalOperator::And => lhs && rhs,
                ConditionalOperator::Or => lhs || rhs,
                _ => unreachable!(),
            }))
        }
        ConditionalOperator::Eq
        | ConditionalOperator::NotEq
        | ConditionalOperator::Lt
        | ConditionalOperator::LtEq
        | ConditionalOperator::Gt
        | ConditionalOperator::GtEq
        | ConditionalOperator::EqRegex
        | ConditionalOperator::NotEqRegex => {
            let lhs = lhs?;
            let rhs = rhs?;
            Some(EvalValue::Bool(eval_comparison(op, lhs, rhs)))
        }
        ConditionalOperator::In => {
            let _ = integer_float_division;
            None
        }
    }
}

fn eval_comparison(op: ConditionalOperator, lhs: EvalValue, rhs: EvalValue) -> bool {
    match (lhs, rhs) {
        (EvalValue::Bool(lhs), EvalValue::Bool(rhs)) => match op {
            ConditionalOperator::Eq => lhs == rhs,
            ConditionalOperator::NotEq => lhs != rhs,
            _ => false,
        },
        (EvalValue::F64(lhs), EvalValue::F64(rhs)) => compare_f64(op, lhs, rhs),
        (EvalValue::F64(lhs), EvalValue::I64(rhs)) => compare_f64(op, lhs, rhs as f64),
        (EvalValue::F64(lhs), EvalValue::U64(rhs)) => compare_f64(op, lhs, rhs as f64),
        (EvalValue::I64(lhs), EvalValue::F64(rhs)) => compare_f64(op, lhs as f64, rhs),
        (EvalValue::U64(lhs), EvalValue::F64(rhs)) => compare_f64(op, lhs as f64, rhs),
        (EvalValue::I64(lhs), EvalValue::I64(rhs)) => compare_i64(op, lhs, rhs),
        (EvalValue::U64(lhs), EvalValue::U64(rhs)) => compare_u64(op, lhs, rhs),
        (EvalValue::I64(lhs), EvalValue::U64(rhs)) => compare_i64_u64(op, lhs, rhs),
        (EvalValue::U64(lhs), EvalValue::I64(rhs)) => compare_u64_i64(op, lhs, rhs),
        (EvalValue::String(lhs), EvalValue::String(rhs)) => compare_string(op, &lhs, &rhs),
        (EvalValue::String(lhs), EvalValue::Regex(rhs)) => compare_regex(op, &lhs, &rhs),
        _ => false,
    }
}

fn eval_f64_binary(op: BinaryOperator, lhs: f64, rhs: f64) -> Option<EvalValue> {
    match op {
        BinaryOperator::Add => Some(EvalValue::F64(lhs + rhs)),
        BinaryOperator::Sub => Some(EvalValue::F64(lhs - rhs)),
        BinaryOperator::Mul => Some(EvalValue::F64(lhs * rhs)),
        BinaryOperator::Div if rhs == 0.0 => Some(EvalValue::F64(0.0)),
        BinaryOperator::Div => Some(EvalValue::F64(lhs / rhs)),
        BinaryOperator::Mod => Some(EvalValue::F64(lhs % rhs)),
        BinaryOperator::BitwiseAnd | BinaryOperator::BitwiseOr | BinaryOperator::BitwiseXor => None,
    }
}

fn eval_i64_binary(
    op: BinaryOperator,
    lhs: i64,
    rhs: i64,
    integer_float_division: bool,
) -> Option<EvalValue> {
    match op {
        BinaryOperator::Add => Some(EvalValue::I64(lhs.wrapping_add(rhs))),
        BinaryOperator::Sub => Some(EvalValue::I64(lhs.wrapping_sub(rhs))),
        BinaryOperator::Mul => Some(EvalValue::I64(lhs.wrapping_mul(rhs))),
        BinaryOperator::Div if integer_float_division && rhs == 0 => Some(EvalValue::F64(0.0)),
        BinaryOperator::Div if integer_float_division => {
            Some(EvalValue::F64(lhs as f64 / rhs as f64))
        }
        BinaryOperator::Div if rhs == 0 => Some(EvalValue::I64(0)),
        BinaryOperator::Div => Some(EvalValue::I64(lhs.wrapping_div(rhs))),
        BinaryOperator::Mod if rhs == 0 => Some(EvalValue::I64(0)),
        BinaryOperator::Mod => Some(EvalValue::I64(lhs.wrapping_rem(rhs))),
        BinaryOperator::BitwiseAnd => Some(EvalValue::I64(lhs & rhs)),
        BinaryOperator::BitwiseOr => Some(EvalValue::I64(lhs | rhs)),
        BinaryOperator::BitwiseXor => Some(EvalValue::I64(lhs ^ rhs)),
    }
}

fn eval_u64_binary(op: BinaryOperator, lhs: u64, rhs: u64) -> Option<EvalValue> {
    match op {
        BinaryOperator::Add => Some(EvalValue::U64(lhs.wrapping_add(rhs))),
        BinaryOperator::Sub => Some(EvalValue::U64(lhs.wrapping_sub(rhs))),
        BinaryOperator::Mul => Some(EvalValue::U64(lhs.wrapping_mul(rhs))),
        BinaryOperator::Div if rhs == 0 => Some(EvalValue::U64(0)),
        BinaryOperator::Div => Some(EvalValue::U64(lhs.wrapping_div(rhs))),
        BinaryOperator::Mod if rhs == 0 => Some(EvalValue::U64(0)),
        BinaryOperator::Mod => Some(EvalValue::U64(lhs.wrapping_rem(rhs))),
        BinaryOperator::BitwiseAnd => Some(EvalValue::U64(lhs & rhs)),
        BinaryOperator::BitwiseOr => Some(EvalValue::U64(lhs | rhs)),
        BinaryOperator::BitwiseXor => Some(EvalValue::U64(lhs ^ rhs)),
    }
}

fn compare_f64(op: ConditionalOperator, lhs: f64, rhs: f64) -> bool {
    match op {
        ConditionalOperator::Eq => lhs == rhs,
        ConditionalOperator::NotEq => lhs != rhs,
        ConditionalOperator::Lt => lhs < rhs,
        ConditionalOperator::LtEq => lhs <= rhs,
        ConditionalOperator::Gt => lhs > rhs,
        ConditionalOperator::GtEq => lhs >= rhs,
        _ => false,
    }
}

fn compare_i64(op: ConditionalOperator, lhs: i64, rhs: i64) -> bool {
    match op {
        ConditionalOperator::Eq => lhs == rhs,
        ConditionalOperator::NotEq => lhs != rhs,
        ConditionalOperator::Lt => lhs < rhs,
        ConditionalOperator::LtEq => lhs <= rhs,
        ConditionalOperator::Gt => lhs > rhs,
        ConditionalOperator::GtEq => lhs >= rhs,
        _ => false,
    }
}

fn compare_u64(op: ConditionalOperator, lhs: u64, rhs: u64) -> bool {
    match op {
        ConditionalOperator::Eq => lhs == rhs,
        ConditionalOperator::NotEq => lhs != rhs,
        ConditionalOperator::Lt => lhs < rhs,
        ConditionalOperator::LtEq => lhs <= rhs,
        ConditionalOperator::Gt => lhs > rhs,
        ConditionalOperator::GtEq => lhs >= rhs,
        _ => false,
    }
}

fn compare_i64_u64(op: ConditionalOperator, lhs: i64, rhs: u64) -> bool {
    match op {
        ConditionalOperator::Eq => lhs >= 0 && lhs as u64 == rhs,
        ConditionalOperator::NotEq => lhs < 0 || lhs as u64 != rhs,
        ConditionalOperator::Lt => lhs < 0 || (lhs as u64) < rhs,
        ConditionalOperator::LtEq => lhs < 0 || (lhs as u64) <= rhs,
        ConditionalOperator::Gt => lhs >= 0 && (lhs as u64) > rhs,
        ConditionalOperator::GtEq => lhs >= 0 && (lhs as u64) >= rhs,
        _ => false,
    }
}

fn compare_u64_i64(op: ConditionalOperator, lhs: u64, rhs: i64) -> bool {
    match op {
        ConditionalOperator::Eq => rhs >= 0 && lhs == rhs as u64,
        ConditionalOperator::NotEq => rhs < 0 || lhs != rhs as u64,
        ConditionalOperator::Lt => rhs >= 0 && lhs < rhs as u64,
        ConditionalOperator::LtEq => rhs >= 0 && lhs <= rhs as u64,
        ConditionalOperator::Gt => rhs < 0 || lhs > rhs as u64,
        ConditionalOperator::GtEq => rhs < 0 || lhs >= rhs as u64,
        _ => false,
    }
}

fn compare_string(op: ConditionalOperator, lhs: &str, rhs: &str) -> bool {
    match op {
        ConditionalOperator::Eq => lhs == rhs,
        ConditionalOperator::NotEq => lhs != rhs,
        _ => false,
    }
}

fn compare_regex(op: ConditionalOperator, lhs: &str, rhs: &str) -> bool {
    match op {
        ConditionalOperator::EqRegex => regex::Regex::new(rhs)
            .map(|regex| regex.is_match(lhs))
            .unwrap_or(false),
        ConditionalOperator::NotEqRegex => regex::Regex::new(rhs)
            .map(|regex| !regex.is_match(lhs))
            .unwrap_or(false),
        _ => false,
    }
}
