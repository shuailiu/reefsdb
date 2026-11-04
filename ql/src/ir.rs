use crate::impl_tuple_clause;
use crate::internal::ParseResult;
use crate::keywords::sql_keyword;
use crate::timestamp::*;
use crate::write_escaped;
use crate::write_quoted_string;
use nom::branch::alt;
use nom::bytes::complete::tag;
use nom::character::complete::{alpha1, alphanumeric1};
use nom::combinator::{map, not, recognize};
use nom::multi::many0_count;
use nom::multi::many1_count;
use nom::sequence::{pair, preceded};
use num_traits::cast;
use std::fmt::{self, Display, Formatter, Write};
use std::ops::Deref;
use std::ops::DerefMut;

/// Number of nanoseconds in a microsecond.
const NANOS_PER_MICRO: i64 = 1000;
/// Number of nanoseconds in a millisecond.
const NANOS_PER_MILLI: i64 = 1000 * NANOS_PER_MICRO;
/// Number of nanoseconds in a second.
const NANOS_PER_SEC: i64 = 1000 * NANOS_PER_MILLI;
/// Number of nanoseconds in a minute.
const NANOS_PER_MIN: i64 = 60 * NANOS_PER_SEC;
/// Number of nanoseconds in an hour.
const NANOS_PER_HOUR: i64 = 60 * NANOS_PER_MIN;
/// Number of nanoseconds in a day.
const NANOS_PER_DAY: i64 = 24 * NANOS_PER_HOUR;
/// Number of nanoseconds in a week.
const NANOS_PER_WEEK: i64 = 7 * NANOS_PER_DAY;

/// Binary operations, such as `1 + 2`.
#[derive(Clone, Debug, PartialEq)]
pub struct Binary {
    /// Represents the left-hand side of the binary expression.
    pub lhs: Box<Expr>,
    /// Represents the operator to apply to the binary expression.
    pub op: BinaryOperator,
    /// Represents the right-hand side of the binary expression.
    pub rhs: Box<Expr>,
}

impl Display for Binary {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let Self { lhs, op, rhs } = self;
        write!(f, "{lhs} {op} {rhs}")
    }
}

/// An arithmetic expression.
#[derive(Clone, Debug, PartialEq)]
pub enum Expr {
    /// Reference to a tag or field key.
    VarRef(VarRef),

    /// BindParameter identifier
    BindParameter(BindParameter),

    /// Literal value such as 'foo', 5 or /^(a|b)$/
    Literal(Literal),

    /// A literal wildcard (`*`) with an optional data type selection.
    Wildcard(Option<WildcardType>),

    /// A DISTINCT `<identifier>` expression.
    Distinct(Identifier),

    /// Function call
    Call(Call),

    /// Binary operations, such as `1 + 2`.
    Binary(Binary),

    /// Nested expression, such as (foo = 'bar') or (1)
    Nested(Box<Expr>),
}

impl From<Literal> for Expr {
    fn from(v: Literal) -> Self {
        Self::Literal(v)
    }
}

impl From<i64> for Expr {
    fn from(v: i64) -> Self {
        Self::Literal(v.into())
    }
}

impl From<u64> for Expr {
    fn from(v: u64) -> Self {
        Self::Literal(v.into())
    }
}

impl From<f64> for Expr {
    fn from(v: f64) -> Self {
        Self::Literal(v.into())
    }
}

impl From<u64> for Box<Expr> {
    fn from(v: u64) -> Self {
        Self::new(v.into())
    }
}

impl From<i64> for Box<Expr> {
    fn from(v: i64) -> Self {
        Self::new(v.into())
    }
}

impl From<i32> for Box<Expr> {
    fn from(v: i32) -> Self {
        Self::new((v as i64).into())
    }
}

impl Display for Expr {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::VarRef(v) => write!(f, "{v}"),
            Self::BindParameter(v) => write!(f, "{v}"),
            Self::Literal(v) => write!(f, "{v}"),
            Self::Binary(v) => write!(f, "{v}"),
            Self::Nested(v) => write!(f, "({v})"),
            Self::Call(v) => write!(f, "{v}"),
            Self::Wildcard(Some(v)) => write!(f, "*::{v}"),
            Self::Wildcard(None) => f.write_char('*'),
            Self::Distinct(v) => write!(f, "DISTINCT {v}"),
        }
    }
}

/// Traits to help creating InfluxQL [`Expr`]s containing
/// a [`VarRef`].
pub trait AsVarRefExpr {
    /// Creates an InfluxQL [`VarRef`] expression.
    fn to_var_ref_expr(&self) -> Expr;
}

impl AsVarRefExpr for str {
    fn to_var_ref_expr(&self) -> Expr {
        Expr::VarRef(VarRef {
            name: self.into(),
            data_type: None,
        })
    }
}

/// A type that represents an InfluxQL bind parameter.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct BindParameter(pub(crate) String);

impl_tuple_clause!(BindParameter, String);

impl From<&str> for BindParameter {
    fn from(s: &str) -> Self {
        Self(s.to_string())
    }
}

impl Display for BindParameter {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_char('$')?;
        write_quoted_string!(f, '"', self.0.as_str(), unquoted_parameter, '\n' => "\\n", '\\' => "\\\\", '"' => "\\\"");
        Ok(())
    }
}

/// Parse an unquoted InfluxQL bind parameter.
fn unquoted_parameter(i: &str) -> ParseResult<&str, &str> {
    recognize(many1_count(alt((alphanumeric1, tag("_")))))(i)
}

/// Specifies the data type of a wildcard (`*`) when using the `::` operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WildcardType {
    /// Indicates the wildcard refers to tags only.
    Tag,

    /// Indicates the wildcard refers to fields only.
    Field,
}

impl Display for WildcardType {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Tag => f.write_str("tag"),
            Self::Field => f.write_str("field"),
        }
    }
}

/// Represents the primitive data types of a [`Expr::VarRef`] when specified
/// using a [cast operation][cast].
///
/// InfluxQL only supports casting between [`Self::Float`] and [`Self::Integer`] types.
///
/// [cast]: https://docs.influxdata.com/influxdb/v1.8/query_language/explore-data/#cast-operations
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum VarRefDataType {
    /// Represents a 64-bit float.
    Float,
    /// Represents a 64-bit integer.
    Integer,
    /// Represents a 64-bit unsigned integer.
    Unsigned,
    /// Represents a UTF-8 string.
    String,
    /// Represents a boolean.
    Boolean,
    /// Represents a field.
    Field,
    /// Represents a tag.
    Tag,
    /// Represents a timestamp.
    Timestamp,
    /// Represents unknown data type.
    UnKnown,
    /// Duration means the data type is a duration of time.
    Duration,
    /// AnyField means the data type is any field.
    AnyField,
}

impl VarRefDataType {
    /// Returns true if the receiver is a data type that identifies as a field type.
    pub fn is_field_type(&self) -> bool {
        *self < Self::Tag
    }

    /// Returns true if the receiver is a data type that identifies as a tag type.
    pub fn is_tag_type(&self) -> bool {
        *self == Self::Tag
    }

    /// Returns true if the receiver is a numeric type.
    pub fn is_numeric_type(&self) -> bool {
        *self <= Self::Unsigned
    }

    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(VarRefDataType::Float),
            1 => Some(VarRefDataType::Integer),
            2 => Some(VarRefDataType::Unsigned),
            3 => Some(VarRefDataType::String),
            4 => Some(VarRefDataType::Boolean),
            5 => Some(VarRefDataType::Field),
            6 => Some(VarRefDataType::Tag),
            7 => Some(VarRefDataType::Timestamp),
            8 => Some(VarRefDataType::UnKnown),
            9 => Some(VarRefDataType::Duration),
            10 => Some(VarRefDataType::AnyField),
            _ => None,
        }
    }
}

impl Display for VarRefDataType {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Float => f.write_str("float"),
            Self::Integer => f.write_str("integer"),
            Self::Unsigned => f.write_str("unsigned"),
            Self::String => f.write_str("string"),
            Self::Boolean => f.write_str("boolean"),
            Self::Tag => f.write_str("tag"),
            Self::Field => f.write_str("field"),
            Self::Timestamp => f.write_str("timestamp"),
            Self::UnKnown => f.write_str("unknown"),
            Self::Duration => f.write_str("duration"),
            Self::AnyField => f.write_str("anyfield"),
        }
    }
}

/// A type that represents an InfluxQL identifier.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Ord, PartialOrd)]
pub struct Identifier(pub(crate) String);

impl_tuple_clause!(Identifier, String);

impl From<&str> for Identifier {
    fn from(s: &str) -> Self {
        Self(s.to_string())
    }
}

impl Display for Identifier {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write_quoted_string!(f, '"', self.0.as_str(), unquoted_identifier, '\n' => "\\n", '\\' => "\\\\", '"' => "\\\"");
        Ok(())
    }
}

/// Parse an unquoted identifier.
pub(crate) fn unquoted_identifier(i: &str) -> ParseResult<&str, &str> {
    preceded(
        not(sql_keyword),
        recognize(pair(
            alt((alpha1, tag("_"))),
            many0_count(alt((alphanumeric1, tag("_")))),
        )),
    )(i)
}

/// An InfluxQL unary operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOperator {
    /// Represents the unary `+` operator.
    Plus,
    /// Represents the unary `-` operator.
    Minus,
}

impl Display for UnaryOperator {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Plus => f.write_char('+'),
            Self::Minus => f.write_char('-'),
        }
    }
}

/// An InfluxQL binary operators.
#[derive(Clone, Debug, Copy, PartialEq, Eq)]
pub enum BinaryOperator {
    /// Represents the `+` operator.
    Add,
    /// Represents the `-` operator.
    Sub,
    /// Represents the `*` operator.
    Mul,
    /// Represents the `/` operator.
    Div,
    /// Represents the `%` or modulus operator.
    Mod,
    /// Represents the `&` or bitwise-and operator.
    BitwiseAnd,
    /// Represents the `|` or bitwise-or operator.
    BitwiseOr,
    /// Represents the `^` or bitwise-xor operator.
    BitwiseXor,
}

impl BinaryOperator {
    fn reduce_number<T>(&self, lhs: T, rhs: T) -> T
    where
        T: num_traits::NumOps,
        T: num_traits::identities::Zero,
    {
        match self {
            Self::Add => lhs + rhs,
            Self::Sub => lhs - rhs,
            Self::Mul => lhs * rhs,
            // Divide by zero yields zero per
            // https://github.com/influxdata/influxql/blob/1ba470371ec093d57a726b143fe6ccbacf1b452b/ast.go#L5216-L5218
            Self::Div if rhs.is_zero() => T::zero(),
            Self::Div => lhs / rhs,
            Self::Mod => lhs % rhs,
            _ => unreachable!(),
        }
    }

    /// Return a value by applying the operation defined by the receiver.
    pub fn reduce<T: num_traits::int::PrimInt>(&self, lhs: T, rhs: T) -> T {
        match self {
            Self::Add | Self::Sub | Self::Mul | Self::Div | Self::Mod => {
                self.reduce_number(lhs, rhs)
            }
            Self::BitwiseAnd => lhs & rhs,
            Self::BitwiseOr => lhs | rhs,
            Self::BitwiseXor => lhs ^ rhs,
        }
    }

    /// Return a value by applying the operation defined by the receiver or [`None`]
    /// if the operation is not supported.
    pub fn try_reduce<T, U>(&self, lhs: T, rhs: U) -> Option<T>
    where
        T: num_traits::Float,
        U: num_traits::NumOps,
        U: num_traits::NumCast,
    {
        match self {
            Self::Add | Self::Sub | Self::Mul | Self::Div | Self::Mod => Some(self.reduce_number(
                lhs,
                match cast(rhs) {
                    Some(v) => v,
                    None => return None,
                },
            )),
            _ => None,
        }
    }
}

impl Display for BinaryOperator {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Add => f.write_char('+'),
            Self::Sub => f.write_char('-'),
            Self::Mul => f.write_char('*'),
            Self::Div => f.write_char('/'),
            Self::Mod => f.write_char('%'),
            Self::BitwiseAnd => f.write_char('&'),
            Self::BitwiseOr => f.write_char('|'),
            Self::BitwiseXor => f.write_char('^'),
        }
    }
}

/// Reference to a tag or field key.
#[derive(Clone, Debug, Ord, PartialOrd, Eq, PartialEq, Hash)]
pub struct VarRef {
    /// The name of the tag or field.
    pub name: Identifier,

    /// An optional data type selection specified using the `::` operator.
    ///
    /// When the `::` operator follows an identifier, it instructs InfluxQL to fetch
    /// only data of the matching data type.
    ///
    /// The `::` operator appears after an [`Identifier`] and may be described using
    /// the following EBNF:
    ///
    /// ```text
    /// variable_ref ::= identifier ( "::" data_type )?
    /// data_type    ::= "float" | "integer" | "boolean" | "string" | "tag" | "field"
    /// ```
    ///
    /// For example:
    ///
    /// ```text
    /// SELECT foo::field, host::tag, usage_idle::integer, idle::boolean FROM cpu
    /// ```
    ///
    /// Specifies the following:
    ///
    /// * `foo::field` will return a field of any data type named `foo`
    /// * `host::tag` will return a tag named `host`
    /// * `usage_idle::integer` will return either a float or integer field named `usage_idle`,
    ///   and casting it to an `integer`
    /// * `idle::boolean` will return a field named `idle` that has a matching data type of
    ///    `boolean`
    pub data_type: Option<VarRefDataType>,
}

impl Display for VarRef {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let Self { name, data_type } = self;
        write!(f, "{name}")?;
        if let Some(d) = data_type {
            write!(f, "::{d}")?;
        }
        Ok(())
    }
}

/// Represents an InfluxQL duration in nanoseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Duration(pub(crate) i64);

impl_tuple_clause!(Duration, i64);

static DIVISORS: [(i64, &str); 8] = [
    (NANOS_PER_WEEK, "w"),
    (NANOS_PER_DAY, "d"),
    (NANOS_PER_HOUR, "h"),
    (NANOS_PER_MIN, "m"),
    (NANOS_PER_SEC, "s"),
    (NANOS_PER_MILLI, "ms"),
    (NANOS_PER_MICRO, "us"),
    (1, "ns"),
];

impl Display for Duration {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let v = if self.0.is_negative() {
            write!(f, "-")?;
            -self.0
        } else {
            self.0
        };
        match v {
            0 => f.write_str("0s")?,
            mut i => {
                // only return the divisors that are > self
                for (div, unit) in DIVISORS.iter().filter(|(div, _)| v > *div) {
                    let units = i / div;
                    if units > 0 {
                        write!(f, "{units}{unit}")?;
                        i -= units * div;
                    }
                }
            }
        }

        Ok(())
    }
}

// impl Deref for Duration {
//     type Target = i64;
//     fn deref(&self) -> &Self::Target {
//         &self.0
//     }
// }

/// An unescaped regular expression.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Regex(pub(crate) String);

impl_tuple_clause!(Regex, String);

impl Display for Regex {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_char('/')?;
        write_escaped!(f, self.0, '/' => "\\/");
        f.write_char('/')
    }
}

impl From<&str> for Regex {
    fn from(v: &str) -> Self {
        Self(v.into())
    }
}

/// Primitive InfluxQL literal values, such as strings and regular expressions.
#[derive(Clone, Debug, PartialEq)]
pub enum Literal {
    /// Signed integer literal.
    Integer(i64),

    /// Unsigned integer literal.
    Unsigned(u64),

    /// Float literal.
    Float(f64),

    /// Unescaped string literal.
    String(String),

    /// Boolean literal.
    Boolean(bool),

    /// Duration literal in nanoseconds.
    Duration(Duration),

    /// Unescaped regular expression literal.
    Regex(Regex),

    /// A timestamp identified in a time range expression of a conditional expression.
    Timestamp(Timestamp),
}

impl From<String> for Literal {
    fn from(v: String) -> Self {
        Self::String(v)
    }
}

impl From<u64> for Literal {
    fn from(v: u64) -> Self {
        Self::Unsigned(v)
    }
}

impl From<i64> for Literal {
    fn from(v: i64) -> Self {
        Self::Integer(v)
    }
}

impl From<f64> for Literal {
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}

impl From<bool> for Literal {
    fn from(v: bool) -> Self {
        Self::Boolean(v)
    }
}

impl From<Duration> for Literal {
    fn from(v: Duration) -> Self {
        Self::Duration(v)
    }
}

impl From<Regex> for Literal {
    fn from(v: Regex) -> Self {
        Self::Regex(v)
    }
}

impl Display for Literal {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Integer(v) => write!(f, "{v}"),
            Self::Unsigned(v) => write!(f, "{v}"),
            Self::Float(v) => write!(f, "{v}"),
            Self::String(v) => {
                f.write_char('\'')?;
                write_escaped!(f, v, '\n' => "\\n", '\\' => "\\\\", '\'' => "\\'", '"' => "\\\"");
                f.write_char('\'')
            }
            Self::Boolean(v) => write!(f, "{}", if *v { "true" } else { "false" }),
            Self::Duration(v) => write!(f, "{v}"),
            Self::Regex(v) => write!(f, "{v}"),
            Self::Timestamp(ts) => write!(f, "{}", ts.to_rfc3339()),
        }
    }
}

/// Function call
#[derive(Clone, Debug, PartialEq)]
pub struct Call {
    /// Represents the name of the function call.
    pub name: String,

    /// Represents the list of arguments to the function call.
    pub args: Vec<Expr>,
}

impl Display for Call {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let Self { name, args } = self;
        write!(f, "{name}(")?;
        if !args.is_empty() {
            let args = args.as_slice();
            write!(f, "{}", args[0])?;
            for arg in &args[1..] {
                write!(f, ", {arg}")?;
            }
        }
        write!(f, ")")
    }
}

// ///////////////////////////////////////////////////////////////////
// /////////////// conditional ///////////////////////////////////////
// ///////////////////////////////////////////////////////////////////

/// Represents one of the conditional operators supported by [`ConditionalExpression::Binary`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConditionalOperator {
    /// Represents the `=` operator.
    Eq,
    /// Represents the `!=` or `<>` operator.
    NotEq,
    /// Represents the `=~` (regular expression equals) operator.
    EqRegex,
    /// Represents the `!~` (regular expression not equals) operator.
    NotEqRegex,
    /// Represents the `<` operator.
    Lt,
    /// Represents the `<=` operator.
    LtEq,
    /// Represents the `>` operator.
    Gt,
    /// Represents the `>=` operator.
    GtEq,
    /// Represents the `IN` operator.
    In,
    /// Represents the `AND` operator.
    And,
    /// Represents the `OR` operator.
    Or,
}

impl Display for ConditionalOperator {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Eq => f.write_char('='),
            Self::NotEq => f.write_str("!="),
            Self::EqRegex => f.write_str("=~"),
            Self::NotEqRegex => f.write_str("!~"),
            Self::Lt => f.write_char('<'),
            Self::LtEq => f.write_str("<="),
            Self::Gt => f.write_char('>'),
            Self::GtEq => f.write_str(">="),
            Self::In => f.write_str("IN"),
            Self::And => f.write_str("AND"),
            Self::Or => f.write_str("OR"),
        }
    }
}

/// Conditional binary operations, such as `foo = 'bar'` or `true AND false`.
#[derive(Debug, Clone, PartialEq)]
pub struct ConditionalBinary {
    /// Represents the left-hand side of the conditional binary expression.
    pub lhs: Box<ConditionalExpression>,
    /// Represents the operator to apply to the conditional binary expression.
    pub op: ConditionalOperator,
    /// Represents the right-hand side of the conditional binary expression.
    pub rhs: Box<ConditionalExpression>,
}

impl Display for ConditionalBinary {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let Self { lhs, op, rhs } = self;
        write!(f, "{lhs} {op} {rhs}")
    }
}

/// Represents a conditional expression.
#[derive(Clone, Debug, PartialEq)]
pub enum ConditionalExpression {
    /// Represents an arithmetic expression.
    Expr(Box<Expr>),

    /// Binary operations, such as `foo = 'bar'` or `true AND false`.
    Binary(ConditionalBinary),

    /// Represents a conditional expression enclosed in parenthesis.
    Grouped(Box<ConditionalExpression>),
}

impl ConditionalExpression {
    /// Returns the inner arithmetic [`Expr`].
    pub fn expr(&self) -> Option<&Expr> {
        if let Self::Expr(expr) = self {
            Some(expr)
        } else {
            None
        }
    }

    /// Return `self == other`
    pub fn eq(self, other: Self) -> Self {
        binary_cond(self, ConditionalOperator::Eq, other)
    }

    /// Return `self != other`
    pub fn not_eq(self, other: Self) -> Self {
        binary_cond(self, ConditionalOperator::NotEq, other)
    }

    /// Return `self > other`
    pub fn gt(self, other: Self) -> Self {
        binary_cond(self, ConditionalOperator::Gt, other)
    }

    /// Return `self >= other`
    pub fn gt_eq(self, other: Self) -> Self {
        binary_cond(self, ConditionalOperator::GtEq, other)
    }

    /// Return `self < other`
    pub fn lt(self, other: Self) -> Self {
        binary_cond(self, ConditionalOperator::Lt, other)
    }

    /// Return `self <= other`
    pub fn lt_eq(self, other: Self) -> Self {
        binary_cond(self, ConditionalOperator::LtEq, other)
    }

    /// Return `self AND other`
    pub fn and(self, other: Self) -> Self {
        binary_cond(self, ConditionalOperator::And, other)
    }

    /// Return `self OR other`
    pub fn or(self, other: Self) -> Self {
        binary_cond(self, ConditionalOperator::Or, other)
    }
}

impl Display for ConditionalExpression {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Expr(v) => fmt::Display::fmt(v, f),
            Self::Binary(v) => fmt::Display::fmt(v, f),
            Self::Grouped(v) => write!(f, "({v})"),
        }
    }
}

impl From<Literal> for ConditionalExpression {
    fn from(v: Literal) -> Self {
        Self::Expr(Box::new(Expr::Literal(v)))
    }
}

/// Return a new conditional expression, `lhs op rhs`.
pub fn binary_cond(
    lhs: ConditionalExpression,
    op: ConditionalOperator,
    rhs: ConditionalExpression,
) -> ConditionalExpression {
    ConditionalExpression::Binary(ConditionalBinary {
        lhs: Box::new(lhs),
        op,
        rhs: Box::new(rhs),
    })
}

/// Represents the `WHERE` clause of a statement.
#[derive(Debug, Clone, PartialEq)]
pub struct WhereClause(pub(crate) ConditionalExpression);

impl WhereClause {
    /// Create an instance of a `WhereClause` using `expr`
    pub fn new(expr: ConditionalExpression) -> Self {
        Self(expr)
    }
}

impl DerefMut for WhereClause {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl Deref for WhereClause {
    type Target = ConditionalExpression;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Display for WhereClause {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "WHERE {}", self.0)
    }
}

// /// Parse a `WHERE` clause.
// pub(crate) fn where_clause(i: &str) -> ParseResult<&str, WhereClause> {
//     preceded(
//         pair(keyword("WHERE"), ws0),
//         map(conditional_expression, WhereClause),
//     )(i)
// }

/// Represents an InfluxQL `ORDER BY` clause.
#[derive(Default, Debug, Clone, Copy, Eq, PartialEq)]
pub enum OrderByClause {
    /// Signals the `ORDER BY` is in ascending order.
    #[default]
    Ascending,

    /// Signals the `ORDER BY` is in descending order.
    Descending,
}

impl OrderByClause {
    /// Return `true` if the order by clause is ascending.
    pub fn is_ascending(self) -> bool {
        matches!(self, Self::Ascending)
    }
}

impl Display for OrderByClause {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "ORDER BY TIME {}",
            match self {
                Self::Ascending => "ASC",
                Self::Descending => "DESC",
            }
        )
    }
}

/// Represents a `TIME` dimension in a `GROUP BY` clause.
#[derive(Clone, Debug, PartialEq)]
pub struct TimeDimension {
    /// The first argument of the `TIME` call.
    pub interval: Expr,
    /// An optional second argument to specify the offset applied to the `TIME` call.
    pub offset: Option<Expr>,
}

impl Display for TimeDimension {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "TIME({}", self.interval)?;
        if let Some(offset) = &self.offset {
            write!(f, ", {offset}")?;
        }
        write!(f, ")")
    }
}

/// Represents a dimension of a `GROUP BY` clause.
#[derive(Clone, Debug, PartialEq)]
pub enum Dimension {
    /// Represents a `TIME` call in a `GROUP BY` clause.
    Time(TimeDimension),

    /// Represents a literal tag reference in a `GROUP BY` clause.
    VarRef(VarRef),

    /// Represents a regular expression in a `GROUP BY` clause.
    Regex(Regex),

    /// Represents a wildcard in a `GROUP BY` clause.
    Wildcard,
}

impl Display for Dimension {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Time(v) => Display::fmt(v, f),
            Self::VarRef(v) => Display::fmt(v, f),
            Self::Regex(v) => Display::fmt(v, f),
            Self::Wildcard => f.write_char('*'),
        }
    }
}

/// Fill behavior for grouped queries.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum FillClause {
    /// Empty aggregate windows will contain null values and is specified as `fill(null)`
    ///
    /// This is the default behavior of a `SELECT` statement, when the `FILL` clause is omitted.
    #[default]
    Null,

    /// Empty aggregate windows will be discarded and is specified as `fill(none)`.
    None,

    /// Empty aggregate windows will be filled with the specified numerical value and is specified as
    /// `fill(<value>)`
    Value(Number),

    /// Empty aggregate windows will be filled with the value from the previous aggregate window
    /// and is specified as `fill(previous)`
    Previous,

    /// Empty aggregate windows will be filled with a value that is the linear interpolation of
    /// the prior two non-null window values and is specified as `fill(linear)`
    Linear,
}

impl Display for FillClause {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("FILL(")?;
        match self {
            Self::Null => f.write_str("NULL")?,
            Self::None => f.write_str("NONE")?,
            Self::Value(v) => fmt::Display::fmt(v, f)?,
            Self::Previous => f.write_str("PREVIOUS")?,
            Self::Linear => f.write_str("LINEAR")?,
        }
        f.write_str(")")
    }
}

/// Represents any signed number.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Number {
    /// Contains a 64-bit integer.
    Integer(i64),
    /// Contains a 64-bit float.
    Float(f64),
}

impl Display for Number {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Integer(v) => fmt::Display::fmt(v, f),
            Self::Float(v) => fmt::Display::fmt(v, f),
        }
    }
}

impl From<f64> for Number {
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}

impl From<i64> for Number {
    fn from(v: i64) -> Self {
        Self::Integer(v)
    }
}

// /// Represents a measurement name as either an identifier or a regular expression.
// #[derive(Clone, Debug, PartialEq, Eq)]
// pub enum MeasurementName {
//     /// A measurement name expressed as an [`Identifier`].
//     Name(Identifier),

//     /// A measurement name expressed as a [`Regex`].
//     Regex(Regex),
// }

// impl Parser for MeasurementName {
//     /// Parse a measurement name, which may be an identifier or a regular expression.
//     fn parse(i: &str) -> ParseResult<&str, Self> {
//         alt((
//             map(identifier, MeasurementName::Name),
//             map(regex, MeasurementName::Regex),
//         ))(i)
//     }
// }

// impl Display for MeasurementName {
//     fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
//         match self {
//             Self::Name(ident) => fmt::Display::fmt(ident, f),
//             Self::Regex(regex) => fmt::Display::fmt(regex, f),
//         }
//     }
// }

// /// Represents a fully-qualified, 3-part measurement name.
// #[derive(Clone, Debug, PartialEq, Eq)]
// pub struct QualifiedMeasurementName {
//     /// An optional database name.
//     pub database: Option<Identifier>,

//     /// An optional retention policy.
//     pub retention_policy: Option<Identifier>,

//     /// The measurement name.
//     pub name: MeasurementName,
// }

// impl Display for QualifiedMeasurementName {
//     fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
//         match self {
//             Self {
//                 database: None,
//                 retention_policy: None,
//                 name,
//             } => write!(f, "{name}"),
//             Self {
//                 database: Some(db),
//                 retention_policy: None,
//                 name,
//             } => write!(f, "{db}..{name}"),
//             Self {
//                 database: None,
//                 retention_policy: Some(rp),
//                 name,
//             } => write!(f, "{rp}.{name}"),
//             Self {
//                 database: Some(db),
//                 retention_policy: Some(rp),
//                 name,
//             } => write!(f, "{db}.{rp}.{name}"),
//         }
//     }
// }

/// Measurement selected by a storage scan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Measurement {
    /// a fully-qualified measurement name.
    //  pub name: QualifiedMeasurementName,
    pub name: String,
    /// query for system meta data or time sries data.
    /// _series, _field_keys, _tag_keys, or empty
    pub system_iterator: Option<String>,
}

impl Measurement {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            system_iterator: None,
        }
    }

    pub fn with_system_iterator(
        name: impl Into<String>,
        system_iterator: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            system_iterator: Some(system_iterator.into()),
        }
    }
}

/// Implements common behaviour for u64 tuple-struct types
#[macro_export]
macro_rules! impl_tuple_clause {
    ($NAME:ident, $FOR:ty) => {
        impl $NAME {
            /// Create a new instance with the specified value.
            pub fn new(value: $FOR) -> Self {
                Self(value)
            }
        }

        impl std::ops::DerefMut for $NAME {
            fn deref_mut(&mut self) -> &mut Self::Target {
                &mut self.0
            }
        }

        impl std::ops::Deref for $NAME {
            type Target = $FOR;

            fn deref(&self) -> &Self::Target {
                &self.0
            }
        }

        impl From<$FOR> for $NAME {
            fn from(value: $FOR) -> Self {
                Self(value)
            }
        }
    };
}

/// Writes `S` to `F`, mapping any characters `FROM` => `TO` their escaped equivalents.
#[macro_export]
macro_rules! write_escaped {
    ($F: expr_2021, $STRING: expr_2021 $(, $FROM:expr_2021 => $TO:expr_2021)+) => {
        for c in $STRING.chars() {
            match c {
                $(
                $FROM => $F.write_str($TO)?,
                )+
                _ => $F.write_char(c)?,
            }
        }
    };
}

/// Writes `S` to `F`, optionally surrounding in `QUOTE`s, if FN(S) fails,
/// and mapping any characters `FROM` => `TO` their escaped equivalents.
#[macro_export]
macro_rules! write_quoted_string {
    ($F: expr_2021, $QUOTE: literal, $STRING: expr_2021, $FN: expr_2021 $(, $FROM:expr_2021 => $TO:expr_2021)+) => {
        if nom::sequence::terminated($FN, nom::combinator::eof)($STRING).is_ok() {
            $F.write_str($STRING)?;
        } else {
            // must be escaped
            $F.write_char($QUOTE)?;
            for c in $STRING.chars() {
                match c {
                    $(
                    $FROM => $F.write_str($TO)?,
                    )+
                    _ => $F.write_char(c)?,
                }
            }
            $F.write_char($QUOTE)?;
        }
    };
}
