// Predicate translation: DataFusion filter `Expr`s -> storage push-down.
//
// This module is the firewall where `datafusion::Expr` stops: it produces only
// plain data (an i64 nanosecond time range) that the storage adapter feeds to
// `IteratorOptions.start_time/end_time`. Anything it cannot translate is left
// for DataFusion's `FilterExec` to re-apply, so correctness never depends on
// translation completeness.
//
// P2.1 scope: time-range extraction only. Tag push-down (-> ConditionalExpression
// for TSI index pruning) is a later increment.

use std::collections::HashSet;

use datafusion::logical_expr::{BinaryExpr, Expr, Operator};
use datafusion::scalar::ScalarValue;
use ql::{QL_MAX_TIME, QL_MIN_TIME};

/// Inclusive time bounds in nanoseconds, matching `IteratorOptions`
/// (`end_time` is inclusive). Defaults to the full range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeBounds {
    pub start: i64,
    pub end: i64,
}

impl Default for TimeBounds {
    fn default() -> Self {
        TimeBounds {
            start: QL_MIN_TIME,
            end: QL_MAX_TIME,
        }
    }
}

/// Result of translating a measurement's filters.
pub struct Pushdown {
    /// Intersected time range to push into the scan.
    pub time: TimeBounds,
    /// AND-ed tag equalities (`tag = value`) to push into the TSI index as a
    /// series prune. Reported `Inexact` (the `FilterExec` re-applies them), so
    /// correctness never depends on this — it is purely a "scan fewer series"
    /// optimization. Only equalities on KNOWN tag columns are collected.
    pub tag_equals: Vec<(String, String)>,
    /// Per-filter verdict, aligned with the input slice: `true` means the scan
    /// fully applies it (DataFusion may drop it), `false` means residual. Tag
    /// equalities stay `false` because they are pushed only `Inexact`.
    pub handled: Vec<bool>,
}

/// Extracts a pushed-down time range and tag-equality prunes from `filters`.
/// `time_col` is the timestamp column; `tag_keys` is the set of real tag columns
/// (so a same-named string FIELD is never mistaken for a tag — pushing a bogus
/// tag would make the index return zero series and silently drop rows).
///
/// Only `time <op> <ts-literal>` (and reversed) and `tag = <string-literal>`
/// (and reversed) are recognized; everything else is left residual.
pub fn translate(filters: &[Expr], time_col: &str, tag_keys: &HashSet<String>) -> Pushdown {
    let mut time = TimeBounds::default();
    let mut tag_equals = Vec::new();
    let mut handled = vec![false; filters.len()];

    for (i, f) in filters.iter().enumerate() {
        if let Some((op, ts)) = match_time_cmp(f, time_col) {
            match op {
                Operator::Gt => time.start = time.start.max(ts.saturating_add(1)),
                Operator::GtEq => time.start = time.start.max(ts),
                Operator::Lt => time.end = time.end.min(ts.saturating_sub(1)),
                Operator::LtEq => time.end = time.end.min(ts),
                Operator::Eq => {
                    time.start = time.start.max(ts);
                    time.end = time.end.min(ts);
                }
                _ => continue, // not a range op -> leave residual
            }
            handled[i] = true;
        } else if let Some((key, value)) = match_tag_eq(f, tag_keys) {
            // Pushed to the index, but Inexact -> FilterExec re-applies; leave
            // handled[i] = false.
            tag_equals.push((key, value));
        }
    }

    Pushdown {
        time,
        tag_equals,
        handled,
    }
}

/// Whether a single filter is a time comparison the scan fully applies (so the
/// provider can report `Exact` push-down for it).
pub fn is_pushable_time(expr: &Expr, time_col: &str) -> bool {
    match_time_cmp(expr, time_col).is_some()
}

/// Whether a single filter is a `tag = <string>` equality on a known tag (so the
/// provider can report `Inexact` push-down — the scan prunes series at the index,
/// the FilterExec still re-applies for exact semantics).
pub fn is_pushable_tag(expr: &Expr, tag_keys: &HashSet<String>) -> bool {
    match_tag_eq(expr, tag_keys).is_some()
}

/// Matches `tag = <string-literal>` or `<string-literal> = tag`, where `tag` is a
/// column in `tag_keys`. Only `Eq` is pushed (it maps to a direct TSI series-id
/// lookup); other operators fall through to row filtering.
fn match_tag_eq(expr: &Expr, tag_keys: &HashSet<String>) -> Option<(String, String)> {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = expr else {
        return None;
    };
    if *op != Operator::Eq {
        return None;
    }
    if let Some(name) = tag_column(left, tag_keys) {
        Some((name, as_utf8(right)?))
    } else if let Some(name) = tag_column(right, tag_keys) {
        Some((name, as_utf8(left)?))
    } else {
        None
    }
}

/// The column name if `expr` is a bare reference to a known tag column.
fn tag_column(expr: &Expr, tag_keys: &HashSet<String>) -> Option<String> {
    match expr {
        Expr::Column(c) if tag_keys.contains(&c.name) => Some(c.name.clone()),
        _ => None,
    }
}

/// Extracts an owned UTF-8 string from a string literal.
fn as_utf8(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Literal(ScalarValue::Utf8(Some(s)), None)
        | Expr::Literal(ScalarValue::LargeUtf8(Some(s)), None) => Some(s.clone()),
        _ => None,
    }
}

/// Matches `time <op> <ts>` or `<ts> <op> time`, returning the operator oriented
/// so that `time <op> ts` holds, plus the literal as i64 nanoseconds.
fn match_time_cmp(expr: &Expr, time_col: &str) -> Option<(Operator, i64)> {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = expr else {
        return None;
    };

    if is_time_col(left, time_col) {
        let ts = as_nanos(right)?;
        Some((*op, ts))
    } else if is_time_col(right, time_col) {
        // Flip so the column is on the left: `ts <op> time` == `time <flip(op)> ts`.
        let ts = as_nanos(left)?;
        Some((flip(*op), ts))
    } else {
        None
    }
}

fn is_time_col(expr: &Expr, time_col: &str) -> bool {
    match expr {
        Expr::Column(c) => c.name == time_col,
        // A cast around the time column (DataFusion sometimes wraps it) still
        // refers to the same column for our purposes.
        Expr::Cast(c) => is_time_col(&c.expr, time_col),
        _ => false,
    }
}

/// Extracts an i64 nanosecond value from a timestamp/int literal.
fn as_nanos(expr: &Expr) -> Option<i64> {
    let lit = match expr {
        Expr::Literal(v, None) => v,
        Expr::Cast(c) => return as_nanos(&c.expr),
        _ => return None,
    };
    match lit {
        ScalarValue::TimestampNanosecond(Some(v), _) => Some(*v),
        ScalarValue::TimestampMicrosecond(Some(v), _) => v.checked_mul(1_000),
        ScalarValue::TimestampMillisecond(Some(v), _) => v.checked_mul(1_000_000),
        ScalarValue::TimestampSecond(Some(v), _) => v.checked_mul(1_000_000_000),
        ScalarValue::Int64(Some(v)) => Some(*v),
        _ => None,
    }
}

fn flip(op: Operator) -> Operator {
    match op {
        Operator::Gt => Operator::Lt,
        Operator::GtEq => Operator::LtEq,
        Operator::Lt => Operator::Gt,
        Operator::LtEq => Operator::GtEq,
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::logical_expr::{col, lit};

    fn ts(ns: i64) -> Expr {
        lit(ScalarValue::TimestampNanosecond(Some(ns), None))
    }

    fn no_tags() -> HashSet<String> {
        HashSet::new()
    }

    fn tags(keys: &[&str]) -> HashSet<String> {
        keys.iter().map(|k| k.to_string()).collect()
    }

    #[test]
    fn extracts_half_open_range() {
        // time >= 100 AND time < 300  ->  [100, 299]
        let filters = vec![col("time").gt_eq(ts(100)), col("time").lt(ts(300))];
        let p = translate(&filters, "time", &no_tags());
        assert_eq!(
            p.time,
            TimeBounds {
                start: 100,
                end: 299
            }
        );
        assert_eq!(p.handled, vec![true, true]);
    }

    #[test]
    fn reversed_operands_are_oriented() {
        // 200 <= time  ->  time >= 200
        let filters = vec![ts(200).lt_eq(col("time"))];
        let p = translate(&filters, "time", &no_tags());
        assert_eq!(p.time.start, 200);
        assert_eq!(p.handled, vec![true]);
    }

    #[test]
    fn non_time_filter_is_residual() {
        // With no tag columns declared, host=a is neither time nor tag.
        let filters = vec![col("host").eq(lit("a"))];
        let p = translate(&filters, "time", &no_tags());
        assert_eq!(p.time, TimeBounds::default());
        assert!(p.tag_equals.is_empty());
        assert_eq!(p.handled, vec![false]);
        assert!(!is_pushable_time(&filters[0], "time"));
    }

    #[test]
    fn eq_pins_both_bounds() {
        let filters = vec![col("time").eq(ts(150))];
        let p = translate(&filters, "time", &no_tags());
        assert_eq!(
            p.time,
            TimeBounds {
                start: 150,
                end: 150
            }
        );
    }

    #[test]
    fn tag_equality_on_known_tag_is_pushed() {
        let tk = tags(&["host"]);
        // both `host = 'a'` and the reversed `'a' = host`
        let filters = vec![col("host").eq(lit("a")), lit("b").eq(col("host"))];
        let p = translate(&filters, "time", &tk);
        assert_eq!(
            p.tag_equals,
            vec![
                ("host".to_string(), "a".to_string()),
                ("host".to_string(), "b".to_string()),
            ]
        );
        // Inexact push -> handled stays false (FilterExec keeps re-applying).
        assert_eq!(p.handled, vec![false, false]);
        assert!(is_pushable_tag(&filters[0], &tk));
    }

    #[test]
    fn non_tag_column_and_non_eq_are_not_pushed() {
        let tk = tags(&["host"]);
        // `region` is not a declared tag -> not pushed (could be a string field).
        let f1 = vec![col("region").eq(lit("x"))];
        assert!(translate(&f1, "time", &tk).tag_equals.is_empty());
        // `!=` does not map to an index prune -> not pushed.
        let f2 = vec![col("host").not_eq(lit("a"))];
        assert!(translate(&f2, "time", &tk).tag_equals.is_empty());
        assert!(!is_pushable_tag(&f1[0], &tk));
    }
}
