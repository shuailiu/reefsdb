use std::collections::HashMap;

use ql::{
    Binary, BinaryOperator, ConditionalExpression, ConditionalOperator, EvalValue, Expr,
    Identifier, Literal, MapValuer, Regex, ValuerEval, VarRef, binary_cond, eval,
    eval_condition_bool,
};

fn var(name: &str) -> Expr {
    Expr::VarRef(VarRef {
        name: Identifier::from(name),
        data_type: None,
    })
}

fn cond_expr(expr: Expr) -> ConditionalExpression {
    ConditionalExpression::Expr(Box::new(expr))
}

fn cond_var(name: &str) -> ConditionalExpression {
    cond_expr(var(name))
}

fn cond_lit(literal: Literal) -> ConditionalExpression {
    cond_expr(Expr::Literal(literal))
}

fn cond(
    lhs: ConditionalExpression,
    op: ConditionalOperator,
    rhs: ConditionalExpression,
) -> ConditionalExpression {
    binary_cond(lhs, op, rhs)
}

#[test]
fn casts_eval_numeric_arithmetic_and_comparison() {
    let mut values = HashMap::new();
    values.insert("i".to_string(), EvalValue::I64(5));
    values.insert("u".to_string(), EvalValue::U64(2));
    values.insert("f".to_string(), EvalValue::F64(1.5));

    let expr = Expr::Binary(Binary {
        lhs: Box::new(var("i")),
        op: BinaryOperator::Add,
        rhs: Box::new(var("u")),
    });
    assert_eq!(eval(&expr, &values), Some(EvalValue::U64(7)));

    let expr = cond(
        cond_var("f"),
        ConditionalOperator::Gt,
        cond_lit(Literal::Integer(1)),
    );
    assert!(eval_condition_bool(&expr, &values));
}

#[test]
fn casts_eval_integer_float_division() {
    let values = HashMap::new();
    let expr = Expr::Binary(Binary {
        lhs: Box::new(Expr::Literal(Literal::Integer(5))),
        op: BinaryOperator::Div,
        rhs: Box::new(Expr::Literal(Literal::Integer(2))),
    });
    let eval = ValuerEval::new(MapValuer(&values)).with_integer_float_division(true);
    assert_eq!(eval.eval(&expr), Some(EvalValue::F64(2.5)));
}

#[test]
fn casts_eval_bool_missing_as_false() {
    let mut values = HashMap::new();
    values.insert("ok".to_string(), EvalValue::Bool(true));

    let expr = cond(
        cond_var("ok"),
        ConditionalOperator::And,
        cond_var("missing"),
    );
    assert!(!eval_condition_bool(&expr, &values));

    let expr = cond(cond_var("ok"), ConditionalOperator::Or, cond_var("missing"));
    assert!(eval_condition_bool(&expr, &values));
}

#[test]
fn casts_eval_string_and_regex() {
    let mut values = HashMap::new();
    values.insert("host".to_string(), EvalValue::String("host_1".to_string()));

    let expr = cond(
        cond_var("host"),
        ConditionalOperator::EqRegex,
        cond_lit(Literal::Regex(Regex::from("^host_[0-9]+$"))),
    );
    assert!(eval_condition_bool(&expr, &values));

    let expr = cond(
        cond_var("host"),
        ConditionalOperator::NotEq,
        cond_lit(Literal::String("host_2".to_string())),
    );
    assert!(eval_condition_bool(&expr, &values));
}

#[test]
fn casts_eval_unsupported_arithmetic_returns_none() {
    let mut values = HashMap::new();
    values.insert("s".to_string(), EvalValue::String("x".to_string()));

    let expr = Expr::Binary(Binary {
        lhs: Box::new(var("s")),
        op: BinaryOperator::Add,
        rhs: Box::new(Expr::Literal(Literal::Integer(1))),
    });
    assert_eq!(eval(&expr, &values), None);
}
