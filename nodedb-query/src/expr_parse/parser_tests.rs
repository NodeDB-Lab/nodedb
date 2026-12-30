// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use nodedb_types::Value;
use rust_decimal::Decimal;

use super::*;

fn crs() -> nodedb_crs::CrsContext<'static> {
    nodedb_crs::CrsContext::builtin_only()
}

fn parse_ok(text: &str) -> (SqlExpr, Vec<String>) {
    parse_generated_expr(text).unwrap()
}

#[test]
fn simple_arithmetic() {
    let (expr, deps) = parse_ok("price * (1 + tax_rate)");
    assert_eq!(deps, vec!["price", "tax_rate"]);
    let doc = Value::from(serde_json::json!({"price": 100.0, "tax_rate": 0.08}));
    let result = expr.eval(&doc, &crs()).unwrap();
    assert_eq!(result.as_f64(), Some(108.0));
}

#[test]
fn round_function() {
    let (expr, deps) = parse_ok("ROUND(price * (1 + tax_rate), 2)");
    assert_eq!(deps, vec!["price", "tax_rate"]);
    let doc = Value::from(serde_json::json!({"price": 99.99, "tax_rate": 0.08}));
    let result = expr.eval(&doc, &crs()).unwrap();
    assert_eq!(result, Value::Float(107.99));
}

#[test]
fn concat_function() {
    let (expr, deps) = parse_ok("CONCAT(name, ' ', brand)");
    assert_eq!(deps, vec!["brand", "name"]);
    let doc = Value::from(serde_json::json!({"name": "Shoe", "brand": "Nike"}));
    assert_eq!(
        expr.eval(&doc, &crs()).unwrap(),
        Value::String("Shoe Nike".into())
    );
}

#[test]
fn coalesce() {
    let (expr, _) = parse_ok("COALESCE(description, '')");
    let doc = Value::from(serde_json::json!({"description": null}));
    assert_eq!(expr.eval(&doc, &crs()).unwrap(), Value::String("".into()));
}

#[test]
fn case_when() {
    let (expr, deps) =
        parse_ok("CASE WHEN discount > 0 THEN price * (1 - discount) ELSE price END");
    assert!(deps.contains(&"discount".to_string()));
    assert!(deps.contains(&"price".to_string()));

    let doc = Value::from(serde_json::json!({"price": 100.0, "discount": 0.2}));
    assert_eq!(expr.eval(&doc, &crs()).unwrap().as_f64(), Some(80.0));

    let doc2 = Value::from(serde_json::json!({"price": 100.0, "discount": 0}));
    assert_eq!(expr.eval(&doc2, &crs()).unwrap().as_f64(), Some(100.0));
}

#[test]
fn rejects_now() {
    assert!(parse_generated_expr("NOW()").is_err());
}

#[test]
fn rejects_random() {
    assert!(parse_generated_expr("RANDOM()").is_err());
}

#[test]
fn rejects_uuid() {
    assert!(parse_generated_expr("UUID()").is_err());
}

#[test]
fn string_literal() {
    let (expr, _) = parse_ok("CONCAT(name, ' - ', 'default')");
    let doc = Value::from(serde_json::json!({"name": "Product"}));
    assert_eq!(
        expr.eval(&doc, &crs()).unwrap(),
        Value::String("Product - default".into())
    );
}

#[test]
fn null_literal() {
    let (expr, _) = parse_ok("COALESCE(x, NULL, 0)");
    let doc = Value::from(serde_json::json!({"x": null}));
    assert_eq!(expr.eval(&doc, &crs()).unwrap(), Value::Integer(0));
}

#[test]
fn nested_functions() {
    let (expr, _) = parse_ok("ROUND(price * (1 - COALESCE(discount, 0)), 2)");
    let doc = Value::from(serde_json::json!({"price": 49.99}));
    assert_eq!(expr.eval(&doc, &crs()).unwrap(), Value::Float(49.99));
}

#[test]
fn deeply_nested_parentheses_return_error_not_stack_overflow() {
    let depth = 10_000;
    let input = format!("{}x{}", "(".repeat(depth), ")".repeat(depth));
    let result = parse_generated_expr(&input);
    assert!(
        result.is_err(),
        "parse_generated_expr must return Err for {depth}-deep nesting"
    );
}

#[test]
fn deeply_nested_not_returns_depth_limit_error() {
    let at_limit = format!("{}x", "NOT ".repeat(MAX_EXPR_DEPTH));
    assert!(parse_generated_expr(&at_limit).is_ok());

    let over_limit = format!("{}x", "NOT ".repeat(MAX_EXPR_DEPTH + 1));
    assert!(matches!(
        parse_generated_expr(&over_limit),
        Err(ExprParseError::DepthLimitExceeded {
            max: MAX_EXPR_DEPTH
        })
    ));
}

#[test]
fn deeply_nested_case_returns_depth_limit_error() {
    let depth = MAX_EXPR_DEPTH + 50;
    let mut cond_nested = "x".to_string();
    let mut then_nested = "x".to_string();
    let mut else_nested = "x".to_string();
    for _ in 0..depth {
        cond_nested = format!("CASE WHEN {cond_nested} THEN 1 ELSE 0 END");
        then_nested = format!("CASE WHEN x = 1 THEN {then_nested} ELSE 0 END");
        else_nested = format!("CASE WHEN x = 1 THEN 1 ELSE {else_nested} END");
    }
    for input in [cond_nested, then_nested, else_nested] {
        assert!(matches!(
            parse_generated_expr(&input),
            Err(ExprParseError::DepthLimitExceeded {
                max: MAX_EXPR_DEPTH
            })
        ));
    }
}

#[test]
fn deeply_nested_arg_lists_return_depth_limit_error() {
    let depth = MAX_EXPR_DEPTH + 50;
    let nested_fn = format!("{}x{}", "f(".repeat(depth), ")".repeat(depth));
    assert!(matches!(
        parse_generated_expr(&nested_fn),
        Err(ExprParseError::DepthLimitExceeded {
            max: MAX_EXPR_DEPTH
        })
    ));

    let nested_coalesce = format!("{}x{}", "COALESCE(".repeat(depth), ")".repeat(depth));
    assert!(matches!(
        parse_generated_expr(&nested_coalesce),
        Err(ExprParseError::DepthLimitExceeded {
            max: MAX_EXPR_DEPTH
        })
    ));
}

#[test]
fn cjk_string_in_concat() {
    let (expr, _) = parse_ok("CONCAT('你好', name)");
    let doc = Value::from(serde_json::json!({"name": "world"}));
    assert_eq!(
        expr.eval(&doc, &crs()).unwrap(),
        Value::String("你好world".into())
    );
}

#[test]
fn comparison_with_utf8_literal() {
    let (expr, deps) = parse_ok("name != '禁止'");
    assert_eq!(deps, vec!["name"]);
    let doc = Value::from(serde_json::json!({"name": "allowed"}));
    assert_eq!(expr.eval(&doc, &crs()).unwrap(), Value::Bool(true));
}

#[test]
fn decimal_literal_preserves_exact_precision_in_generated_and_transition_exprs() {
    let (expr, deps) = parse_ok("amount + 0.05");
    assert_eq!(deps, vec!["amount"]);
    let doc = Value::Object(HashMap::from([(
        "amount".to_string(),
        Value::Decimal(Decimal::from_str_exact("123456789012345678.90").unwrap()),
    )]));
    assert_eq!(
        expr.eval(&doc, &crs()).unwrap(),
        Value::Decimal(Decimal::from_str_exact("123456789012345678.95").unwrap())
    );

    let (leading_dot, _) = parse_ok("amount + .05");
    assert_eq!(
        leading_dot.eval(&doc, &crs()).unwrap(),
        Value::Decimal(Decimal::from_str_exact("123456789012345678.95").unwrap())
    );

    let transition = parse_transition_expr("NEW.amount = OLD.amount + 0.05").unwrap();
    let new_doc = Value::Object(HashMap::from([(
        "amount".to_string(),
        Value::Decimal(Decimal::from_str_exact("123456789012345678.95").unwrap()),
    )]));
    assert_eq!(
        transition.eval_with_old(&new_doc, &doc, &crs()).unwrap(),
        Value::Bool(true)
    );
}

#[test]
fn exponent_literals_stay_float_and_wide_integers_stay_decimal() {
    let (sci, _) = parse_ok("1.5e2");
    assert_eq!(sci.eval(&Value::Null, &crs()).unwrap(), Value::Float(150.0));

    let (float_mul, _) = parse_ok("price * 1.08");
    let doc = Value::from(serde_json::json!({"price": 100.0}));
    assert_eq!(float_mul.eval(&doc, &crs()).unwrap(), Value::Float(108.0));

    let (u64_max, _) = parse_ok("18446744073709551615");
    assert_eq!(
        u64_max.eval(&Value::Null, &crs()).unwrap(),
        Value::Decimal(Decimal::from(u64::MAX))
    );

    assert!(matches!(
        parse_generated_expr("99999999999999999999999999999999999"),
        Err(ExprParseError::InvalidLiteral { .. })
    ));
}
