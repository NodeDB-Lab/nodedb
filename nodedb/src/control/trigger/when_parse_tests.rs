use super::*;

fn parse(s: &str) -> Option<(WhenTarget, ScanFilter)> {
    try_parse_when_to_filter(s)
}

// ── NEW.field = 'value' ─────────────────────────────────────────────

#[test]
fn eq_string_single_quote() {
    let (target, f) = parse("NEW.status = 'active'").unwrap();
    assert_eq!(target, WhenTarget::New);
    assert_eq!(f.field, "status");
    assert_eq!(f.op, FilterOp::Eq);
    assert_eq!(f.value, Value::String("active".into()));
}

#[test]
fn eq_integer() {
    let (target, f) = parse("NEW.count = 42").unwrap();
    assert_eq!(target, WhenTarget::New);
    assert_eq!(f.field, "count");
    assert_eq!(f.op, FilterOp::Eq);
    assert_eq!(f.value, Value::Integer(42));
}

#[test]
fn eq_float() {
    let (_, f) = parse("NEW.score = 9.81").unwrap();
    assert_eq!(f.op, FilterOp::Eq);
    assert_eq!(f.value, Value::Float(9.81));
}

#[test]
fn ne_double_excl() {
    let (_, f) = parse("NEW.status != 'deleted'").unwrap();
    assert_eq!(f.op, FilterOp::Ne);
    assert_eq!(f.value, Value::String("deleted".into()));
}

#[test]
fn ne_angle() {
    let (_, f) = parse("NEW.status <> 'draft'").unwrap();
    assert_eq!(f.op, FilterOp::Ne);
}

#[test]
fn gt() {
    let (_, f) = parse("NEW.age > 18").unwrap();
    assert_eq!(f.op, FilterOp::Gt);
    assert_eq!(f.value, Value::Integer(18));
}

#[test]
fn gte() {
    let (_, f) = parse("NEW.age >= 18").unwrap();
    assert_eq!(f.op, FilterOp::Gte);
}

#[test]
fn lt() {
    let (_, f) = parse("NEW.price < 100").unwrap();
    assert_eq!(f.op, FilterOp::Lt);
}

#[test]
fn lte() {
    let (_, f) = parse("NEW.price <= 99").unwrap();
    assert_eq!(f.op, FilterOp::Lte);
}

#[test]
fn is_null() {
    let (target, f) = parse("NEW.deleted_at IS NULL").unwrap();
    assert_eq!(target, WhenTarget::New);
    assert_eq!(f.field, "deleted_at");
    assert_eq!(f.op, FilterOp::IsNull);
}

#[test]
fn is_not_null() {
    let (_, f) = parse("NEW.email IS NOT NULL").unwrap();
    assert_eq!(f.op, FilterOp::IsNotNull);
    assert_eq!(f.field, "email");
}

// ── OLD.field ──────────────────────────────────────────────────────

#[test]
fn old_target() {
    let (target, f) = parse("OLD.status = 'pending'").unwrap();
    assert_eq!(target, WhenTarget::Old);
    assert_eq!(f.field, "status");
}

// ── Case-insensitive prefix ─────────────────────────────────────────

#[test]
fn prefix_case_insensitive() {
    let (target, _) = parse("new.status = 'x'").unwrap();
    assert_eq!(target, WhenTarget::New);
    let (target2, _) = parse("OLD.status = 'x'").unwrap();
    assert_eq!(target2, WhenTarget::Old);
}

// ── IS NULL/NOT NULL case-insensitive ───────────────────────────────

#[test]
fn is_null_lowercase() {
    let (_, f) = parse("NEW.x is null").unwrap();
    assert_eq!(f.op, FilterOp::IsNull);
}

#[test]
fn unicode_literal_does_not_affect_ascii_keyword_parsing() {
    let (_, f) = parse("NEW.name = 'ß'").unwrap();
    assert_eq!(f.field, "name");
    assert_eq!(f.value, Value::String("ß".into()));
}

#[test]
fn is_not_null_lowercase() {
    let (_, f) = parse("NEW.x is not null").unwrap();
    assert_eq!(f.op, FilterOp::IsNotNull);
}

// ── Boolean literals ────────────────────────────────────────────────

#[test]
fn bool_true() {
    let (_, f) = parse("NEW.active = TRUE").unwrap();
    assert_eq!(f.value, Value::Bool(true));
}

#[test]
fn bool_false() {
    let (_, f) = parse("NEW.active = FALSE").unwrap();
    assert_eq!(f.value, Value::Bool(false));
}

// ── Null literal ────────────────────────────────────────────────────

#[test]
fn null_literal_eq() {
    let (_, f) = parse("NEW.x = NULL").unwrap();
    assert_eq!(f.value, Value::Null);
    assert_eq!(f.op, FilterOp::Eq);
}

// ── Whitespace tolerance ────────────────────────────────────────────

#[test]
fn whitespace_trimmed() {
    let (_, f) = parse("  NEW.status  =  'active'  ").unwrap();
    assert_eq!(f.field, "status");
    assert_eq!(f.value, Value::String("active".into()));
}

// ── Negative numbers ───────────────────────────────────────────────

#[test]
fn negative_integer() {
    let (_, f) = parse("NEW.delta = -5").unwrap();
    assert_eq!(f.value, Value::Integer(-5));
}

// ── Unsupported / complex conditions return None ────────────────────

#[test]
fn complex_condition_returns_none() {
    assert!(parse("NEW.a = 1 AND NEW.b = 2").is_none());
    assert!(parse("1 = 1").is_none());
    assert!(parse("NEW.func(x) = 1").is_none());
}

#[test]
fn bare_true_false_returns_none() {
    // These are handled by try_eval_simple_condition, not this parser.
    assert!(parse("TRUE").is_none());
    assert!(parse("FALSE").is_none());
}

#[test]
fn missing_value_returns_none() {
    // No RHS at all
    assert!(parse("NEW.x = ").is_none());
}

// ── AND-joined conditions ─────────────────────────────────────────

fn parse_multi(s: &str) -> Option<(WhenTarget, Vec<ScanFilter>)> {
    try_parse_when_to_filters(s)
}

#[test]
fn and_two_conditions() {
    let (target, filters) = parse_multi("NEW.status = 'active' AND NEW.type = 'order'").unwrap();
    assert_eq!(target, WhenTarget::New);
    assert_eq!(filters.len(), 2);
    assert_eq!(filters[0].field, "status");
    assert_eq!(filters[0].value, Value::String("active".into()));
    assert_eq!(filters[1].field, "type");
    assert_eq!(filters[1].value, Value::String("order".into()));
}

#[test]
fn and_after_unicode_literal_preserves_original_offsets() {
    let (target, filters) = parse_multi("NEW.status = 'ﬀﬀ' AND NEW.type = 'order'").unwrap();
    assert_eq!(target, WhenTarget::New);
    assert_eq!(filters.len(), 2);
    assert_eq!(filters[0].value, Value::String("ﬀﬀ".into()));
    assert_eq!(filters[1].field, "type");
}

#[test]
fn and_three_conditions() {
    let (_, filters) = parse_multi("NEW.a > 1 AND NEW.b < 10 AND NEW.c = 'x'").unwrap();
    assert_eq!(filters.len(), 3);
    assert_eq!(filters[0].op, FilterOp::Gt);
    assert_eq!(filters[1].op, FilterOp::Lt);
    assert_eq!(filters[2].op, FilterOp::Eq);
}

#[test]
fn and_mixed_targets_returns_none() {
    assert!(parse_multi("NEW.a = 1 AND OLD.b = 2").is_none());
}

#[test]
fn and_with_complex_part_returns_none() {
    assert!(parse_multi("NEW.a = 1 AND 1 = 1").is_none());
}

#[test]
fn single_condition_through_multi_parser() {
    let (target, filters) = parse_multi("NEW.x = 42").unwrap();
    assert_eq!(target, WhenTarget::New);
    assert_eq!(filters.len(), 1);
}

#[test]
fn unterminated_or_single_quote_returns_none_without_panic() {
    assert!(parse("NEW.x = '").is_none());
    assert!(parse("NEW.x = \"").is_none());
    assert!(parse("NEW.x = 'unclosed").is_none());
    assert!(parse("NEW.x = '\"").is_none());
}

#[test]
fn empty_quoted_string_parses_as_empty_string() {
    let (_, f1) = parse("NEW.x = ''").unwrap();
    assert_eq!(f1.value, Value::String(String::new()));
    let (_, f2) = parse("NEW.x = \"\"").unwrap();
    assert_eq!(f2.value, Value::String(String::new()));
}

#[test]
fn unescapes_doubled_single_quotes_and_rejects_trailing_tokens() {
    let (_, f) = parse("NEW.note = 'it''s ok'").unwrap();
    assert_eq!(f.value, Value::String("it's ok".into()));
    let (_, f2) = parse("NEW.q = ''''").unwrap();
    assert_eq!(f2.value, Value::String("'".into()));
    assert!(parse("NEW.note = 'a' OR 'b'").is_none());
    assert!(parse("NEW.note = 'a'junk").is_none());
}
