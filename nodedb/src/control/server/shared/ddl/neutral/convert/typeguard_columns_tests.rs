use nodedb_types::columnar::ColumnType;

use super::*;

fn guard(field: &str, type_expr: &str) -> TypeGuardFieldDef {
    TypeGuardFieldDef {
        field: field.to_string(),
        type_expr: type_expr.to_string(),
        required: false,
        check_expr: None,
        default_expr: None,
        value_expr: None,
    }
}

/// An unresolvable guard type stops CONVERT instead of storing a column
/// type the guard never declared.
#[test]
fn typeguards_to_column_defs_refuses_an_unresolvable_guard_type() {
    let guards = vec![guard("gadget", "WIDGET")];
    let error =
        typeguards_to_column_defs(&guards).expect_err("an unresolvable guard type must refuse");
    assert_eq!(error.sqlstate, "42601");
    assert!(
        error.message.contains("gadget"),
        "the error must name the field: {}",
        error.message
    );
}

/// A guard DEFAULT the column path can evaluate reaches the column.
#[test]
fn typeguards_to_column_defs_carry_a_literal_default() {
    let mut status = guard("status", "STRING");
    status.default_expr = Some("'draft'".to_string());
    let guards = [status];
    let mut columns = typeguards_to_column_defs(&guards).expect("the guard converts");
    carry_guard_clauses(&mut columns, &guards, true).expect("a literal DEFAULT carries");
    assert_eq!(columns[0].name, "status");
    assert_eq!(columns[0].default.as_deref(), Some("'draft'"));
}

/// A guard VALUE becomes a generated column, so it keeps overwriting on
/// every write instead of filling only an omitted field.
#[test]
fn typeguards_to_column_defs_carry_a_value_expression() {
    let mut computed = guard("computed", "STRING");
    computed.value_expr = Some("'server'".to_string());
    let guards = [computed];
    let mut columns = typeguards_to_column_defs(&guards).expect("the guard converts");
    let generated = carry_guard_clauses(&mut columns, &guards, true).expect("a VALUE carries");
    assert!(columns[0].generated_expr.is_some());
    assert!(columns[0].default.is_none());
    assert_eq!(
        generated,
        [("computed".to_string(), "'server'".to_string())]
    );
}

/// A carried-over expression naming an unregistered function stops CONVERT
/// with the SQLSTATE every other DEFAULT source raises for it.
#[test]
fn typeguards_to_column_defs_refuse_an_unevaluable_default() {
    let mut status = guard("status", "STRING");
    status.default_expr = Some("no_such_function()".to_string());
    let guards = [status];
    let mut columns = typeguards_to_column_defs(&guards).expect("the guard converts");
    let error = carry_guard_clauses(&mut columns, &guards, true)
        .expect_err("an unevaluable carried-over DEFAULT must refuse");
    assert_eq!(error.sqlstate, "42883");
}

/// A guard DEFAULT that reads another field has no column-DEFAULT
/// equivalent, so CONVERT refuses it, naming field and clause.
#[test]
fn a_cross_field_guard_default_is_refused() {
    let mut lowered = guard("lowered", "STRING");
    lowered.default_expr = Some("LOWER(status)".to_string());
    let guards = [guard("status", "STRING"), lowered];
    let mut columns = typeguards_to_column_defs(&guards).expect("the guards convert");
    let error = carry_guard_clauses(&mut columns, &guards, true)
        .expect_err("a cross-field DEFAULT must refuse");
    assert_eq!(error.sqlstate, "0A000");
    assert!(error.message.contains("lowered"), "{}", error.message);
    assert!(
        error.message.contains("typeguard DEFAULT"),
        "{}",
        error.message
    );
    assert!(error.message.contains("status"), "{}", error.message);
}

/// A guard VALUE that reads a field the converted schema lacks would read
/// NULL on every write, so CONVERT refuses it.
#[test]
fn a_guard_value_reading_a_missing_column_is_refused() {
    let mut lowered = guard("lowered", "STRING");
    lowered.value_expr = Some("LOWER(status)".to_string());
    let guards = [lowered];
    let mut columns = typeguards_to_column_defs(&guards).expect("the guard converts");
    let error = carry_guard_clauses(&mut columns, &guards, true)
        .expect_err("a missing dependency must refuse");
    assert_eq!(error.sqlstate, "42703");
}

/// A KV write path computes no generated column, so a guard VALUE has no
/// equivalent there.
#[test]
fn a_kv_target_refuses_a_guard_value() {
    let mut computed = guard("computed", "STRING");
    computed.value_expr = Some("'server'".to_string());
    let guards = [computed];
    let mut columns = typeguards_to_column_defs(&guards).expect("the guard converts");
    let error = carry_guard_clauses(&mut columns, &guards, false)
        .expect_err("a kv target must refuse VALUE");
    assert_eq!(error.sqlstate, "0A000");
}

/// A DEFAULT the column list declares wins over the guard's.
#[test]
fn a_listed_default_wins_over_a_guard_default() {
    let mut status = guard("status", "STRING");
    status.default_expr = Some("'draft'".to_string());
    let mut columns = vec![ColumnDef::nullable("status", ColumnType::String).with_default("'x'")];
    carry_guard_clauses(&mut columns, &[status], true).expect("the list wins");
    assert_eq!(columns[0].default.as_deref(), Some("'x'"));
}
