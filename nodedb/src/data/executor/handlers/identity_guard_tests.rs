use super::*;
use nodedb_types::columnar::{ColumnDef, ColumnType};
use serde_json::json;

fn literal(value: &nodedb_types::Value) -> UpdateValue {
    UpdateValue::Literal(nodedb_types::value_to_msgpack(value).expect("encode"))
}

fn set(field: &str) -> Vec<(String, UpdateValue)> {
    vec![(
        field.to_string(),
        literal(&nodedb_types::Value::String("x".into())),
    )]
}

fn strict() -> StrictSchema {
    StrictSchema::new(vec![
        ColumnDef::required("k", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("v", ColumnType::String),
    ])
    .expect("schema")
}

#[test]
fn schemaless_identity_is_id_unless_a_key_is_declared() {
    assert!(is_identity_column(None, None, "id"));
    assert!(!is_identity_column(None, None, "v"));
    assert!(is_identity_column(None, Some("sku"), "sku"));
    assert!(!is_identity_column(None, Some("sku"), "id"));
}

#[test]
fn strict_identity_is_the_schema_primary_key() {
    let schema = strict();
    assert!(is_identity_column(Some(&schema), None, "k"));
    assert!(!is_identity_column(Some(&schema), None, "v"));
}

#[test]
fn a_changed_identity_is_refused() {
    let updates = set("id");
    let snapshot = IdentitySnapshot::capture(None, None, &updates, &json!({"id": "a"}));
    match snapshot.check_unchanged("docs", &json!({"id": "b"})) {
        Err(crate::Error::RejectedConstraint {
            constraint, detail, ..
        }) => {
            assert_eq!(constraint, "primary_key_immutable");
            assert!(detail.contains("'id'"), "names the column: {detail}");
        }
        other => panic!("expected RejectedConstraint, got {other:?}"),
    }
}

#[test]
fn an_identity_newly_written_to_an_id_less_body_is_refused() {
    let updates = set("id");
    let snapshot = IdentitySnapshot::capture(None, None, &updates, &json!({"v": 1}));
    assert!(
        snapshot
            .check_unchanged("docs", &json!({"id": "b", "v": 1}))
            .is_err()
    );
}

#[test]
fn the_same_identity_is_accepted() {
    let updates = set("id");
    let snapshot = IdentitySnapshot::capture(None, None, &updates, &json!({"id": "a"}));
    snapshot
        .check_unchanged("docs", &json!({"id": "a", "v": 2}))
        .expect("assigning the current key keeps the identity");
}

#[test]
fn a_null_declared_key_is_left_to_the_not_null_rule() {
    let schema = strict();
    let updates = set("k");
    let snapshot = IdentitySnapshot::capture(Some(&schema), None, &updates, &json!({"k": "a"}));
    snapshot
        .check_unchanged("docs", &json!({"k": null}))
        .expect("the NOT NULL rule owns a NULL declared key");
    let updates = set("id");
    let snapshot = IdentitySnapshot::capture(None, None, &updates, &json!({"id": "a"}));
    assert!(
        snapshot
            .check_unchanged("docs", &json!({"id": null}))
            .is_err(),
        "an undeclared `id` has no NOT NULL rule, so NULL is a changed identity"
    );
}

#[test]
fn an_update_of_other_columns_is_never_checked() {
    let updates = set("v");
    let snapshot = IdentitySnapshot::capture(None, None, &updates, &json!({"id": "a"}));
    snapshot
        .check_unchanged("docs", &json!({"id": "changed-elsewhere"}))
        .expect("only assigned identity columns are checked");
}
