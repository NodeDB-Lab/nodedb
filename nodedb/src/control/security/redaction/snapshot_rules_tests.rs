use super::super::{RedactionMode, RedactionPolicy};
use super::*;

fn policy(role: &str, modes: Vec<RedactionMode>) -> RedactionPolicy {
    RedactionPolicy {
        name: role.into(),
        tenant_id: 7,
        collection: "users".into(),
        display_collection: "users".into(),
        for_role: role.into(),
        rules: modes
            .into_iter()
            .map(|mode| RedactionRule {
                field: "secret".into(),
                mode,
            })
            .collect(),
    }
}

#[test]
fn snapshot_preserves_repeated_roles_rule_order_and_policy_version() {
    let store = RedactionStore::new();
    store.create_policy(policy(
        "a",
        vec![RedactionMode::Mask("masked".into()), RedactionMode::Hash],
    ));
    store.create_policy(policy("b", vec![RedactionMode::Null]));
    let roles = vec!["a".into(), "b".into(), "a".into()];
    let snapshot = store.snapshot_rules(TenantId::new(7), "users", &roles);
    let mut json = serde_json::json!({"secret": "raw"});
    store.apply(7, "users", &roles, &mut json);
    store.drop_policy(7, "users", "a");
    let mut row = BTreeMap::from([("secret".into(), Value::String("raw".into()))]);
    snapshot.apply(&mut row);
    assert_eq!(row["secret"], Value::from(json["secret"].clone()));
    assert_eq!(snapshot.version(), 2);
    assert_eq!(snapshot.roles(), roles);
    assert_eq!(snapshot.tenant_id(), TenantId::new(7));
    assert_eq!(snapshot.collection(), "users");
}

#[test]
fn snapshot_is_tenant_scoped_and_does_not_create_absent_fields() {
    let store = RedactionStore::new();
    store.create_policy(policy("a", vec![RedactionMode::Null]));
    let snapshot = store.snapshot_rules(TenantId::new(8), "users", &["a".into()]);
    let mut row = BTreeMap::from([("secret".into(), Value::Integer(9))]);
    snapshot.apply(&mut row);
    assert_eq!(row["secret"], Value::Integer(9));
    row.clear();
    store
        .snapshot_rules(TenantId::new(7), "users", &["a".into()])
        .apply(&mut row);
    assert!(row.is_empty());
}
