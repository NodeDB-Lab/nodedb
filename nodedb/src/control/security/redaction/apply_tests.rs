use serde_json::json;

use super::super::types::RedactionPolicy;
use super::*;

fn store_with(collection: &str, role: &str, rules: Vec<RedactionRule>) -> RedactionStore {
    let store = RedactionStore::new();
    store.create_policy(RedactionPolicy {
        name: format!("{collection}_{role}"),
        tenant_id: 1,
        collection: collection.into(),
        display_collection: collection.into(),
        for_role: role.into(),
        rules,
    });
    store
}

fn mask(field: &str, with: &str) -> RedactionRule {
    RedactionRule {
        field: field.into(),
        mode: RedactionMode::Mask(with.into()),
    }
}

fn row(value: serde_json::Value) -> Map<String, JsonValue> {
    match value {
        JsonValue::Object(map) => map,
        other => panic!("test row must be an object, got {other}"),
    }
}

#[test]
fn single_source_matches_bare_keys() {
    let store = store_with("users", "support", vec![mask("email", "***")]);
    let mut r = row(json!({"email": "a@b.c", "name": "Alice"}));
    store.apply_flat_row(
        1,
        &["support".into()],
        &[(String::new(), "users".into())],
        &mut r,
    );
    assert_eq!(r["email"], "***");
    assert_eq!(r["name"], "Alice");
}

/// A self-join, or a gathered join body, names one source while its row
/// keys carry qualifiers. Each qualified copy of the ruled column is
/// masked.
#[test]
fn single_source_matches_qualified_keys_by_column() {
    let store = store_with("users", "support", vec![mask("ssn", "***")]);
    let mut r = row(json!({"a.ssn": "1", "b.ssn": "2", "a.name": "Alice"}));
    store.apply_flat_row(
        1,
        &["support".into()],
        &[(String::new(), "users".into())],
        &mut r,
    );
    assert_eq!(r["a.ssn"], "***");
    assert_eq!(r["b.ssn"], "***");
    assert_eq!(r["a.name"], "Alice");
}

/// A named relation over a self-join keeps two columns of one name under an
/// internal key each. Both copies are masked beside another source, and a
/// column of that source with the same name is not.
#[test]
fn a_shared_name_of_a_named_relation_is_masked_beside_another_source() {
    use nodedb_query::expr::relation_row_key;

    let store = store_with("users", "support", vec![mask("ssn", "***")]);
    let (first, second) = (relation_row_key(0, "ssn"), relation_row_key(1, "ssn"));
    let mut r = Map::new();
    for key in [
        format!("x.{first}"),
        format!("x.{second}"),
        format!("x.{}", relation_row_key(0, "name")),
        format!("c.{first}"),
    ] {
        r.insert(key, json!("clear"));
    }
    store.apply_flat_row(
        1,
        &["support".into()],
        &[("x".into(), "users".into()), ("c".into(), "orders".into())],
        &mut r,
    );
    assert_eq!(r[&format!("x.{first}")], "***");
    assert_eq!(r[&format!("x.{second}")], "***");
    assert_eq!(r[&format!("x.{}", relation_row_key(0, "name"))], "clear");
    assert_eq!(r[&format!("c.{first}")], "clear");
}

#[test]
fn role_without_the_policy_sees_the_clear_value() {
    let store = store_with("users", "support", vec![mask("email", "***")]);
    let mut r = row(json!({"email": "a@b.c"}));
    store.apply_flat_row(
        1,
        &["analyst".into()],
        &[(String::new(), "users".into())],
        &mut r,
    );
    assert_eq!(r["email"], "a@b.c");
}

/// The rule belongs to the left side only; the right side's identically
/// named column must survive in the clear.
#[test]
fn join_matches_only_the_ruled_sides_qualified_key() {
    let store = store_with("workspaces", "support", vec![mask("id", "***")]);
    let mut r = row(json!({"w.id": "w1", "b.id": "b1"}));
    store.apply_flat_row(
        1,
        &["support".into()],
        &[
            ("w".into(), "workspaces".into()),
            ("b".into(), "boards".into()),
        ],
        &mut r,
    );
    assert_eq!(r["w.id"], "***");
    assert_eq!(r["b.id"], "b1");
}

/// A join whose row map carries a bare key cannot say which side it came
/// from, so the rule applies rather than being skipped.
#[test]
fn join_fails_closed_on_unattributable_keys() {
    let store = store_with("workspaces", "support", vec![mask("id", "***")]);
    let mut r = row(json!({"id": "w1", "b.title": "t"}));
    store.apply_flat_row(
        1,
        &["support".into()],
        &[
            ("w".into(), "workspaces".into()),
            ("b".into(), "boards".into()),
        ],
        &mut r,
    );
    assert_eq!(r["id"], "***");
    assert_eq!(r["b.title"], "t");
}

#[test]
fn null_mode_keeps_the_key_present() {
    let store = store_with(
        "users",
        "support",
        vec![RedactionRule {
            field: "email".into(),
            mode: RedactionMode::Null,
        }],
    );
    let mut r = row(json!({"email": "a@b.c"}));
    store.apply_flat_row(
        1,
        &["support".into()],
        &[(String::new(), "users".into())],
        &mut r,
    );
    assert!(r.contains_key("email"), "the column must not disappear");
    assert_eq!(r["email"], JsonValue::Null);
}

fn typed_row(pairs: &[(&str, Value)]) -> BTreeMap<String, Value> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), v.clone()))
        .collect()
}

/// The typed entry point resolves rules exactly as the JSON one: same
/// mask on the ruled side of a join, clear value on the other, and a
/// `Null` mode keeps the key present.
#[test]
fn typed_row_matches_the_json_rules() {
    let store = store_with(
        "workspaces",
        "support",
        vec![
            mask("id", "***"),
            RedactionRule {
                field: "note".into(),
                mode: RedactionMode::Null,
            },
        ],
    );
    let mut r = typed_row(&[
        ("w.id", Value::String("w1".into())),
        ("b.id", Value::String("b1".into())),
        ("w.note", Value::Integer(7)),
    ]);
    store.apply_flat_row_typed(
        1,
        &["support".into()],
        &[
            ("w".into(), "workspaces".into()),
            ("b".into(), "boards".into()),
        ],
        &mut r,
    );
    assert_eq!(r["w.id"], Value::String("***".into()));
    assert_eq!(r["b.id"], Value::String("b1".into()));
    assert_eq!(r["w.note"], Value::Null);
}

/// A hashed typed cell yields the digest the JSON path yields for the
/// same cell: a string hashes its bytes, a number hashes its JSON text,
/// and bytes hash their base64 wire text.
#[test]
fn typed_hash_matches_the_json_hash() {
    let store = store_with(
        "users",
        "support",
        vec![
            RedactionRule {
                field: "email".into(),
                mode: RedactionMode::Hash,
            },
            RedactionRule {
                field: "n".into(),
                mode: RedactionMode::Hash,
            },
            RedactionRule {
                field: "blob".into(),
                mode: RedactionMode::Hash,
            },
        ],
    );
    let roles = ["support".to_string()];
    let sources = [(String::new(), "users".to_string())];

    let mut typed = typed_row(&[
        ("email", Value::String("a@b.c".into())),
        ("n", Value::Integer(42)),
        ("blob", Value::Bytes(vec![0, 255, 7])),
    ]);
    store.apply_flat_row_typed(1, &roles, &sources, &mut typed);

    let mut json = row(json!({"email": "a@b.c", "n": 42, "blob": "AP8H"}));
    store.apply_flat_row(1, &roles, &sources, &mut json);

    for key in ["email", "n", "blob"] {
        assert_eq!(
            typed[key],
            Value::String(json[key].as_str().expect("hashed text").to_string()),
            "{key}"
        );
    }
}

#[test]
fn no_policy_leaves_the_row_untouched() {
    let store = RedactionStore::new();
    let original = row(json!({"email": "a@b.c", "name": "Alice"}));
    let mut r = original.clone();
    store.apply_flat_row(
        1,
        &["support".into()],
        &[(String::new(), "users".into())],
        &mut r,
    );
    assert_eq!(r, original);
}

/// Two collections behind one derived relation share its qualifier. A rule on
/// either masks the column, and a rule on a third collection does not.
#[test]
fn a_shared_qualifier_takes_the_rules_of_its_own_collections() {
    let role = ["support".to_string()];
    let sources = |third: &str| {
        vec![
            ("q".to_string(), "r".to_string()),
            ("q".to_string(), "z".to_string()),
            ("t".to_string(), third.to_string()),
        ]
    };
    let store = store_with("t", "support", vec![mask("ssn", "***")]);
    let mut r = row(json!({"q.ssn": "open", "q.\u{0}1:ssn": "open", "t.ssn": "closed"}));
    store.apply_flat_row(1, &role, &sources("t"), &mut r);
    assert_eq!(r["q.ssn"], "open");
    assert_eq!(r["q.\u{0}1:ssn"], "open");
    assert_eq!(r["t.ssn"], "***");

    let store = store_with("z", "support", vec![mask("ssn", "***")]);
    let mut r = row(json!({"q.ssn": "closed", "q.\u{0}1:ssn": "closed", "t.ssn": "open"}));
    store.apply_flat_row(1, &role, &sources("t"), &mut r);
    assert_eq!(r["q.ssn"], "***");
    assert_eq!(r["q.\u{0}1:ssn"], "***");
    assert_eq!(r["t.ssn"], "open");
}

/// A renamed column is masked under an internal key that shows its name.
#[test]
fn a_rename_reaches_an_internal_key_of_its_name() {
    let store = store_with("t", "support", vec![mask("g", "***")]);
    let renames = [RenamedColumn {
        output: "o.m".into(),
        collection: "t".into(),
        column: "g".into(),
    }];
    let mut r = row(json!({"o.\u{0}0:m": "closed", "o.h": "open"}));
    store.apply_query_row(1, &["support".into()], &[], &renames, &mut r);
    assert_eq!(r["o.\u{0}0:m"], "***");
    assert_eq!(r["o.h"], "open");
}

/// A star over two relations that share a column name keys each by an
/// internal key. Each takes the rules of its own relation.
#[test]
fn an_internal_key_takes_the_rules_of_its_known_source() {
    let role = ["support".to_string()];
    let store = store_with("t", "support", vec![mask("ssn", "***")]);
    let sources = [
        ("t".to_string(), "t".to_string()),
        ("r".to_string(), "r".to_string()),
    ];
    let under = |output: &str, collection: &str| RenamedColumn {
        output: output.into(),
        collection: collection.into(),
        column: "ssn".into(),
    };
    let renames = [under("\u{0}2:ssn", "t"), under("\u{0}5:ssn", "r")];
    let mut r = row(json!({"\u{0}2:ssn": "closed", "\u{0}5:ssn": "open"}));
    store.apply_query_row(1, &role, &sources, &renames, &mut r);
    assert_eq!(r["\u{0}2:ssn"], "***");
    assert_eq!(r["\u{0}5:ssn"], "open");

    // No entry names the key, or it has a qualifier: the rule applies.
    let mut r = row(json!({"\u{0}5:ssn": "closed", "q.\u{0}5:ssn": "closed"}));
    store.apply_query_row(1, &role, &sources, &[under("q.\u{0}5:ssn", "r")], &mut r);
    assert_eq!(r["\u{0}5:ssn"], "***");
    assert_eq!(r["q.\u{0}5:ssn"], "***");
}
