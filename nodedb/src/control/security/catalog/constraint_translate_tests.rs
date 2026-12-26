use super::*;
use nodedb_types::TypeGuardFieldDef;
use nodedb_types::columnar::{ColumnType, StrictSchema};

use crate::control::security::catalog::collection::StoredIndex;

fn base(name: &str) -> StoredCollection {
    StoredCollection::new(1, name, "owner")
}

fn idx(name: &str, field: &str, unique: bool) -> StoredIndex {
    StoredIndex {
        name: name.to_string(),
        field: field.to_string(),
        unique,
        case_insensitive: false,
        predicate: None,
        state: Default::default(),
        owner: "owner".to_string(),
    }
}

fn guard(field: &str, required: bool) -> TypeGuardFieldDef {
    TypeGuardFieldDef {
        field: field.to_string(),
        type_expr: "STRING".to_string(),
        required,
        check_expr: None,
        default_expr: None,
        value_expr: None,
    }
}

#[test]
fn empty_catalog_yields_no_constraints() {
    let c = base("empty");
    assert_eq!(collection_constraints(&c), Vec::<Constraint>::new());
}

#[test]
fn unique_index_yields_one_unique() {
    let mut c = base("users");
    // Indexes store the field as an extraction path; the translator must
    // normalize `$.email` to the bare column name `email` so it matches the
    // row's field keys and the column-derived NOT NULL constraints.
    c.indexes.push(idx("users_email_unique", "$.email", true));
    c.indexes.push(idx("users_age_idx", "$.age", false)); // non-unique ignored
    let got = collection_constraints(&c);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].name, "users_email_unique");
    assert_eq!(got[0].field, "email");
    assert_eq!(got[0].kind, ConstraintKind::Unique);
}

#[test]
fn strict_not_null_column_yields_notnull() {
    let schema = StrictSchema {
        columns: vec![
            ColumnDef::required("name", ColumnType::String),
            ColumnDef::nullable("bio", ColumnType::String),
        ],
        version: 1,
        dropped_columns: Vec::new(),
        bitemporal: false,
    };
    let mut c = base("people");
    c.collection_type = CollectionType::strict(schema);
    let got = collection_constraints(&c);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].name, "people_name_notnull");
    assert_eq!(got[0].kind, ConstraintKind::NotNull);
}

#[test]
fn strict_primary_key_column_keeps_notnull() {
    let schema = StrictSchema {
        columns: vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::required("title", ColumnType::String),
            ColumnDef::nullable("note", ColumnType::String),
        ],
        version: 1,
        dropped_columns: Vec::new(),
        bitemporal: false,
    };
    let mut c = base("rows");
    c.collection_type = CollectionType::strict(schema);
    let got = collection_constraints(&c);
    assert_eq!(got.len(), 2);
    assert_eq!(got[0].name, "rows_id_notnull");
    assert_eq!(got[0].kind, ConstraintKind::NotNull);
    assert_eq!(got[1].name, "rows_title_notnull");
    assert_eq!(got[1].kind, ConstraintKind::NotNull);
}

#[test]
fn schemaless_declared_primary_key_uses_notnull_if_present_while_columnar_and_guards_keep_notnull()
{
    let mut sl_fields = base("notes");
    sl_fields.collection_type = CollectionType::document();
    sl_fields
        .fields
        .push(("id".into(), "TEXT PRIMARY KEY".into()));
    sl_fields
        .fields
        .push(("title".into(), "TEXT NOT NULL".into()));
    sl_fields.declared_primary_key = vec!["id".into()];
    let got_sl_fields = collection_constraints(&sl_fields);
    assert_eq!(got_sl_fields.len(), 2);
    assert_eq!(got_sl_fields[0].name, "notes_id_notnull");
    assert_eq!(got_sl_fields[0].kind, ConstraintKind::NotNullIfPresent);
    assert_eq!(got_sl_fields[1].name, "notes_title_notnull");
    assert_eq!(got_sl_fields[1].kind, ConstraintKind::NotNull);

    let mut col = base("metrics");
    col.collection_type = CollectionType::columnar();
    col.fields
        .push(("id".into(), "INT PRIMARY KEY NOT NULL".into()));
    col.fields.push(("label".into(), "TEXT NOT NULL".into()));
    let got = collection_constraints(&col);
    assert_eq!(got.len(), 2);
    assert_eq!(got[0].name, "metrics_id_notnull");
    assert_eq!(got[0].kind, ConstraintKind::NotNull);
    assert_eq!(got[1].name, "metrics_label_notnull");
    assert_eq!(got[1].kind, ConstraintKind::NotNull);

    let mut sl = base("docs");
    sl.declared_primary_key = vec!["id".into()];
    sl.type_guards.push(guard("id", true));
    sl.type_guards.push(guard("title", true));
    let got_sl = collection_constraints(&sl);
    assert_eq!(got_sl.len(), 2);
    assert_eq!(got_sl[0].name, "docs_id_notnull");
    assert_eq!(got_sl[0].kind, ConstraintKind::NotNull);
    assert_eq!(got_sl[1].name, "docs_title_notnull");
    assert_eq!(got_sl[1].kind, ConstraintKind::NotNull);
}

#[test]
fn schemaless_required_type_guard_yields_notnull() {
    let mut c = base("docs");
    c.type_guards.push(guard("title", true));
    c.type_guards.push(guard("subtitle", false)); // not required → ignored
    let got = collection_constraints(&c);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].name, "docs_title_notnull");
    assert_eq!(got[0].kind, ConstraintKind::NotNull);
}

#[test]
fn schemaless_check_expr_yields_check() {
    let mut c = base("people");
    c.type_guards.push(TypeGuardFieldDef {
        field: "age".to_string(),
        type_expr: "INT".to_string(),
        required: false,
        check_expr: Some("age > 0".to_string()),
        default_expr: None,
        value_expr: None,
    });
    let got = collection_constraints(&c);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].name, "people_age_check");
    assert_eq!(got[0].field, "age");
    match &got[0].kind {
        ConstraintKind::Check { expr, .. } => assert_eq!(expr, "age > 0"),
        other => panic!("expected Check, got {other:?}"),
    }
}

#[test]
fn schemaless_required_and_check_yields_two_constraints() {
    let mut c = base("people");
    c.type_guards.push(TypeGuardFieldDef {
        field: "age".to_string(),
        type_expr: "INT".to_string(),
        required: true,
        check_expr: Some("age > 0".to_string()),
        default_expr: None,
        value_expr: None,
    });
    let got = collection_constraints(&c);
    assert_eq!(got.len(), 2);
    let names: Vec<&str> = got.iter().map(|c| c.name.as_str()).collect();
    assert!(names.contains(&"people_age_notnull"));
    assert!(names.contains(&"people_age_check"));
}

#[test]
fn field_can_yield_both_unique_and_notnull() {
    // email NOT NULL UNIQUE — strict NOT NULL column + unique index.
    let schema = StrictSchema {
        columns: vec![ColumnDef::required("email", ColumnType::String)],
        version: 1,
        dropped_columns: Vec::new(),
        bitemporal: false,
    };
    let mut c = base("accounts");
    c.collection_type = CollectionType::strict(schema);
    c.indexes.push(idx("accounts_email_unique", "email", true));
    let got = collection_constraints(&c);
    assert_eq!(got.len(), 2);
    // Sorted by name: "accounts_email_notnull" < "accounts_email_unique".
    assert_eq!(got[0].name, "accounts_email_notnull");
    assert_eq!(got[0].kind, ConstraintKind::NotNull);
    assert_eq!(got[1].name, "accounts_email_unique");
    assert_eq!(got[1].kind, ConstraintKind::Unique);
}

#[test]
fn a_named_database_scopes_each_constraint_to_the_stored_name() {
    let mut c = base("people");
    c.database_id = nodedb_types::DatabaseId::new(7);
    c.indexes.push(idx("people_email_unique", "$.email", true));
    c.type_guards.push(TypeGuardFieldDef {
        field: "age".to_string(),
        type_expr: "INT".to_string(),
        required: true,
        check_expr: Some("age > 0".to_string()),
        default_expr: None,
        value_expr: None,
    });
    let got = collection_constraints(&c);
    let names: Vec<&str> = got.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        names,
        vec![
            "people_age_check",
            "people_age_notnull",
            "people_email_unique"
        ]
    );
    for constraint in &got {
        assert_eq!(constraint.collection, "7/people", "{}", constraint.name);
    }
}

#[test]
fn the_default_database_scopes_each_constraint_to_the_bare_name() {
    let mut c = base("people");
    c.indexes.push(idx("people_email_unique", "$.email", true));
    c.type_guards.push(guard("title", true));
    for constraint in collection_constraints(&c) {
        assert_eq!(constraint.collection, "people", "{}", constraint.name);
    }
}

#[test]
fn output_is_deterministically_sorted_across_calls() {
    let mut c = base("t");
    c.indexes.push(idx("zeta_unique", "z", true));
    c.indexes.push(idx("alpha_unique", "a", true));
    c.type_guards.push(guard("m", true));
    let first = collection_constraints(&c);
    let second = collection_constraints(&c);
    assert_eq!(first, second);
    let names: Vec<&str> = first.iter().map(|c| c.name.as_str()).collect();
    let mut sorted = names.clone();
    sorted.sort();
    assert_eq!(names, sorted);
}

#[test]
fn each_constraint_roundtrips_zerompk() {
    let schema = StrictSchema {
        columns: vec![ColumnDef::required("email", ColumnType::String)],
        version: 1,
        dropped_columns: Vec::new(),
        bitemporal: false,
    };
    let mut c = base("accounts");
    c.collection_type = CollectionType::strict(schema);
    c.indexes.push(idx("accounts_email_unique", "email", true));
    for constraint in collection_constraints(&c) {
        let bytes = zerompk::to_msgpack_vec(&constraint).expect("constraint encodes to msgpack");
        let decoded: Constraint =
            zerompk::from_msgpack(&bytes).expect("constraint decodes from msgpack");
        assert_eq!(decoded, constraint);
    }
}
