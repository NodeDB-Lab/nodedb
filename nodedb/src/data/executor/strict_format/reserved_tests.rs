use super::*;
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

fn strict() -> StorageMode {
    StorageMode::Strict {
        schema: StrictSchema::new(vec![ColumnDef::required("id", ColumnType::String)])
            .expect("schema"),
    }
}

fn names(list: &[&str]) -> Vec<String> {
    list.iter().map(|name| name.to_string()).collect()
}

#[test]
fn a_document_body_naming_a_reserved_slot_is_refused() {
    for column in ["__valid_from_ms", "__valid_until_ms", "__system_from_ms"] {
        let fields = names(&["id", column]);
        let err = refuse_reserved_strict_field(&strict(), "t", GuardScope::Document, &fields)
            .expect_err("refused");
        assert!(
            matches!(err, crate::Error::ReservedStrictField { column: ref c, .. } if c == column),
            "{err:?}"
        );
    }
}

#[test]
fn an_update_refuses_only_an_assigned_reserved_slot() {
    let fields = names(&["id", "__valid_from_ms"]);
    let kept = names(&["id"]);
    assert!(
        refuse_reserved_strict_field(&strict(), "t", GuardScope::Assigned(&kept), &fields).is_ok()
    );
    let assigned = names(&["__valid_until_ms"]);
    assert!(
        refuse_reserved_strict_field(&strict(), "t", GuardScope::Assigned(&assigned), &fields)
            .is_err()
    );
}

#[test]
fn a_schemaless_body_and_a_redo_are_not_judged() {
    let fields = names(&["__valid_from_ms"]);
    assert!(
        refuse_reserved_strict_field(&StorageMode::Schemaless, "t", GuardScope::Document, &fields)
            .is_ok()
    );
    assert!(refuse_reserved_strict_field(&strict(), "t", GuardScope::InjectOnly, &fields).is_ok());
}
