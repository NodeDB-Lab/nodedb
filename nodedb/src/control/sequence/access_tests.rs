use super::*;
use crate::control::security::catalog::sequence_types::StoredSequence;

const DB: DatabaseId = DatabaseId::DEFAULT;
const TENANT: TenantId = TenantId::new(7);

fn registry_with(name: &str) -> SequenceRegistry {
    let registry = SequenceRegistry::new();
    registry
        .create(StoredSequence::new(
            DB.as_u64(),
            TENANT.as_u64(),
            name.to_string(),
            "alice".to_string(),
        ))
        .expect("create sequence");
    registry
}

#[test]
fn nextval_records_currval_for_the_session() {
    let registry = registry_with("s");
    let session = Arc::new(SessionSequenceValues::new());
    let access = SessionSequenceAccess::new(&registry, Some(Arc::clone(&session)), DB, TENANT);
    let first = access.nextval("s").expect("nextval");
    assert_eq!(access.currval("s").expect("currval"), first);
    let second = access.nextval("s").expect("nextval");
    assert!(second > first);
    assert_eq!(access.currval("s").expect("currval"), second);
}

#[test]
fn currval_before_nextval_is_prerequisite_state() {
    let registry = registry_with("s");
    let access = SessionSequenceAccess::new(
        &registry,
        Some(Arc::new(SessionSequenceValues::new())),
        DB,
        TENANT,
    );
    assert!(matches!(
        access.currval("s"),
        Err(crate::Error::ObjectNotInPrerequisiteState { .. })
    ));
}

#[test]
fn unknown_sequence_is_undefined_object() {
    let registry = registry_with("s");
    let access = SessionSequenceAccess::new(&registry, None, DB, TENANT);
    assert!(matches!(
        access.nextval("missing"),
        Err(crate::Error::UndefinedObject {
            kind: "sequence",
            ..
        })
    ));
    assert!(matches!(
        access.currval("missing"),
        Err(crate::Error::UndefinedObject {
            kind: "sequence",
            ..
        })
    ));
    assert!(matches!(
        access.setval("missing", 5),
        Err(crate::Error::UndefinedObject {
            kind: "sequence",
            ..
        })
    ));
}

#[test]
fn setval_positions_the_next_value() {
    let registry = registry_with("s");
    let access = SessionSequenceAccess::new(&registry, None, DB, TENANT);
    access.setval("s", 41).expect("setval");
    assert_eq!(access.nextval("s").expect("nextval"), 42);
}

/// A two-argument `setval` marks the value called, so it becomes this
/// session's `currval`, as in PostgreSQL. Another session keeps its own.
#[test]
fn setval_sets_the_session_currval() {
    let registry = registry_with("s");
    let session = Arc::new(SessionSequenceValues::new());
    let access = SessionSequenceAccess::new(&registry, Some(Arc::clone(&session)), DB, TENANT);
    access.setval("s", 41).expect("setval");
    assert_eq!(access.currval("s").expect("currval"), 41);
    let other = SessionSequenceAccess::new(
        &registry,
        Some(Arc::new(SessionSequenceValues::new())),
        DB,
        TENANT,
    );
    assert!(matches!(
        other.currval("s"),
        Err(crate::Error::ObjectNotInPrerequisiteState { .. })
    ));
}
