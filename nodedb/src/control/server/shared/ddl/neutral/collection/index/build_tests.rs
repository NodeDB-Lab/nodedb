// SPDX-License-Identifier: BUSL-1.1

use super::*;
use crate::control::security::catalog::StoredIndex;
use crate::types::{DatabaseId, TenantId};

fn build_of(extraction_path: &str, is_array: bool) -> SecondaryIndexBuild {
    SecondaryIndexBuild {
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        collection: "users".into(),
        index_name: "by_email".into(),
        extraction_path: extraction_path.into(),
        is_array,
        unique: true,
        case_insensitive: false,
        predicate: None,
    }
}

fn declaring(field: &str) -> StoredCollection {
    let mut coll = StoredCollection::new(1, "users", "owner");
    coll.indexes.push(StoredIndex {
        name: "by_email".into(),
        field: field.into(),
        unique: true,
        case_insensitive: false,
        predicate: None,
        state: IndexBuildState::Building,
        owner: "owner".into(),
    });
    coll
}

#[test]
fn a_build_declares_the_index_of_its_name_and_spec() {
    assert!(declares(&declaring("$.email"), &build_of("$.email", false)));
    assert!(declares(&declaring("$.tags[]"), &build_of("$.tags", true)));
}

#[test]
fn an_index_of_the_same_name_with_another_spec_is_not_the_builds() {
    let build = build_of("$.email", false);
    assert!(!declares(&declaring("$.phone"), &build));
    let mut other = declaring("$.email");
    other.indexes[0].unique = false;
    assert!(!declares(&other, &build));
    let mut other = declaring("$.email");
    other.indexes[0].predicate = Some("active = true".into());
    assert!(!declares(&other, &build));
    let mut other = declaring("$.email");
    other.indexes[0].name = "by_mail".into();
    assert!(!declares(&other, &build));
}

#[test]
fn a_failed_removal_keeps_the_build_class_and_names_both_faults() {
    let failure = DdlError::new("23505", "duplicate value 'a'");
    let removal = DdlError::internal("no leader");
    let error = removal_failed(&build_of("$.email", false), failure, &removal);
    assert_eq!(error.sqlstate, "23505");
    for part in [
        "duplicate value 'a'",
        "no leader",
        "run DROP INDEX by_email",
    ] {
        assert!(error.message.contains(part), "{}", error.message);
    }
}
