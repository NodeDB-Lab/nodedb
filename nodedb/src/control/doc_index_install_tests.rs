use super::*;
use crate::control::security::catalog::StoredIndex;

/// A strict collection declaring `a` and `b`.
fn docs() -> StoredCollection {
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

    let mut coll = StoredCollection::new(1, "docs", "owner");
    coll.collection_type = nodedb_types::CollectionType::strict(
        StrictSchema::new(vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
            ColumnDef::nullable("a", ColumnType::String),
            ColumnDef::nullable("b", ColumnType::String),
        ])
        .expect("schema"),
    );
    coll.fields = vec![("a".into(), "any".into()), ("b".into(), "any".into())];
    coll
}

/// A schemaless collection declaring `a` and `b`.
fn schemaless() -> StoredCollection {
    let mut coll = StoredCollection::new(1, "docs", "owner");
    coll.fields = vec![("a".into(), "any".into()), ("b".into(), "any".into())];
    coll
}

#[test]
fn a_new_schemaless_collection_builds_one_top_level_step() {
    match steps_for(None, &schemaless()).as_slice() {
        [DocIndexStep::Build { path, owner, .. }] => {
            assert_eq!(path, TOP_LEVEL_BUILD_PATH);
            assert_eq!(owner, &DocIndexOwner::DeclaredTopLevel);
        }
        other => panic!("expected one top-level build, got {other:?}"),
    }
}

#[test]
fn a_schemaless_field_change_proposes_nothing() {
    let prior = shape_of(&schemaless());
    let mut after = schemaless();
    after.fields = vec![("c".into(), "any".into())];
    assert!(steps_for(Some(&prior), &after).is_empty());
}

#[test]
fn a_conversion_moves_between_top_level_and_declared_paths() {
    let to_strict = steps_for(Some(&shape_of(&schemaless())), &docs());
    assert_eq!(
        paths(&to_strict),
        vec![
            (TOP_LEVEL_BUILD_PATH.to_string(), false),
            ("$.a".to_string(), true),
            ("$.b".to_string(), true),
        ]
    );
    let to_schemaless = steps_for(Some(&shape_of(&docs())), &schemaless());
    assert_eq!(
        paths(&to_schemaless),
        vec![
            (TOP_LEVEL_BUILD_PATH.to_string(), true),
            ("$.a".to_string(), false),
            ("$.b".to_string(), false),
        ]
    );
}

fn paths(steps: &[DocIndexStep]) -> Vec<(String, bool)> {
    steps
        .iter()
        .map(|step| match step {
            DocIndexStep::Build { path, .. } => (path.clone(), true),
            DocIndexStep::Retire { path, .. } => (path.clone(), false),
        })
        .collect()
}

#[test]
fn a_new_collection_builds_every_declared_field() {
    let steps = steps_for(None, &docs());
    assert_eq!(
        paths(&steps),
        vec![("$.a".to_string(), true), ("$.b".to_string(), true)]
    );
}

#[test]
fn a_field_change_builds_the_added_and_retires_the_removed() {
    let prior = shape_of(&docs());
    let mut after = docs();
    after.fields = vec![("b".into(), "any".into()), ("c".into(), "any".into())];
    assert_eq!(
        paths(&steps_for(Some(&prior), &after)),
        vec![("$.c".to_string(), true), ("$.a".to_string(), false)]
    );
    assert!(steps_for(Some(&prior), &docs()).is_empty());
}

#[test]
fn a_new_incarnation_builds_from_no_path() {
    let prior = shape_of(&docs());
    let mut recreated = docs();
    recreated.incarnation = Hlc::new(prior.incarnation.wall_ns + 1, 0);
    assert_eq!(steps_for(Some(&prior), &recreated).len(), 2);
}

#[test]
fn only_a_ready_index_under_a_new_name_builds() {
    let mut building = docs();
    building.fields.clear();
    building.indexes.push(StoredIndex {
        name: "by_tags".into(),
        field: "$.tags[]".into(),
        unique: false,
        case_insensitive: true,
        predicate: None,
        state: IndexBuildState::Building,
        owner: "owner".into(),
    });
    assert!(steps_for(None, &building).is_empty());

    let prior = shape_of(&building);
    let mut ready = building.clone();
    ready.indexes[0].state = IndexBuildState::Ready;
    assert!(steps_for(Some(&prior), &ready).is_empty());

    match steps_for(None, &ready).as_slice() {
        [
            DocIndexStep::Build {
                path,
                is_array,
                case_insensitive,
                owner,
                ..
            },
        ] => {
            assert_eq!(path, "$.tags");
            assert!(*is_array && *case_insensitive);
            assert_eq!(owner, &DocIndexOwner::Named("by_tags".into()));
        }
        other => panic!("expected one named build, got {other:?}"),
    }
}

#[test]
fn a_collection_outside_the_document_engine_owes_nothing() {
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

    let mut kv = docs();
    kv.collection_type = nodedb_types::CollectionType::kv(
        StrictSchema::new(vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
            ColumnDef::nullable("a", ColumnType::String),
        ])
        .expect("schema"),
    );
    assert!(steps_for(None, &kv).is_empty());
}
