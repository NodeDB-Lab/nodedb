use super::*;
use crate::data::executor::core_loop::doc_config_key::DocConfigKey;
use crate::engine::document::predicate::IndexPredicate;
use crate::types::{DatabaseId, TenantId};

const TARGET: UniqueTarget<'static> = UniqueTarget {
    database_id: 0,
    tid: 1,
    collection: "codes",
};

fn key() -> DocConfigKey {
    (DatabaseId::new(0), TenantId::new(1), "codes".to_string())
}

fn unique(state: RegisteredIndexState) -> IndexPath {
    IndexPath {
        unique: true,
        state,
        ..IndexPath::new("code")
    }
}

fn maintaining(paths: Vec<IndexPath>) -> MaintainedIndexes {
    let mut maintained = MaintainedIndexes::default();
    maintained.insert_for_test(key(), paths);
    maintained
}

fn is_stale(verdict: &crate::Result<Vec<&IndexPath>>) -> bool {
    matches!(
        verdict,
        Err(crate::Error::DataPlane(ErrorCode::StalePinnedSchema { detail }))
            if detail.contains("codes") && detail.contains("code")
    )
}

#[test]
fn a_building_path_this_core_does_not_maintain_is_skipped() {
    let pinned = vec![unique(RegisteredIndexState::Building)];
    let judged = judged_unique_paths(&MaintainedIndexes::default(), TARGET, &pinned);
    assert!(judged.expect("no refusal").is_empty());
}

#[test]
fn a_ready_path_this_core_does_not_maintain_is_refused() {
    let pinned = vec![unique(RegisteredIndexState::Ready)];
    let judged = judged_unique_paths(&MaintainedIndexes::default(), TARGET, &pinned);
    assert!(is_stale(&judged), "{judged:?}");
}

#[test]
fn a_ready_path_maintained_as_unique_is_judged() {
    let pinned = vec![IndexPath::new("other"), unique(RegisteredIndexState::Ready)];
    let maintained = maintaining(vec![unique(RegisteredIndexState::Ready)]);
    let judged = judged_unique_paths(&maintained, TARGET, &pinned).expect("judged");
    assert_eq!(judged, vec![&pinned[1]]);
}

#[test]
fn a_building_path_maintained_as_unique_is_judged() {
    let pinned = vec![unique(RegisteredIndexState::Building)];
    let maintained = maintaining(vec![unique(RegisteredIndexState::Ready)]);
    let judged = judged_unique_paths(&maintained, TARGET, &pinned).expect("judged");
    assert_eq!(judged, vec![&pinned[0]]);
}

#[test]
fn a_path_maintained_only_by_a_plain_owner_does_not_count() {
    let maintained = maintaining(vec![IndexPath::new("code")]);
    let ready = vec![unique(RegisteredIndexState::Ready)];
    let judged = judged_unique_paths(&maintained, TARGET, &ready);
    assert!(is_stale(&judged), "{judged:?}");
    let building = vec![unique(RegisteredIndexState::Building)];
    let judged = judged_unique_paths(&maintained, TARGET, &building);
    assert!(judged.expect("no refusal").is_empty());
}

#[test]
fn a_case_folding_mismatch_does_not_count() {
    let maintained = maintaining(vec![IndexPath {
        case_insensitive: true,
        ..unique(RegisteredIndexState::Ready)
    }]);
    let ready = vec![unique(RegisteredIndexState::Ready)];
    let judged = judged_unique_paths(&maintained, TARGET, &ready);
    assert!(is_stale(&judged), "{judged:?}");
    let building = vec![unique(RegisteredIndexState::Building)];
    let judged = judged_unique_paths(&maintained, TARGET, &building);
    assert!(judged.expect("no refusal").is_empty());
}

#[test]
fn a_predicate_or_array_mismatch_does_not_count() {
    let partial = IndexPath {
        predicate: Some(IndexPredicate::parse("active = true").expect("predicate")),
        ..unique(RegisteredIndexState::Ready)
    };
    let array = IndexPath {
        is_array: true,
        ..unique(RegisteredIndexState::Ready)
    };
    let ready = vec![unique(RegisteredIndexState::Ready)];
    for kept in [partial, array] {
        let judged = judged_unique_paths(&maintaining(vec![kept]), TARGET, &ready);
        assert!(is_stale(&judged), "{judged:?}");
    }
}

#[test]
fn another_collection_maintaining_the_path_does_not_count() {
    let maintained = maintaining(vec![unique(RegisteredIndexState::Ready)]);
    let other = UniqueTarget {
        collection: "others",
        ..TARGET
    };
    let pinned = vec![unique(RegisteredIndexState::Ready)];
    let judged = judged_unique_paths(&maintained, other, &pinned);
    assert!(
        matches!(
            &judged,
            Err(crate::Error::DataPlane(ErrorCode::StalePinnedSchema { detail }))
                if detail.contains("others")
        ),
        "{judged:?}"
    );
}
