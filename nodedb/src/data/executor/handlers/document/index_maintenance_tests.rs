use nodedb_physical::physical_plan::{DocIndexFence, DocIndexOwner, DocumentOp, PhysicalPlan};
use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate, TenantId};

use super::BackfillIndexParams;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_request};
use crate::data::executor::task::ExecutionTask;
use crate::engine::document::store::CollectionConfig;

const COLLECTION: &str = "unique_repeat";

fn put(core: &mut CoreLoop, id: &str, surrogate: u32, email: &str) {
    let response = core.execute(&ExecutionTask::new(make_request(PhysicalPlan::Document(
        DocumentOp::PointPut {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            document_id: id.into(),
            value: nodedb_types::json_to_msgpack(&serde_json::json!({ "email": email }))
                .expect("encode"),
            surrogate: Surrogate::new(surrogate),
            pk_bytes: id.as_bytes().to_vec(),
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
            expected_version: None,
        },
    ))));

    assert_eq!(response.status, Status::Ok, "{response:?}");
}

fn build_unique(core: &mut CoreLoop, owner: &DocIndexOwner) -> crate::Result<()> {
    core.backfill_document_index(
        DatabaseId::DEFAULT,
        BackfillIndexParams {
            tid: 1,
            collection: COLLECTION,
            path: "$.email",
            is_array: false,
            unique: true,
            judge_unique: true,
            case_insensitive: false,
            predicate: None,
            owner,
            fence: DocIndexFence::default(),
        },
    )
}

#[test]
fn a_repeated_unique_build_with_an_identical_owner_never_walks_the_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _requests, _responses) = make_core_with_dir(dir.path());
    core.seed_doc_configs(&[(
        (DatabaseId::DEFAULT, TenantId::new(1), COLLECTION.into()),
        CollectionConfig::new(COLLECTION),
    )]);
    let owner = DocIndexOwner::Named("by_email".into());
    put(&mut core, "r1", 1, "a@x.test");
    build_unique(&mut core, &owner).expect("first build");

    // The registered config enforces no UNIQUE, so the rows hold a
    // duplicate that any walk of them refuses.
    put(&mut core, "r2", 2, "a@x.test");
    assert!(matches!(
        build_unique(&mut core, &DocIndexOwner::Named("other".into())),
        Err(crate::Error::RejectedConstraint { .. })
    ));

    build_unique(&mut core, &owner).expect("the repeated build reads no row");
}

fn at(version: u64) -> DocIndexFence {
    DocIndexFence {
        incarnation: nodedb_types::Hlc::new(1, 0),
        descriptor_version: version,
    }
}

fn build_at(core: &mut CoreLoop, owner: &DocIndexOwner, fence: DocIndexFence) {
    core.backfill_document_index(
        DatabaseId::DEFAULT,
        BackfillIndexParams {
            tid: 1,
            collection: COLLECTION,
            path: "$.email",
            is_array: false,
            unique: false,
            judge_unique: true,
            case_insensitive: false,
            predicate: None,
            owner,
            fence,
        },
    )
    .expect("a build answers Ok");
}

#[test]
fn a_build_below_an_applied_retire_leaves_the_set_without_the_owner() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _requests, _responses) = make_core_with_dir(dir.path());
    core.seed_doc_configs(&[(
        (DatabaseId::DEFAULT, TenantId::new(1), COLLECTION.into()),
        CollectionConfig::new(COLLECTION),
    )]);
    let owner = DocIndexOwner::Named("by_email".into());
    put(&mut core, "r1", 1, "a@x.test");
    build_at(&mut core, &owner, at(1));
    core.purge_document_index_field(0, 1, COLLECTION, "$.email", &owner, at(3))
        .expect("retire");

    build_at(&mut core, &owner, at(2));
    let set = core
        .sparse
        .maintained_indexes(0, 1, COLLECTION)
        .expect("set");
    assert!(
        set.paths.is_empty(),
        "the stale build added no owner: {set:?}"
    );
    assert_eq!(set.fence_of("$.email", &owner), Some(at(3)));
    assert!(!core.maintained_indexes.maintains_any(0, 1, COLLECTION));
    assert!(
        core.sparse
            .versioned_index_lookup_as_of(0, 1, COLLECTION, "$.email", "s:a@x.test\x01", None)
            .expect("lookup")
            .is_empty()
    );

    // A build from the retire's descriptor or a newer one applies.
    build_at(&mut core, &owner, at(4));
    assert!(core.maintained_indexes.maintains_any(0, 1, COLLECTION));
}
