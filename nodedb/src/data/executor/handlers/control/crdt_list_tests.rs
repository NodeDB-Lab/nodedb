use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::types::{DatabaseId, TenantId};

const COLL: &str = "pages";
const DOC: &str = "p1";

/// Seed `pages`/`p1` with a block list whose one block holds a nested
/// list container, and a row field that is a binary no reader decodes,
/// so every projection of the row fails.
fn seed(core: &mut CoreLoop) {
    let doc = loro::LoroDoc::new();
    let row = doc
        .get_map(COLL)
        .insert_container(DOC, loro::LoroMap::new())
        .expect("row");
    row.insert("raw", loro::LoroValue::Binary(vec![0xc1].into()))
        .expect("raw field");
    let blocks = row
        .insert_container("blocks", loro::LoroMovableList::new())
        .expect("blocks");
    let block = blocks
        .insert_container(0, loro::LoroMap::new())
        .expect("block");
    block.insert("id", "b1").expect("block id");
    let children = block
        .insert_container("children", loro::LoroList::new())
        .expect("nested container");
    children.insert(0, "child").expect("child");
    doc.commit();
    let snapshot = doc.export(loro::ExportMode::Snapshot).expect("snapshot");
    core.get_crdt_engine(DatabaseId::DEFAULT, TenantId::new(1))
        .expect("engine")
        .apply_committed_delta(COLL, &snapshot)
        .expect("seed");
}

/// A move onto its own index answers Ok on an existing row and changes
/// nothing: no projection, no new version, no change event. On an absent
/// row it is refused like any list write.
#[test]
fn a_move_onto_its_own_index_changes_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    seed(&mut core);
    let engine = core
        .get_crdt_engine(DatabaseId::DEFAULT, TenantId::new(1))
        .expect("engine");
    let version_before = engine.version_vector_json(COLL).expect("version");
    let snapshot_before = engine.read_snapshot(COLL, DOC).expect("snapshot");
    let target = |document_id: &'static str| CrdtListTarget {
        collection: COLL,
        document_id,
        list_path: "blocks",
        surrogate: Surrogate::new(9),
    };

    // The seeded row holds a field no projection decodes, so a projected
    // write fails. A same-index move projects nothing and succeeds.
    let response = core.execute_crdt_list_move(&task, target(DOC), 0, 0);
    assert_eq!(response.status, Status::Ok, "{response:?}");
    let engine = core
        .get_crdt_engine(DatabaseId::DEFAULT, TenantId::new(1))
        .expect("engine");
    assert_eq!(
        engine.version_vector_json(COLL).expect("version"),
        version_before,
        "no operation reached the document"
    );
    assert_eq!(
        engine.read_snapshot(COLL, DOC).expect("snapshot"),
        snapshot_before
    );
    let key = crate::engine::document::store::StorageKey::for_surrogate(Surrogate::new(9));
    assert!(
        core.sparse
            .get(DatabaseId::DEFAULT.as_u64(), 1, COLL, &key)
            .expect("read sparse")
            .is_none(),
        "nothing projected, so no change event either"
    );

    let response = core.execute_crdt_list_move(&task, target("absent"), 0, 0);
    assert_eq!(response.status, Status::Error, "an absent row is refused");
}

/// A delete whose projection fails leaves the row, its nested
/// container included, and the document's history exactly as they were.
#[test]
fn a_failed_projection_leaves_the_row_unchanged() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    seed(&mut core);
    let engine = core
        .get_crdt_engine(DatabaseId::DEFAULT, TenantId::new(1))
        .expect("engine");
    let row_before = engine.read_row_deep(COLL, DOC);
    let version_before = engine.version_vector_json(COLL).expect("version");
    let snapshot_before = engine.read_snapshot(COLL, DOC).expect("snapshot");

    let response = core.execute_crdt_list_delete(
        &task,
        CrdtListTarget {
            collection: COLL,
            document_id: DOC,
            list_path: "blocks",
            surrogate: Surrogate::new(9),
        },
        0,
    );
    assert_eq!(response.status, Status::Error, "the projection fails");

    let engine = core
        .get_crdt_engine(DatabaseId::DEFAULT, TenantId::new(1))
        .expect("engine");
    assert_eq!(engine.read_row_deep(COLL, DOC), row_before, "row unchanged");
    assert_eq!(
        engine.version_vector_json(COLL).expect("version"),
        version_before,
        "no operation reached the document"
    );
    assert_eq!(
        engine.read_snapshot(COLL, DOC).expect("snapshot"),
        snapshot_before,
        "the document is byte-identical"
    );
}
