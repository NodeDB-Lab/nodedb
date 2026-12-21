use nodedb_types::{CollectionKey, StorageKey, Surrogate};

use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, task_with_vshard};
use crate::engine::sparse::btree_versioned::VersionedPut;
use crate::types::VShardId;

const TENANT: u64 = 1;
/// A collection with rows and no catalog row.
const ORPHAN: &str = "orphan";

fn put(core: &CoreLoop, tenant: u64, coll: &str) {
    core.sparse
        .versioned_put(VersionedPut {
            database_id: 0,
            tenant,
            coll,
            doc_id: &StorageKey::for_surrogate(Surrogate::new(7)),
            sys_from: 10,
            valid_from_ms: i64::MIN,
            valid_until_ms: i64::MAX,
            body: b"row",
        })
        .expect("put");
}

fn listed(core: &mut CoreLoop, tenant: u64) -> Vec<String> {
    let task = task_with_vshard(VShardId::new(0));
    let response = core.execute_list_tenant_collections(&task, tenant);
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    zerompk::from_msgpack(response.payload.as_ref()).expect("names")
}

/// The listing finds what the catalog no longer names. The purge the
/// listing feeds removes it, and another tenant's row of that name stays.
#[test]
fn a_row_with_no_catalog_row_is_listed_and_purged() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    put(&core, TENANT, ORPHAN);
    put(&core, TENANT + 1, ORPHAN);
    assert_eq!(listed(&mut core, TENANT), vec![ORPHAN.to_string()]);

    let home = CollectionKey::from_bare(DatabaseId::DEFAULT, ORPHAN)
        .vshard()
        .as_u32();
    let task = task_with_vshard(VShardId::new(home));
    let answer = core.execute_purge_tenant(&task, TENANT, &[ORPHAN.to_string()], &[home]);
    assert_eq!(answer.status, Status::Ok, "{:?}", answer.error_code);

    assert!(listed(&mut core, TENANT).is_empty());
    assert_eq!(listed(&mut core, TENANT + 1), vec![ORPHAN.to_string()]);
}

/// A purge of another group's vShards leaves the row for that group's purge.
#[test]
fn a_purge_leaves_a_collection_another_group_homes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    put(&core, TENANT, ORPHAN);
    let home = CollectionKey::from_bare(DatabaseId::DEFAULT, ORPHAN)
        .vshard()
        .as_u32();
    let other = home.wrapping_add(1);
    let task = task_with_vshard(VShardId::new(other));
    let answer = core.execute_purge_tenant(&task, TENANT, &[ORPHAN.to_string()], &[other]);
    assert_eq!(answer.status, Status::Ok, "{:?}", answer.error_code);
    assert_eq!(listed(&mut core, TENANT), vec![ORPHAN.to_string()]);
}

/// A purge of one database keeps CRDT dead-letter entries for the same
/// tenant in another database.
#[test]
fn a_purge_keeps_crdt_dead_letters_in_other_databases() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let entry = |coll: &str, lsn: u64| {
        let mut dlq = nodedb_crdt::DeadLetterQueue::new(4);
        let id = dlq
            .enqueue(nodedb_crdt::EnqueueDeadLetterArgs {
                peer_id: 1,
                user_id: 0,
                tenant_id: TENANT,
                delta: b"delta".to_vec(),
                constraint: &nodedb_crdt::Constraint {
                    name: "u".into(),
                    collection: coll.into(),
                    field: "f".into(),
                    kind: nodedb_crdt::ConstraintKind::Unique,
                },
                reason: "bad delta".into(),
                hint: nodedb_crdt::CompensationHint::ManualIntervention {
                    reason: "bad delta".into(),
                },
            })
            .expect("enqueue");
        dlq.bind_source(id, lsn).cloned().expect("bound")
    };
    core.sparse
        .put_crdt_dead_letter(0, TENANT, 10, &entry("dropped_coll", 10))
        .expect("put db 0");
    core.sparse
        .put_crdt_dead_letter(1, TENANT, 11, &entry("other_coll", 11))
        .expect("put db 1");

    let task = task_with_vshard(VShardId::new(0));
    let answer = core.execute_purge_tenant(&task, TENANT, &[], &[]);
    assert_eq!(answer.status, Status::Ok, "{:?}", answer.error_code);

    assert!(
        core.sparse
            .load_crdt_dead_letters(0, TENANT)
            .expect("load db 0")
            .is_empty()
    );
    assert_eq!(
        core.sparse
            .load_crdt_dead_letters(1, TENANT)
            .expect("load db 1")
            .len(),
        1
    );
}
