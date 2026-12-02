// SPDX-License-Identifier: BUSL-1.1

//! Unit tests for [`PartSpillStore`], [`PartReader`], and [`validate_and_scope_parts`].

use std::collections::BTreeMap;
use std::sync::Arc;

use nodedb_cluster::calvin::types::{
    MultiPartPlans, PartStreamId, PartTasksBuilder, SequencedTxn, TaskChunk, VShardParts,
};
use nodedb_physical::physical_plan::wire as plan_wire;
use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
use nodedb_types::QualifiedCollection;

use super::parts_assemble::validate_and_scope_parts;
use super::parts_error::PartsError;
use super::parts_spill::{PartEntry, PartReader, PartSpillStore, ReceivedPart, StoredPart};
use super::test_support::{make_local_write_txn, test_coll_vshard};
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
use crate::data::executor::handlers::spill::SpillQuotaTracker;
use crate::types::{DatabaseId, TenantId};

fn truncate_of(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::Truncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        restart_identity: false,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
    })
}

fn home(coll: &str) -> u32 {
    nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, coll)
        .vshard()
        .as_u32()
}

fn encoded(plan: &PhysicalPlan) -> Vec<u8> {
    plan_wire::encode(plan).expect("encode one task")
}

fn part_tasks(tasks: &[(Vec<u8>, u32)]) -> Vec<u8> {
    let mut b = PartTasksBuilder::new();
    for (bytes, home_id) in tasks {
        b.push(bytes, &[*home_id]).expect("push task");
    }
    b.take().expect("encode part")
}

fn part_bytes(plans: &[PhysicalPlan], home_id: u32) -> Arc<Vec<u8>> {
    let mut b = PartTasksBuilder::new();
    for p in plans {
        b.push(&encoded(p), &[home_id]).unwrap();
    }
    Arc::new(b.take().unwrap())
}

fn one_part(plans: Vec<u8>) -> BTreeMap<u32, ReceivedPart> {
    BTreeMap::from([(
        0,
        ReceivedPart {
            first_task: 0,
            stored: StoredPart::InMemory(Arc::new(plans)),
            chunk: None,
        },
    )])
}

fn header(epoch: u64, position: u32, parts: u32, tasks: u32) -> SequencedTxn {
    let mut txn = make_local_write_txn(epoch, position);
    txn.epoch_vshard_txn_count = 2;
    let class = Arc::make_mut(&mut txn.tx_class);
    class.plans = Vec::new();
    class.multi_part = Some(MultiPartPlans {
        stream: PartStreamId { node: 1, seq: 1 },
        part_count: parts,
        total_tasks: tasks,
        user_write: true,
        client_write: true,
        edge_write: false,
        per_vshard: vec![VShardParts {
            vshard: test_coll_vshard(),
            parts,
        }],
    });
    txn
}

fn three_homes() -> [(String, u32); 3] {
    let mut found: Vec<(String, u32)> = Vec::new();
    for i in 0u32..1024 {
        let name = format!("c_{i}");
        let h = home(&name);
        if found.iter().all(|(_, seen)| *seen != h) {
            found.push((name, h));
        }
        if found.len() == 3 {
            break;
        }
    }
    found
        .try_into()
        .expect("three collections over distinct vShards")
}

#[test]
fn threshold_zero_spills_immediately_and_cleans_on_remove_and_drop() {
    let dir = tempfile::tempdir().unwrap();
    let vshard = home("orders");
    let txn = TxnId::new(10, 2);
    let mut store = PartSpillStore::new(Some(dir.path()), vshard, 0);
    let mut received = BTreeMap::new();
    let mut bytes = 0;

    let p0 = truncate_of("orders");
    let tid = TenantId::new(1);
    store
        .store_part(
            txn,
            tid,
            &mut bytes,
            &mut received,
            PartEntry {
                index: 0,
                first_task: 0,
                plans: part_bytes(std::slice::from_ref(&p0), vshard),
                chunk: None,
            },
        )
        .unwrap();
    assert!(matches!(received[&0].stored, StoredPart::OnDisk { .. }));
    let spill_file = store.spill_path(txn).expect("spill path").to_path_buf();
    assert!(spill_file.exists());

    let mut reader = PartReader::new(
        &received,
        store.spill_path(txn),
        DatabaseId::DEFAULT,
        vshard,
        None,
    );
    let batch = reader.next_batch().unwrap().unwrap();
    assert_eq!(batch.tasks, vec![(0, p0)]);
    assert!(reader.next_batch().unwrap().is_none());

    store.remove(txn);
    assert!(!spill_file.exists());

    let txn2 = TxnId::new(11, 0);
    let mut received2 = BTreeMap::new();
    let mut bytes2 = 0;
    store
        .store_part(
            txn2,
            tid,
            &mut bytes2,
            &mut received2,
            PartEntry {
                index: 0,
                first_task: 0,
                plans: part_bytes(&[truncate_of("orders")], vshard),
                chunk: None,
            },
        )
        .unwrap();
    let spill2 = store.spill_path(txn2).unwrap().to_path_buf();
    assert!(spill2.exists());
    drop(store);
    assert!(!spill2.exists(), "Drop must delete spill files");
}

#[test]
fn crossing_threshold_flushes_prior_in_memory_parts_and_reads_three_part_chunk() {
    let dir = tempfile::tempdir().unwrap();
    let vshard = home("orders");
    let txn = TxnId::new(12, 1);
    let p0 = truncate_of("orders");
    let p1 = truncate_of("orders");
    let raw_p0 = part_bytes(std::slice::from_ref(&p0), vshard);
    let threshold = raw_p0.len() + 1;
    let mut store = PartSpillStore::new(Some(dir.path()), vshard, threshold);
    let mut received = BTreeMap::new();
    let mut bytes = 0;

    let tid = TenantId::new(1);
    store
        .store_part(
            txn,
            tid,
            &mut bytes,
            &mut received,
            PartEntry {
                index: 0,
                first_task: 0,
                plans: raw_p0,
                chunk: None,
            },
        )
        .unwrap();
    assert!(matches!(received[&0].stored, StoredPart::InMemory(_)));

    let chunked_bytes = encoded(&p1);
    let third = chunked_bytes.len() / 3;
    let total = chunked_bytes.len() as u64;
    // Out-of-order insert across 3 chunk parts + crossing threshold.
    for (idx, range, offset) in [
        (2, third..2 * third, third as u64),
        (1, 0..third, 0),
        (3, 2 * third..chunked_bytes.len(), (2 * third) as u64),
    ] {
        store
            .store_part(
                txn,
                tid,
                &mut bytes,
                &mut received,
                PartEntry {
                    index: idx,
                    first_task: 1,
                    plans: Arc::new(chunked_bytes[range].to_vec()),
                    chunk: Some(TaskChunk {
                        offset,
                        total_len: total,
                    }),
                },
            )
            .unwrap();
    }

    assert!(
        received
            .values()
            .all(|r| matches!(r.stored, StoredPart::OnDisk { .. }))
    );

    let mut reader = PartReader::new(
        &received,
        store.spill_path(txn),
        DatabaseId::DEFAULT,
        vshard,
        None,
    );
    let b0 = reader.next_batch().unwrap().unwrap();
    let b1 = reader.next_batch().unwrap().unwrap();
    assert_eq!(b0.tasks, vec![(0, p0)]);
    assert_eq!(b1.tasks, vec![(1, p1)]);
    assert!(reader.next_batch().unwrap().is_none());
}

#[test]
fn startup_constructor_sweeps_stale_files_and_none_uses_temp_dir() {
    let dir = tempfile::tempdir().unwrap();
    let vshard_dir = dir.path().join("calvin-parts").join("vshard-5");
    std::fs::create_dir_all(&vshard_dir).unwrap();
    let stale = vshard_dir.join("txn-99-0.parts");
    std::fs::write(&stale, b"stale").unwrap();
    assert!(stale.exists());

    let _store = PartSpillStore::new(Some(dir.path()), 5, 256);
    assert!(!stale.exists(), "startup must sweep stale files");

    let fallback = PartSpillStore::new(None, u32::MAX - 42, 0);
    assert!(fallback.spill_dir().starts_with(std::env::temp_dir()));
}

#[test]
fn validate_and_scope_parts_leaves_the_class_shared() {
    let mut txn = header(10, 0, 1, 2);
    Arc::make_mut(&mut txn.tx_class).set_body_plans(vec![1]);
    let copy = txn.clone();
    let plans = part_tasks(&[
        (encoded(&truncate_of("test_coll")), test_coll_vshard()),
        (encoded(&truncate_of("test_coll")), test_coll_vshard()),
    ]);
    let received = one_part(plans);
    let meta = validate_and_scope_parts(
        &copy,
        &received,
        None,
        None,
        DatabaseId::DEFAULT,
        test_coll_vshard(),
    )
    .expect("validates");

    assert!(Arc::ptr_eq(&copy.tx_class, &txn.tx_class));
    assert!(copy.local_plans.is_none());
    assert_eq!(meta.local_task_count, 2);
    assert!(!meta.scope.body_only);
    assert!(meta.scope.resolve_at_turn);
}

#[test]
fn each_target_decodes_only_its_own_tasks() {
    let homes = three_homes();
    let plans: Vec<PhysicalPlan> = homes.iter().map(|(name, _)| truncate_of(name)).collect();
    let bytes = part_tasks(&[
        (encoded(&plans[0]), homes[0].1),
        (encoded(&plans[1]), homes[1].1),
        (encoded(&plans[2]), homes[2].1),
    ]);
    let received = one_part(bytes);
    for (at, (_, h)) in homes.iter().enumerate() {
        let mut reader = PartReader::new(&received, None, DatabaseId::DEFAULT, *h, None);
        let batch = reader.next_batch().expect("decodes").expect("batch");
        let task = u32::try_from(at).expect("small index");
        assert_eq!(batch.tasks, vec![(task, plans[at].clone())], "home {h}");
    }

    let broken = part_tasks(&[
        (encoded(&plans[0]), homes[0].1),
        (vec![0xc1], homes[1].1),
        (encoded(&plans[2]), homes[2].1),
    ]);
    let broken_received = one_part(broken);
    for (at, (_, h)) in homes.iter().enumerate() {
        let mut reader = PartReader::new(&broken_received, None, DatabaseId::DEFAULT, *h, None);
        let res = reader.next_batch();
        match at {
            1 => assert!(
                matches!(res, Err(PartsError::TaskUndecodable { task: 1, .. })),
                "the undecodable task fails its home"
            ),
            _ => assert!(res.is_ok(), "home {h} never decodes task 1"),
        }
    }
}

#[test]
fn a_task_routed_off_its_named_homes_fails() {
    let homes = three_homes();
    let bytes = part_tasks(&[(encoded(&truncate_of(&homes[0].0)), homes[1].1)]);
    let received = one_part(bytes);
    let txn = header(13, 0, 1, 1);
    let res =
        validate_and_scope_parts(&txn, &received, None, None, DatabaseId::DEFAULT, homes[1].1);
    assert!(matches!(
        res,
        Err(PartsError::HomesMismatch { part: 0, task: 0 })
    ));
}

#[test]
fn part_spill_enforces_tenant_quota_and_releases_on_remove_and_drop() {
    let dir = tempfile::tempdir().unwrap();
    let vshard = home("orders");
    let tid = TenantId::new(8);
    let payload = part_bytes(&[truncate_of("orders")], vshard);
    let limit = payload.len() as u64;
    let quota = Arc::new(SpillQuotaTracker::new(0, None));
    quota.set_tenant_limit(tid, limit);

    let mut store =
        PartSpillStore::new(Some(dir.path()), vshard, 0).with_spill_quota(quota.clone());
    let txn1 = TxnId::new(20, 0);
    let mut received1 = BTreeMap::new();
    let mut bytes1 = 0;

    store
        .store_part(
            txn1,
            tid,
            &mut bytes1,
            &mut received1,
            PartEntry {
                index: 0,
                first_task: 0,
                plans: Arc::clone(&payload),
                chunk: None,
            },
        )
        .unwrap();
    assert_eq!(quota.active_bytes(tid), limit);

    let err = store
        .store_part(
            txn1,
            tid,
            &mut bytes1,
            &mut received1,
            PartEntry {
                index: 1,
                first_task: 1,
                plans: Arc::clone(&payload),
                chunk: None,
            },
        )
        .unwrap_err();
    assert!(matches!(err, PartsError::SpillQuotaExceeded { .. }));
    assert_eq!(quota.active_bytes(tid), limit);

    store.remove(txn1);
    assert_eq!(quota.active_bytes(tid), 0);

    let txn2 = TxnId::new(21, 0);
    let mut received2 = BTreeMap::new();
    let mut bytes2 = 0;
    store
        .store_part(
            txn2,
            tid,
            &mut bytes2,
            &mut received2,
            PartEntry {
                index: 0,
                first_task: 0,
                plans: payload,
                chunk: None,
            },
        )
        .unwrap();
    assert_eq!(quota.active_bytes(tid), limit);

    drop(store);
    assert_eq!(quota.active_bytes(tid), 0);
}
