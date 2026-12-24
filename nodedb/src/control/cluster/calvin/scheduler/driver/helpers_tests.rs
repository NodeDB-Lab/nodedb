use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use nodedb_cluster::calvin::types::{HomedPair, SequencedTxn, TxClass};
use nodedb_physical::physical_plan::{BatchEdge, GraphOp, PhysicalPlan};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
use nodedb_types::{QualifiedCollection, Surrogate};

use super::{LockSite, expand_rw_set, pairs_on};
use crate::control::cluster::calvin::scheduler::lock_manager::{
    AcquireOutcome, LockKey, LockManager, LockMode, TxnId,
};
use crate::control::planner::calvin::tx_class::shared::node_lock_pair;
use crate::control::planner::calvin::tx_class::static_builder::build_single_vshard_tx_class;
use crate::types::{DatabaseId, RecordHomes, TenantId, VShardId};

const ROOT: &str = "root";
const ROOT_SURROGATE: u32 = 1;

fn collection() -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, "g")
}

fn leaf(i: u32) -> String {
    format!("leaf_{i}")
}

fn leaf_surrogate(i: u32) -> u32 {
    i + 2
}

fn task(plan: PhysicalPlan) -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan,
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

fn sequenced(plan: PhysicalPlan) -> SequencedTxn {
    let tx: TxClass = build_single_vshard_tx_class(&[task(plan)], TenantId::new(1), &[])
        .expect("a valid transaction class");
    SequencedTxn {
        epoch: 1,
        position: 0,
        tx_class: Arc::new(tx),
        epoch_system_ms: 1_700_000_000_000,
        epoch_vshard_txn_count: 1,
        lock_owner: None,
        local_plans: None,
    }
}

/// The star `root -> leaf_0 .. leaf_{n-1}` as one batch.
fn star_batch(n: u32) -> PhysicalPlan {
    let edges = (0..n)
        .map(|i| BatchEdge {
            collection: collection(),
            src_id: ROOT.to_owned(),
            label: "L".to_owned(),
            dst_id: leaf(i),
            edge_id: String::new(),
            src_surrogate: Surrogate::new(ROOT_SURROGATE),
            dst_surrogate: Surrogate::new(leaf_surrogate(i)),
            valid_from_ms: None,
            valid_until_ms: None,
            properties: Vec::new(),
            precondition: nodedb_physical::physical_plan::EdgePrecondition::Unconditional,
        })
        .collect();
    PhysicalPlan::Graph(GraphOp::EdgePutBatch { edges })
}

/// The single edge `root -> leaf_i`.
fn star_edge(i: u32) -> PhysicalPlan {
    PhysicalPlan::Graph(GraphOp::EdgePut {
        collection: collection(),
        src_id: ROOT.to_owned(),
        label: "L".to_owned(),
        dst_id: leaf(i),
        edge_id: String::new(),
        properties: Vec::new(),
        src_surrogate: Surrogate::new(ROOT_SURROGATE),
        dst_surrogate: Surrogate::new(leaf_surrogate(i)),
        valid_from_ms: None,
        valid_until_ms: None,
    })
}

fn participants(txn: &SequencedTxn) -> Vec<u32> {
    txn.tx_class
        .participating_vshards()
        .iter()
        .map(|v| v.as_u32())
        .collect()
}

/// A 2000-edge star locks each pair only on its homes. Each vShard
/// locks its own leaves' pairs, the root's node pair and the collection
/// key. The total stays linear in the edge count.
#[test]
fn star_batch_locks_each_pair_on_its_homes_only() {
    const N: u32 = 2000;
    let txn = sequenced(star_batch(N));

    // The distinct pairs each home locks, from the real node lock pairs,
    // so a node-name hash collision cannot skew the count.
    let mut pairs_by_home: BTreeMap<u32, BTreeSet<(u32, u32)>> = BTreeMap::new();
    for i in 0..N {
        let name = leaf(i);
        for home in RecordHomes::edge(ROOT, &name).iter() {
            pairs_by_home.entry(home.as_u32()).or_default().extend([
                (ROOT_SURROGATE, leaf_surrogate(i)),
                node_lock_pair(ROOT),
                node_lock_pair(&name),
            ]);
        }
    }

    let vshards = participants(&txn);
    assert_eq!(
        vshards.iter().copied().collect::<BTreeSet<u32>>(),
        pairs_by_home.keys().copied().collect::<BTreeSet<u32>>(),
        "the participants are exactly the endpoint homes"
    );

    let root_home = VShardId::from_key(ROOT.as_bytes()).as_u32();
    let mut total = 0usize;
    for &v in &vshards {
        let mut table = LockManager::new();
        let keys = expand_rw_set(&txn, LockSite::On(v));
        assert_eq!(
            table.acquire(TxnId::new(1, 0), keys).outcome,
            AcquireOutcome::Ready
        );
        // The pairs homed on `v`, plus the collection's `Intent` key.
        let expected = pairs_by_home.get(&v).map_or(0, BTreeSet::len) + 1;
        assert_eq!(table.lock_count(), expected, "vShard {v}");
        if v == root_home {
            assert_eq!(table.lock_count(), 2 * N as usize + 2);
        }
        total += table.lock_count();
    }
    assert!(
        total <= 4 * N as usize + 2 * vshards.len(),
        "total locks {total} over {} participants",
        vshards.len()
    );
}

/// At each participant, a batch locks exactly the union of what its
/// single-edge writes lock there.
#[test]
fn star_batch_locks_the_union_of_its_single_edges() {
    const N: u32 = 64;
    let batch = sequenced(star_batch(N));
    let singles: Vec<SequencedTxn> = (0..N).map(|i| sequenced(star_edge(i))).collect();

    for v in participants(&batch) {
        let mut union: BTreeMap<LockKey, LockMode> = BTreeMap::new();
        for single in singles.iter().filter(|s| participants(s).contains(&v)) {
            for (key, mode) in expand_rw_set(single, LockSite::On(v)) {
                union
                    .entry(key)
                    .and_modify(|held| *held = held.merge(mode))
                    .or_insert(mode);
            }
        }
        assert_eq!(expand_rw_set(&batch, LockSite::On(v)), union, "vShard {v}");
    }
}

/// A vShard takes the unhomed pairs and its own run. `Everywhere` takes
/// every pair.
#[test]
fn pairs_on_selects_unhomed_pairs_and_the_own_run() {
    let edges = nodedb_cluster::calvin::types::SortedVec::new(vec![
        HomedPair::on(7, (1, 2)),
        HomedPair::everywhere((9, 9)),
        HomedPair::on(3, (4, 5)),
        HomedPair::on(7, (6, 0)),
        HomedPair::on(3, (1, 2)),
    ]);
    let on = |site| pairs_on(edges.as_slice(), site).collect::<Vec<_>>();
    assert_eq!(on(LockSite::On(7)), vec![(9, 9), (1, 2), (6, 0)]);
    assert_eq!(on(LockSite::On(3)), vec![(9, 9), (1, 2), (4, 5)]);
    assert_eq!(on(LockSite::On(5)), vec![(9, 9)]);
    assert_eq!(on(LockSite::Everywhere).len(), 5);
}

#[test]
fn collection_with_explicit_vshards_locks_only_on_named_sites() {
    use nodedb_cluster::calvin::types::{EngineKeySet, ReadWriteSet, SortedVec, VersionedReadSet};

    let tx_class = TxClass::new(
        ReadWriteSet::new(vec![EngineKeySet::Collection {
            collection: "r".to_owned(),
            vshards: SortedVec::new(vec![2]),
        }]),
        ReadWriteSet::new(vec![
            EngineKeySet::Collection {
                collection: "g".to_owned(),
                vshards: SortedVec::new(vec![2, 3]),
            },
            EngineKeySet::Collection {
                collection: "all".to_owned(),
                vshards: SortedVec::new(Vec::new()),
            },
        ]),
        Vec::new(),
        TenantId::new(1),
        None,
        VersionedReadSet::default(),
    )
    .expect("valid TxClass");

    let txn = SequencedTxn {
        epoch: 1,
        position: 0,
        tx_class: Arc::new(tx_class),
        epoch_system_ms: 1_700_000_000_000,
        epoch_vshard_txn_count: 1,
        lock_owner: None,
        local_plans: None,
    };

    let key_g = LockKey::Collection {
        collection: Arc::from("g"),
    };
    let key_r = LockKey::Collection {
        collection: Arc::from("r"),
    };
    let key_all = LockKey::Collection {
        collection: Arc::from("all"),
    };

    let on1 = expand_rw_set(&txn, LockSite::On(1));
    assert!(!on1.contains_key(&key_g));
    assert!(!on1.contains_key(&key_r));
    assert_eq!(on1.get(&key_all), Some(&LockMode::Exclusive));

    let on2 = expand_rw_set(&txn, LockSite::On(2));
    assert_eq!(on2.get(&key_g), Some(&LockMode::Exclusive));
    assert_eq!(on2.get(&key_r), Some(&LockMode::Shared));
    assert_eq!(on2.get(&key_all), Some(&LockMode::Exclusive));

    let on3 = expand_rw_set(&txn, LockSite::On(3));
    assert_eq!(on3.get(&key_g), Some(&LockMode::Exclusive));
    assert!(!on3.contains_key(&key_r));
    assert_eq!(on3.get(&key_all), Some(&LockMode::Exclusive));

    let everywhere = expand_rw_set(&txn, LockSite::Everywhere);
    assert_eq!(everywhere.get(&key_g), Some(&LockMode::Exclusive));
    assert_eq!(everywhere.get(&key_r), Some(&LockMode::Shared));
    assert_eq!(everywhere.get(&key_all), Some(&LockMode::Exclusive));
}
