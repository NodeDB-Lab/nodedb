use nodedb_cluster::calvin::types::SortedVec;
use nodedb_physical::physical_plan::KvOp;
use nodedb_types::{QualifiedCollection, RlsWriteCheck, Surrogate};

use super::*;
use crate::types::VShardId;

/// Two collection names whose default-database vShards differ.
fn two_distinct_collections() -> (String, String) {
    let first = "read_dep_0".to_owned();
    let second = (1u32..4096)
        .map(|i| format!("read_dep_{i}"))
        .find(|name| vshard_of(name) != vshard_of(&first))
        .expect("a collection on another vShard");
    (first, second)
}

fn kv_task(plan: KvOp, collection: &str) -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, collection).vshard(),
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Kv(plan),
        post_set_op: nodedb_physical::physical_task::PostSetOp::None,
        txn_id: None,
    }
}

fn vshard_of(collection: &str) -> u32 {
    nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, collection)
        .vshard()
        .as_u32()
}

/// The class carries the passive reads and the coordinator's values,
/// locks the passive rows shared, and spans the write vShards.
#[test]
fn a_read_dependent_class_carries_its_passive_reads() {
    let (source, dest) = two_distinct_collections();
    let tasks = vec![
        kv_task(
            KvOp::Delete {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, &source),
                keys: vec![b"alice:sword".to_vec()],
                rls_write_check: RlsWriteCheck::pending_injection(),
                returning: None,
                rls_filters: Vec::new(),
                provenance: None,
            },
            &source,
        ),
        kv_task(
            KvOp::Put {
                declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, &dest),
                key: b"bob:sword".to_vec(),
                value: b"item".to_vec(),
                ttl_ms: 0,
                surrogate: Surrogate::new(3),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
                returning: None,
                rls_filters: Vec::new(),
                provenance: None,
            },
            &dest,
        ),
    ];
    let row = PassiveReadKeyId::kv(
        QualifiedCollection::new(DatabaseId::DEFAULT, &source),
        b"alice:sword".to_vec(),
    );
    let reads = PassiveReads {
        keys: BTreeMap::from([(
            vshard_of(&source),
            vec![EngineKeySet::Kv {
                collection: source.clone(),
                keys: SortedVec::new(vec![b"alice:sword".to_vec()]),
            }],
        )]),
        expected: BTreeMap::from([(row.clone(), Some(b"item".to_vec()))]),
    };

    let class =
        build_read_dependent_tx_class(&tasks, TenantId::new(1), reads).expect("valid class");

    let spec = class.dependent_reads.as_ref().expect("dependent reads");
    assert_eq!(
        spec.passive_reads.keys().copied().collect::<Vec<_>>(),
        vec![vshard_of(&source)]
    );
    assert_eq!(spec.expected.get(&row), Some(&Some(b"item".to_vec())));
    assert_eq!(class.read_set.0.len(), 1);
    let mut active = class.active_vshards().to_vec();
    active.sort_unstable();
    let mut expected_active = vec![vshard_of(&source), vshard_of(&dest)];
    expected_active.sort_unstable();
    assert_eq!(active, expected_active);
    assert!(
        class
            .participating_vshards()
            .contains(&VShardId::new(vshard_of(&source)))
    );
}

/// A class that names no passive row is refused.
#[test]
fn a_class_with_no_passive_row_is_refused() {
    let (source, _) = two_distinct_collections();
    let tasks = vec![kv_task(
        KvOp::Delete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, &source),
            keys: vec![b"k".to_vec()],
            rls_write_check: RlsWriteCheck::pending_injection(),
            returning: None,
            rls_filters: Vec::new(),
            provenance: None,
        },
        &source,
    )];
    assert!(
        build_read_dependent_tx_class(&tasks, TenantId::new(1), PassiveReads::default()).is_err()
    );
}
