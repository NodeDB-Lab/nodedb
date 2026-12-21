use nodedb_cluster::{
    DescriptorId, DescriptorKind, DescriptorLease, DrainOwner, MetadataApplier, MetadataEntry,
    PendingDdlObject, encode_entry,
};
use nodedb_types::Hlc;

use crate::control::catalog_entry;
use crate::control::catalog_entry::CatalogEntry;
use crate::control::lease::DrainEntry;
use crate::control::security::catalog::StoredCollection;

use super::super::MetadataCommitApplier;
use super::super::test_fixture::applier_with_shared_at;
use super::{seed_host_tables, seed_metadata_cache};

async fn apply(applier: &MetadataCommitApplier, index: u64, entry: &MetadataEntry) {
    assert_eq!(
        applier
            .apply(&[(index, encode_entry(entry).unwrap())])
            .await,
        index,
        "entry {index} must apply"
    );
}

fn orders() -> DescriptorId {
    DescriptorId::new(0, 7, DescriptorKind::Collection, "orders")
}

fn pending_object() -> PendingDdlObject {
    let stored = StoredCollection::new(7, "pending_orders", "tester");
    PendingDdlObject::Create {
        entry: Box::new(MetadataEntry::CatalogDdl {
            payload: catalog_entry::encode(&CatalogEntry::PutCollection(Box::new(stored))).unwrap(),
        }),
    }
}

/// Every durable host table round-trips: apply in one session, reopen the
/// catalog, seed a fresh session, and read the same state back.
#[tokio::test(flavor = "multi_thread")]
async fn applied_host_state_is_seeded_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let lease = DescriptorLease {
        descriptor_id: orders(),
        version: 3,
        node_id: 2,
        expires_at: Hlc::new(70, 0),
    };
    let moving = DrainOwner::MoveTenant {
        tenant_id: 7,
        source_db_id: 0,
    };
    // Built once: `StoredCollection::new` stamps `created_at` from the
    // clock, so two builds differ when they straddle a second.
    let pending = pending_object();
    {
        let (applier, _state) = applier_with_shared_at(dir.path(), "first.wal");
        apply(
            &applier,
            1,
            &MetadataEntry::DescriptorLeaseGrant(lease.clone()),
        )
        .await;
        apply(
            &applier,
            2,
            &MetadataEntry::ClusterVersionBump { from: 0, to: 3 },
        )
        .await;
        apply(
            &applier,
            3,
            &MetadataEntry::DdlPrepareAcquire {
                token: 42,
                node_id: 2,
            },
        )
        .await;
        // A pending propose reserves only under the lease owner's token.
        apply(
            &applier,
            4,
            &MetadataEntry::DdlPendingPropose {
                token: 42,
                objects: vec![pending.clone()],
                proposed_at: Hlc::new(60, 0),
            },
        )
        .await;
        for (index, owner, up_to) in [(5, DrainOwner::Ddl, 4), (6, moving.clone(), 6)] {
            apply(
                &applier,
                index,
                &MetadataEntry::DescriptorDrainStart {
                    descriptor_id: orders(),
                    up_to_version: up_to,
                    expires_at: Hlc::new(90, 0),
                    proposer_node_id: 2,
                    owner,
                },
            )
            .await;
        }
        apply(
            &applier,
            7,
            &MetadataEntry::DescriptorDrainEnd {
                descriptor_id: orders(),
                owner: moving,
            },
        )
        .await;
    }

    let (applier, state) = applier_with_shared_at(dir.path(), "second.wal");
    seed_host_tables(&state).unwrap();
    seed_metadata_cache(&state.metadata_cache, state.credentials.catalog()).unwrap();
    {
        let cache = state.metadata_cache.read().unwrap();
        assert_eq!(cache.leases.get(&(orders(), 2)), Some(&lease));
        assert_eq!(cache.cluster_version, 3);
        assert_eq!(
            cache.last_applied_hlc,
            Hlc::new(90, 0),
            "the floor is the highest seeded lease or drain expiry"
        );
        assert!(cache.topology_log.is_empty() && cache.routing_log.is_empty());
    }
    assert_eq!(
        state.lease_drain.snapshot(),
        vec![(
            orders(),
            DrainOwner::Ddl,
            DrainEntry {
                up_to_version: 4,
                expires_at: Hlc::new(90, 0),
                proposer_node_id: 2,
            }
        )],
        "an ended owner's drain is not seeded"
    );
    let record = state.pending_ddl.get(42).expect("pending record seeded");
    assert_eq!(record.objects, vec![pending]);
    assert_eq!(record.proposed_at, Hlc::new(60, 0));
    assert_eq!(
        state
            .metadata_ddl
            .owner
            .lock()
            .unwrap()
            .map(|owner| (owner.token, owner.node_id)),
        Some((42, 2))
    );
    assert_eq!(
        state
            .metadata_ddl
            .applied_token
            .load(std::sync::atomic::Ordering::Acquire),
        0
    );

    // Releases remove the rows the grants wrote.
    apply(
        &applier,
        1,
        &MetadataEntry::DescriptorLeaseRelease {
            node_id: 2,
            descriptor_ids: vec![orders()],
        },
    )
    .await;
    apply(&applier, 2, &MetadataEntry::DdlPrepareRelease { token: 42 }).await;
    let catalog = state.credentials.catalog();
    assert!(catalog.load_descriptor_leases().unwrap().is_empty());
    assert_eq!(catalog.load_ddl_owner().unwrap(), None);
}
