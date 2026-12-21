use nodedb_cluster::DescriptorKind;

use super::*;

fn drain(owner: DrainOwner, up_to: u64) -> StoredDrain {
    StoredDrain {
        descriptor_id: DescriptorId::new(0, 1, DescriptorKind::Collection, "orders"),
        owner,
        up_to_version: up_to,
        expires_at: Hlc::new(50, 0),
        proposer_node_id: 3,
    }
}

/// Drains survive a reopen, and removing one owner's row leaves the
/// other owner's drain of the same descriptor.
#[test]
fn drains_survive_reopen_and_end_per_owner() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    let moving = DrainOwner::MoveTenant {
        tenant_id: 1,
        source_db_id: 0,
    };
    {
        let catalog = SystemCatalog::open(&path).unwrap();
        catalog
            .put_descriptor_drain(&drain(DrainOwner::Ddl, 4))
            .unwrap();
        catalog
            .put_descriptor_drain(&drain(moving.clone(), 6))
            .unwrap();
        catalog
            .remove_descriptor_drains(&[(drain(DrainOwner::Ddl, 0).descriptor_id, DrainOwner::Ddl)])
            .unwrap();
    }
    let catalog = SystemCatalog::open(&path).unwrap();
    assert_eq!(
        catalog.load_descriptor_drains().unwrap(),
        vec![drain(moving, 6)]
    );
}
