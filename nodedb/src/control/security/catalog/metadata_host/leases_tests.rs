use nodedb_cluster::DescriptorKind;
use nodedb_types::Hlc;

use super::*;

fn lease(name: &str, node_id: u64, expires: u64) -> DescriptorLease {
    DescriptorLease {
        descriptor_id: DescriptorId::new(0, 1, DescriptorKind::Collection, name),
        version: 3,
        node_id,
        expires_at: Hlc::new(expires, 0),
    }
}

/// Leases survive a reopen of the catalog file, and a release removes
/// only the holder's row.
#[test]
fn leases_survive_reopen_and_release_removes_one_holder() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    {
        let catalog = SystemCatalog::open(&path).unwrap();
        catalog
            .put_descriptor_lease(&lease("orders", 1, 10))
            .unwrap();
        catalog
            .put_descriptor_lease(&lease("orders", 2, 20))
            .unwrap();
        catalog
            .put_descriptor_lease(&lease("orders", 1, 30))
            .unwrap();
        catalog
            .remove_descriptor_leases(2, &[lease("orders", 2, 0).descriptor_id])
            .unwrap();
    }
    let catalog = SystemCatalog::open(&path).unwrap();
    let leases = catalog.load_descriptor_leases().unwrap();
    assert_eq!(leases, vec![lease("orders", 1, 30)]);
}
