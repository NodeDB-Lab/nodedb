use super::*;
use crate::control::security::catalog::StoredCollection;
use nodedb_types::DatabaseId;

/// A data group this node belongs to keeps its local membership; the
/// metadata group and foreign groups take the image's.
#[test]
fn merge_keeps_local_membership_of_hosted_data_groups() {
    let mut local = RoutingTable::uniform(2, &[1, 2, 3], 2);
    local.set_group_members(1, vec![1, 3]);
    local.set_group_members(0, vec![1]);
    let mut image = RoutingTable::uniform(2, &[1, 2, 3], 2);
    image.set_group_members(1, vec![2, 3]);
    image.set_group_members(0, vec![1, 2, 3]);
    let merged = merge_routing(&local, image, 1);
    assert_eq!(merged.group_info(1).unwrap().members, vec![1, 3]);
    assert_eq!(merged.group_info(0).unwrap().members, vec![1, 2, 3]);
}

/// An image captured from one data directory installs offline into
/// another: the replicated tables, offsets, routing, and epoch arrive.
#[test]
fn offline_capture_then_install_copies_the_image() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let routing = RoutingTable::uniform(2, &[1, 2], 2);
    let image = {
        let system = SystemCatalog::open(&source.path().join(SYSTEM_CATALOG_FILE)).unwrap();
        system
            .put_collection(
                DatabaseId::DEFAULT,
                &StoredCollection::stamped_for_test(1, "orders", "admin"),
            )
            .unwrap();
        let cluster = ClusterCatalog::open(&source.path().join(CLUSTER_CATALOG_FILE)).unwrap();
        cluster.save_routing(&routing).unwrap();
        cluster.save_cluster_epoch(4).unwrap();
        let offsets = OffsetStore::open(source.path()).unwrap();
        super::super::capture::capture_metadata_image(
            &system,
            &cluster,
            &offsets,
            &source.path().join(TLS_SUBDIR),
            17,
            2,
        )
        .unwrap()
    };

    install_metadata_image_offline(target.path(), &image, EpochPolicy::UseImage).unwrap();

    let system = SystemCatalog::open(&target.path().join(SYSTEM_CATALOG_FILE)).unwrap();
    assert!(
        system
            .get_collection(DatabaseId::DEFAULT, 1, "orders")
            .unwrap()
            .is_some()
    );
    let cluster = ClusterCatalog::open(&target.path().join(CLUSTER_CATALOG_FILE)).unwrap();
    assert_eq!(cluster.load_cluster_epoch().unwrap(), Some(4));
    assert_eq!(
        cluster.load_routing().unwrap().unwrap().num_groups(),
        routing.num_groups()
    );
    assert_eq!(image.applied_index, 17);
    assert_eq!(image.applied_term, 2);
}
