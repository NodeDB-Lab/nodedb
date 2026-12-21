use super::super::shares::split_by_mirror_group;
use super::*;
use crate::control::wal_replication::types::MirrorCalvinFloor;

const DB: DatabaseId = DatabaseId::new(1400);

fn put(database: u64) -> ReplicatedEntry {
    ReplicatedEntry::new(
        1,
        database,
        2,
        ReplicatedWrite::PointPut {
            collection: "docs".into(),
            document_id: "d".into(),
            value: vec![1],
            surrogate: 77,
            resolved_sum_targets: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
        },
    )
}

fn stamp() -> MirrorEntryStamp {
    MirrorEntryStamp {
        source_group: 3,
        source_index: 9,
        cut: 5,
        epoch: 6,
    }
}

#[test]
fn the_rewrite_keeps_what_the_source_decided() {
    let mut entry = put(DB.as_u64());
    entry.system_ordinal = 41;
    entry.write_hlc = 42;
    entry.metadata_floor = 43;
    entry.user_roles = vec!["role".into()];
    entry.config_pins = nodedb_physical::physical_plan::RedoPins {
        configs: Vec::new(),
        crs: Some(std::sync::Arc::new(
            nodedb_physical::physical_plan::CrsPin {
                digest: 5,
                bytes: vec![0x90].into(),
            },
        )),
    };
    let pins = entry.config_pins.clone();
    let key = entry.idempotency_key;

    rewrite_entry(&mut entry, stamp(), 8);

    assert_eq!(entry.idempotency_key, key);
    assert_eq!(entry.config_pins, pins, "the source's pins");
    assert_eq!(entry.system_ordinal, 41);
    assert_eq!(entry.write_hlc, 42);
    assert_eq!(entry.user_roles, vec!["role".to_string()]);
    assert_eq!(entry.metadata_floor, 8, "the mirror's own floor");
    assert_eq!(entry.mirror, Some(stamp()));
    assert_eq!(
        entry.event_source,
        ReplicatedEventSource::from(EventSource::RaftFollower)
    );
    let ReplicatedWrite::PointPut { surrogate, .. } = entry.write else {
        panic!("the write changed shape");
    };
    assert_eq!(surrogate, 77, "the carried surrogate installs as it came");
}

#[test]
fn bytes_that_are_no_entry_are_poison() {
    assert!(matches!(
        check_data_entry(b"not an entry", 3, 9, DB),
        Err(MirrorFailure::PoisonEntry {
            source_group: 3,
            source_index: 9,
            ..
        })
    ));
}

#[test]
fn another_databases_entry_is_poison() {
    let bytes = put(1401).encode().expect("encode");
    assert!(matches!(
        check_data_entry(&bytes, 3, 9, DB),
        Err(MirrorFailure::PoisonEntry { .. })
    ));
}

#[test]
fn what_the_filter_drops_is_poison() {
    let timeout = ReplicatedEntry::new(
        1,
        DB.as_u64(),
        2,
        ReplicatedWrite::CalvinReadTimeout {
            epoch: 1,
            position: 2,
            tenant_id: 1,
        },
    );
    let bytes = timeout.encode().expect("encode");
    assert!(matches!(
        check_data_entry(&bytes, 3, 9, DB),
        Err(MirrorFailure::PoisonEntry { .. })
    ));
}

#[test]
fn a_stamped_entry_is_poison() {
    let mut entry = put(DB.as_u64());
    entry.mirror = Some(stamp());
    let bytes = entry.encode().expect("encode");
    assert!(matches!(
        check_data_entry(&bytes, 3, 9, DB),
        Err(MirrorFailure::PoisonEntry { .. })
    ));
}

#[test]
fn a_barrier_gives_its_mark() {
    let mark = nodedb_types::MirrorCutMark {
        seq: 11,
        cap_ordinal: 12,
        metadata_index: 13,
        surrogate_hwm: 14,
    };
    let entry = ReplicatedEntry::new(
        0,
        0,
        2,
        ReplicatedWrite::CutBarrier {
            hlc: 14,
            restore_point: 0,
            capture: None,
            mirror: Some(MirrorBarrier {
                mark,
                calvin_floors: vec![MirrorCalvinFloor {
                    vshard: 2,
                    epoch: 15,
                }],
            }),
        },
    );
    let bytes = entry.encode().expect("encode");
    match check_data_entry(&bytes, 3, 9, DB).expect("a barrier") {
        CheckedEntry::Barrier { hlc, barrier } => {
            assert_eq!(hlc, 14);
            assert_eq!(barrier.mark, mark);
            assert_eq!(barrier.calvin_floors.len(), 1);
        }
        CheckedEntry::Data(entry) => panic!("expected a barrier, got {entry:?}"),
    }
}

#[test]
fn a_data_entry_passes() {
    let bytes = put(DB.as_u64()).encode().expect("encode");
    assert!(matches!(
        check_data_entry(&bytes, 3, 9, DB),
        Ok(CheckedEntry::Data(_))
    ));
}

fn strict_type() -> CollectionType {
    CollectionType::strict(
        nodedb_types::columnar::StrictSchema::new(vec![
            nodedb_types::columnar::ColumnDef::required(
                "id",
                nodedb_types::columnar::ColumnType::String,
            ),
        ])
        .expect("schema"),
    )
}

fn row_payload(stored: &StoredCollection) -> Vec<u8> {
    catalog_entry::encode(&CatalogEntry::PutCollection(Box::new(stored.clone()))).expect("encode")
}

fn check_second_row(mutate: impl FnOnce(&mut StoredCollection)) -> Result<(), MirrorFailure> {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    let mut check = CatalogCheck::new(&catalog, DB, DescriptorRule::Log);
    let first = StoredCollection::stamped_for_test(1, "c", "owner");
    check.check(&row_payload(&first), 1).expect("first row");
    let mut second = first;
    mutate(&mut second);
    check.check(&row_payload(&second), 2)
}

/// The conversion's data-group entry re-encodes the mirror's rows.
#[test]
fn a_row_that_names_a_new_conversion_passes() {
    assert!(
        check_second_row(|row| {
            row.collection_type = strict_type();
            row.storage_conversion = Some(nodedb_physical::physical_plan::StorageConversion {
                generation: 1,
                incarnation: row.incarnation,
                source: nodedb_physical::physical_plan::StorageMode::Schemaless,
            });
        })
        .is_ok()
    );
}

/// No log entry re-encodes these rows, so the link stops.
#[test]
fn a_family_change_with_no_new_conversion_stops_the_link() {
    assert!(matches!(
        check_second_row(|row| row.collection_type = strict_type()),
        Err(MirrorFailure::UnsupportedSourceOp { .. })
    ));
}

/// A conversion stamp of another incarnation says nothing of these rows.
#[test]
fn a_conversion_of_another_incarnation_does_not_count() {
    assert!(matches!(
        check_second_row(|row| {
            row.collection_type = strict_type();
            row.storage_conversion = Some(nodedb_physical::physical_plan::StorageConversion {
                generation: 1,
                incarnation: nodedb_types::Hlc::ZERO,
                source: nodedb_physical::physical_plan::StorageMode::Schemaless,
            });
        }),
        Err(MirrorFailure::UnsupportedSourceOp { .. })
    ));
}

/// ALTER moves a strict schema, and no rows change encoding family.
#[test]
fn a_schema_change_inside_one_family_passes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    let mut check = CatalogCheck::new(&catalog, DB, DescriptorRule::Log);
    let mut row = StoredCollection::stamped_for_test(1, "c", "owner");
    row.collection_type = strict_type();
    check.check(&row_payload(&row), 1).expect("first row");
    row.collection_type = CollectionType::strict(
        nodedb_types::columnar::StrictSchema::new(vec![
            nodedb_types::columnar::ColumnDef::required(
                "id",
                nodedb_types::columnar::ColumnType::String,
            ),
            nodedb_types::columnar::ColumnDef::required(
                "added",
                nodedb_types::columnar::ColumnType::String,
            ),
        ])
        .expect("schema"),
    );
    assert!(check.check(&row_payload(&row), 2).is_ok());
}

fn purge(vshards: Vec<u32>) -> ReplicatedEntry {
    ReplicatedEntry::new(
        1,
        DB.as_u64(),
        vshards.first().copied().unwrap_or(0),
        ReplicatedWrite::TenantPurge {
            collections: vec!["c".into()],
            vshards,
        },
    )
}

fn share_vshards(entry: &ReplicatedEntry) -> Vec<u32> {
    match &entry.write {
        ReplicatedWrite::TenantPurge { vshards, .. } => vshards.clone(),
        other => panic!("not a purge: {other:?}"),
    }
}

/// A purge spans the mirror's groups: each group takes only its vShards, at
/// a vShard of its own, under its own key.
#[test]
fn a_purge_splits_along_the_mirror_groups() {
    let entry = purge(vec![1, 2, 3, 4]);
    let original = entry.idempotency_key;
    let shares = split_by_mirror_group(&entry, |vshard| Ok(u64::from(vshard % 2))).expect("split");
    assert_eq!(shares.len(), 2);
    assert_eq!(share_vshards(&shares[0]), vec![2, 4]);
    assert_eq!(shares[0].vshard_id, 2);
    assert_eq!(share_vshards(&shares[1]), vec![1, 3]);
    assert_eq!(shares[1].vshard_id, 1);
    assert_ne!(shares[0].idempotency_key, shares[1].idempotency_key);
    assert_ne!(shares[0].idempotency_key, 0);
    assert_ne!(shares[1].idempotency_key, original);
}

/// A re-proposed cut proposes the same shares under the same keys.
#[test]
fn a_split_derives_the_same_keys_each_time() {
    let entry = purge(vec![1, 2]);
    let first = split_by_mirror_group(&entry, |vshard| Ok(u64::from(vshard))).expect("split");
    let second = split_by_mirror_group(&entry, |vshard| Ok(u64::from(vshard))).expect("split");
    for (one, other) in first.iter().zip(&second) {
        assert_eq!(one.idempotency_key, other.idempotency_key);
    }
}

#[test]
fn a_purge_inside_one_group_stays_whole() {
    let entry = purge(vec![1, 2]);
    let original = entry.idempotency_key;
    let shares = split_by_mirror_group(&entry, |_| Ok(5)).expect("split");
    assert_eq!(shares.len(), 1);
    assert_eq!(shares[0].idempotency_key, original);
    assert_eq!(share_vshards(&shares[0]), vec![1, 2]);
}

#[test]
fn any_other_write_passes_through() {
    let shares = split_by_mirror_group(&put(DB.as_u64()), |_| {
        Err(crate::Error::Internal {
            detail: "no routing is consulted".into(),
        })
    })
    .expect("no split");
    assert_eq!(shares.len(), 1);
}

#[test]
fn a_dropped_source_and_a_tenant_move_stop_the_link() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    let mut check = CatalogCheck::new(&catalog, DB, DescriptorRule::Log);
    let drop = catalog_entry::encode(&CatalogEntry::DeleteDatabase { db_id: DB.as_u64() })
        .expect("encode");
    assert_eq!(check.check(&drop, 4), Err(MirrorFailure::SourceDropped));
    assert!(matches!(
        check.check(b"not a payload", 4),
        Err(MirrorFailure::PoisonEntry { .. })
    ));
}

/// A row past its descriptor's next version halts the metadata applier, so
/// the check stops the link first. A capture's row starts its history.
#[test]
fn a_descriptor_gap_stops_the_link_outside_the_log() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    let mut row = StoredCollection::stamped_for_test(1, "c", "owner");
    row.descriptor_version = 9;
    let payload = row_payload(&row);
    let mut tail = CatalogCheck::new(&catalog, DB, DescriptorRule::Log);
    assert!(matches!(
        tail.check(&payload, 7),
        Err(MirrorFailure::ApplyError {
            source_index: 7,
            ..
        })
    ));
    let mut image = CatalogCheck::new(&catalog, DB, DescriptorRule::Image);
    assert!(image.check(&payload, 7).is_ok());
}

/// An entry that names a collection neither the catalog nor the cut holds
/// never enters the log. One the cut creates or purges passes.
#[test]
fn an_entry_of_an_unknown_collection_is_a_schema_mismatch() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    let mut check = CatalogCheck::new(&catalog, DB, DescriptorRule::Log);
    let mut entry = put(DB.as_u64());
    entry.incarnations = vec![crate::control::wal_replication::CollectionIncarnation {
        collection: format!("{}/c", DB.as_u64()),
        incarnation: nodedb_types::Hlc::ZERO,
        kind: IncarnationKind::Collection,
    }];
    assert_eq!(
        check.check_entry_schema(&entry, 3, 11),
        Err(MirrorFailure::SchemaMismatch {
            collection: "c".to_string(),
            source_group: 3,
            source_index: 11,
        })
    );
    let row = StoredCollection::stamped_for_test(entry.tenant_id, "c", "owner");
    check.check(&row_payload(&row), 2).expect("the row");
    assert!(check.check_entry_schema(&entry, 3, 11).is_ok());
}
