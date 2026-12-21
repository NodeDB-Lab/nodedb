use nodedb_types::{MirrorMode, MirrorOrigin};

use super::*;
use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_entry::apply::apply_to;

const DB: u64 = 1040;

fn descriptor(mirror_status: Option<MirrorStatus>) -> DatabaseDescriptor {
    let status = match mirror_status {
        Some(MirrorStatus::Promoted) | None => DatabaseStatus::Active,
        Some(_) => DatabaseStatus::Mirroring,
    };
    DatabaseDescriptor {
        id: DatabaseId::new(DB),
        name: "mirror_db".to_string(),
        status,
        created_at_lsn: 0,
        quota_ref: 0,
        parent_clone: None,
        mirror_origin: mirror_status.map(|status| MirrorOrigin {
            source_cluster: "source".to_string(),
            source_database: DatabaseId::new(DB),
            source_database_name: "orders".to_string(),
            mode: MirrorMode::Async,
            status,
        }),
        audit_dml: nodedb_types::AuditDmlMode::None,
        idle_session_timeout_secs: 0,
    }
}

fn state(ready_cut: u64) -> MirrorCutState {
    MirrorCutState {
        ready_cut,
        applied_cut: ready_cut,
        applied_cut_hlc_ns: 1,
        cap_ordinal: 1,
        positions: Vec::new(),
        epochs: Vec::new(),
        fence_epoch: 0,
        source_timeline: None,
    }
}

fn entry(ready_cut: u64) -> CatalogEntry {
    CatalogEntry::PutMirrorCutState {
        database_id: DB,
        state: Box::new(state(ready_cut)),
    }
}

fn cut_state(catalog: &SystemCatalog) -> Option<MirrorCutState> {
    catalog
        .get_mirror_cut_state(DatabaseId::new(DB))
        .expect("read cut state")
}

#[test]
fn a_following_mirror_takes_the_state_and_a_replay_moves_nothing_back() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    catalog
        .put_database(&descriptor(Some(MirrorStatus::Following)))
        .expect("put");
    apply_to(&entry(3), &catalog).expect("apply");
    apply_to(&entry(2), &catalog).expect("apply late entry");
    assert_eq!(cut_state(&catalog), Some(state(3)));
}

#[test]
fn a_failed_mirror_still_takes_the_state() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    catalog
        .put_database(&descriptor(Some(MirrorStatus::Failed {
            failure: nodedb_types::MirrorFailure::SourceDropped,
        })))
        .expect("put");
    apply_to(&entry(3), &catalog).expect("apply");
    assert_eq!(cut_state(&catalog), Some(state(3)));
}

#[test]
fn a_database_that_follows_nothing_writes_nothing() {
    for present in [
        None,
        Some(descriptor(None)),
        Some(descriptor(Some(MirrorStatus::Promoted))),
    ] {
        let catalog = SystemCatalog::open_in_memory().expect("catalog");
        if let Some(present) = present {
            catalog.put_database(&present).expect("put");
        }
        apply_to(&entry(3), &catalog).expect("apply");
        assert_eq!(cut_state(&catalog), None);
    }
}

#[test]
fn rebootstrap_applies_only_when_failed_and_refuses_moved_mirror() {
    use nodedb_types::HlcClock;

    use crate::control::catalog_entry::descriptor_stamp::stamp;
    use crate::control::security::catalog::StoredCollection;

    let rebootstrap_for = |catalog: &SystemCatalog| {
        stamp(
            CatalogEntry::RebootstrapMirror {
                database_id: DB,
                entries: vec![CatalogEntry::PurgeCollection {
                    database_id: DB,
                    tenant_id: 1,
                    name: "docs".to_string(),
                    target_descriptor_version: 0,
                    target_hlc: nodedb_types::Hlc::ZERO,
                }],
            },
            &HlcClock::new(),
            catalog,
        )
        .expect("stamp rebootstrap")
    };

    for non_failed in [MirrorStatus::Following, MirrorStatus::Promoted] {
        let catalog = SystemCatalog::open_in_memory().expect("catalog");
        catalog
            .put_database(&descriptor(Some(non_failed.clone())))
            .expect("put db");
        catalog
            .raise_mirror_cut_state(DatabaseId::new(DB), &state(5))
            .expect("put cut");
        let mut coll = StoredCollection::stamped_for_test(1, "docs", "admin");
        coll.database_id = DatabaseId::new(DB);
        apply_to(&CatalogEntry::PutCollection(Box::new(coll)), &catalog).expect("put coll");

        let rebootstrap_entry = rebootstrap_for(&catalog);
        let outcome = apply_to(&rebootstrap_entry, &catalog).expect("refuse cleanly");
        assert!(matches!(outcome, ApplyOutcome::Refused(_)), "{outcome:?}");
        assert!(
            catalog
                .get_collection(DatabaseId::new(DB), 1, "docs")
                .expect("read coll")
                .expect("coll intact")
                .is_active,
            "refused rebootstrap must not deactivate mirror objects"
        );
        assert_eq!(cut_state(&catalog), Some(state(5)));
    }

    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    catalog
        .put_database(&descriptor(Some(MirrorStatus::Failed {
            failure: nodedb_types::MirrorFailure::SourceDropped,
        })))
        .expect("put failed db");
    catalog
        .raise_mirror_cut_state(DatabaseId::new(DB), &state(5))
        .expect("put cut");
    let mut coll = StoredCollection::stamped_for_test(1, "docs", "admin");
    coll.database_id = DatabaseId::new(DB);
    apply_to(&CatalogEntry::PutCollection(Box::new(coll)), &catalog).expect("put coll");

    let rebootstrap_entry = rebootstrap_for(&catalog);
    assert_eq!(
        apply_to(&rebootstrap_entry, &catalog).expect("apply failed rebootstrap"),
        ApplyOutcome::Applied
    );
    assert!(
        !catalog
            .get_collection(DatabaseId::new(DB), 1, "docs")
            .expect("read coll")
            .expect("coll marked inactive")
            .is_active
    );
    assert_eq!(cut_state(&catalog), Some(MirrorCutState::default()));
    assert!(matches!(
        catalog
            .get_database(DatabaseId::new(DB))
            .expect("get db")
            .expect("db exists")
            .mirror_origin
            .expect("origin")
            .status,
        MirrorStatus::Bootstrapping { .. }
    ));
    assert_eq!(
        apply_to(&rebootstrap_entry, &catalog).expect("replay bootstrapping"),
        ApplyOutcome::Unchanged
    );
}
