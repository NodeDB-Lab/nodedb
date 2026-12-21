use std::path::PathBuf;

use nodedb_types::{MirrorFailure, MirrorMode, MirrorOrigin};
use tempfile::TempDir;

use super::*;
use crate::control::security::catalog::database_types::DatabaseStatus;

fn descriptor(id: u64, status: Option<MirrorStatus>) -> DatabaseDescriptor {
    DatabaseDescriptor {
        id: DatabaseId::new(id),
        name: format!("db{id}"),
        status: DatabaseStatus::Mirroring,
        created_at_lsn: 0,
        quota_ref: 0,
        parent_clone: None,
        mirror_origin: status.map(|status| MirrorOrigin {
            source_cluster: "source".to_string(),
            source_database: DatabaseId::new(0),
            source_database_name: "source_db".to_string(),
            mode: MirrorMode::Async,
            status,
        }),
        audit_dml: nodedb_types::AuditDmlMode::None,
        idle_session_timeout_secs: 0,
    }
}

#[test]
fn every_unpromoted_status_is_read_only() {
    let fence = MirrorFence::new();
    for (id, status) in [
        (
            11,
            MirrorStatus::Bootstrapping {
                bytes_done: 0,
                bytes_total: 0,
            },
        ),
        (12, MirrorStatus::Following),
        (13, MirrorStatus::Degraded),
        (14, MirrorStatus::Disconnected),
        (15, MirrorStatus::Promoting { final_cut: 3 }),
        (
            16,
            MirrorStatus::Failed {
                failure: MirrorFailure::LogTruncated {
                    group: 1,
                    first_available: 2,
                },
            },
        ),
    ] {
        fence.apply_descriptor(&descriptor(id, Some(status)));
        assert_eq!(
            fence.read_only_name(DatabaseId::new(id)).as_deref(),
            Some(format!("db{id}").as_str())
        );
    }
}

#[test]
fn a_plain_database_is_writable() {
    let fence = MirrorFence::new();
    fence.apply_descriptor(&descriptor(20, None));
    assert!(fence.read_only_name(DatabaseId::new(20)).is_none());
}

#[test]
fn promotion_clears_the_entry() {
    let fence = MirrorFence::new();
    fence.apply_descriptor(&descriptor(21, Some(MirrorStatus::Following)));
    fence.apply_descriptor(&descriptor(21, Some(MirrorStatus::Promoted)));
    assert!(fence.read_only_name(DatabaseId::new(21)).is_none());
}

#[test]
fn a_drop_clears_the_entry() {
    let fence = MirrorFence::new();
    fence.apply_descriptor(&descriptor(22, Some(MirrorStatus::Following)));
    fence.remove(DatabaseId::new(22));
    assert!(fence.read_only_name(DatabaseId::new(22)).is_none());
}

#[test]
fn a_catalog_load_replaces_the_set() {
    let dir = TempDir::new().expect("tempdir");
    let path: PathBuf = dir.path().join("system.redb");
    let catalog = SystemCatalog::open(&path).expect("open catalog");
    catalog
        .put_database(&descriptor(31, Some(MirrorStatus::Following)))
        .expect("put mirror");
    catalog
        .put_database(&descriptor(32, Some(MirrorStatus::Promoted)))
        .expect("put promoted");

    let fence = MirrorFence::new();
    fence.apply_descriptor(&descriptor(33, Some(MirrorStatus::Following)));
    fence.load_from_catalog(&catalog).expect("load");

    assert!(fence.read_only_name(DatabaseId::new(31)).is_some());
    assert!(fence.read_only_name(DatabaseId::new(32)).is_none());
    assert!(
        fence.read_only_name(DatabaseId::new(33)).is_none(),
        "a database the catalog does not hold leaves the set"
    );
}
