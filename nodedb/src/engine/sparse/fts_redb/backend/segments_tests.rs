use std::sync::Arc;

use super::*;
use crate::engine::durability_gate::GatedDatabase;
use crate::storage::quarantine::{QuarantineRegistry, SegmentKey};

const DB: u64 = 1;
const TID: u64 = 2;
const INDEX: IndexScope<'static> = IndexScope::document("docs");

fn open(reg: &Arc<QuarantineRegistry>) -> (RedbFtsBackend, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = GatedDatabase::create(dir.path().join("fts.redb")).expect("create");
    let mut backend = RedbFtsBackend::open(Arc::new(db)).expect("open");
    backend.set_quarantine_registry(Arc::clone(reg));
    (backend, dir)
}

fn key(segment_id: &str) -> SegmentKey {
    let scope = CollectionScope::new(DB, TID, INDEX.collection());
    FtsSegmentRef {
        scope: &scope,
        field: None,
        segment_id,
    }
    .key()
}

fn quarantine(reg: &QuarantineRegistry, segment_id: &str) {
    reg.record_failure(key(segment_id), "crc").expect("strike");
    reg.record_failure(key(segment_id), "crc")
        .expect_err("second strike");
    assert!(reg.is_quarantined(&key(segment_id)));
}

/// New bytes under a segment id leave no record of the old bytes, whether
/// a write replaced them, a removal dropped them, or a compaction merged
/// them.
#[test]
fn every_segment_change_releases_its_quarantine_record() {
    let reg = Arc::new(QuarantineRegistry::new());
    let (backend, _dir) = open(&reg);

    quarantine(&reg, "s1");
    write(&backend, DB, TID, INDEX, "s1", b"bytes").expect("write");
    assert!(!reg.is_quarantined(&key("s1")));

    quarantine(&reg, "s1");
    remove(&backend, DB, TID, INDEX, "s1").expect("remove");
    assert!(!reg.is_quarantined(&key("s1")));

    quarantine(&reg, "merged");
    quarantine(&reg, "kept");
    compact_commit(
        &backend,
        CompactCommit {
            database_id: DB,
            tid: TID,
            index: INDEX,
            new_segment_id: "new",
            new_segment_data: b"bytes",
            merged_ids: &["merged".to_string()],
        },
    )
    .expect("compact");
    assert!(!reg.is_quarantined(&key("merged")));
    assert!(reg.is_quarantined(&key("kept")));

    super::super::purge::collection(&backend, DB, TID, INDEX.collection()).expect("purge");
    assert!(!reg.is_quarantined(&key("kept")));
}
