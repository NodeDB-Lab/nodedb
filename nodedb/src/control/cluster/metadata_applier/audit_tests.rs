use std::time::{Duration, Instant};

use super::super::test_fixture::applier_with_shared_at;
use super::*;
use crate::control::security::audit::AuditEvent;
use crate::control::security::audit::restore::replay_after_crash;
use crate::control::security::catalog::StoredCollection;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ddl_audit_entry_survives_a_crash() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_applier, state) = applier_with_shared_at(dir.path(), "ddl-audit.wal");
    let stamped = catalog_entry::CatalogEntry::PutCollection(Box::new(
        StoredCollection::stamped_for_test(7, "crash_coll", "tester"),
    ));
    emit_ddl_audit(&state, 11, &stamped, None);

    // The emit runs on a blocking task, so wait until it lands in the buffer.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let landed = state
            .audit
            .lock()
            .expect("audit lock")
            .all()
            .iter()
            .any(|e| e.source == "metadata_group");
        if landed {
            break;
        }
        assert!(Instant::now() < deadline, "the DDL audit emit never ran");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let replayed = replay_after_crash(&state.wal);
    assert!(
        replayed
            .iter()
            .any(|e| e.source == "metadata_group" && e.event == AuditEvent::DdlChange),
        "the metadata-applier entry must replay after a crash: {replayed:?}"
    );
}
