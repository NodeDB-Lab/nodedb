use nodedb_cluster::SnapshotQuarantineHook;

use super::*;

/// A good retransmit clears the registry record, so the debug listing and
/// the gauge stop naming the chunk.
#[test]
fn a_good_chunk_clears_its_quarantine_from_the_registry() {
    let hook = RaftSnapshotQuarantineHook {
        registry: Arc::new(crate::storage::quarantine::QuarantineRegistry::new()),
    };
    assert!(!hook.record_failure(1, 9, "crc"));
    assert!(hook.record_failure(1, 9, "crc"));
    assert!(hook.is_quarantined(1, 9));

    hook.record_success(1, 9);

    assert!(!hook.is_quarantined(1, 9));
    assert!(hook.registry.quarantined_snapshot().is_empty());
    assert!(!hook.record_failure(1, 9, "crc"), "a fresh first strike");
}
