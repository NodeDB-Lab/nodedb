use nodedb_array::sync::hlc::{Hlc, MAX_PHYSICAL_MS};
use nodedb_array::sync::replica_id::ReplicaId;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::wal::WalManager;

#[test]
fn apply_array_schema_rejects_out_of_range_hlc() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("apply-schema.wal")).expect("wal"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let tracker = Arc::new(ProposeTracker::new());
    let invalid = Hlc {
        physical_ms: MAX_PHYSICAL_MS + 1,
        logical: 0,
        replica_id: ReplicaId(1),
    };
    let pos = AppliedPosition {
        group_id: 1,
        log_index: 1,
        applied_key: 1,
        commit_hlc: 0,
        system_ordinal: None,
    };
    let payload = ArraySchemaPayload {
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        array: "arr",
        snapshot_payload: &[],
        schema_hlc_bytes: invalid.to_bytes(),
    };
    assert!(!apply_array_schema(&state, &tracker, pos, payload));
}
