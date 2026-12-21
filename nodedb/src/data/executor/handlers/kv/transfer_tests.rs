use nodedb_physical::physical_plan::{KvOp, KvResolvedMutation};
use nodedb_types::{QualifiedCollection, RlsWriteCheck, Surrogate};

use super::*;
use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::types::{DatabaseId, TenantId, VShardId};

fn task(tid: u64) -> ExecutionTask {
    CoreLoop::replay_task(
        TenantId::new(tid),
        DatabaseId::DEFAULT,
        VShardId::new(0),
        PhysicalPlan::Kv(KvOp::Get {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "inventory"),
            key: b"k".to_vec(),
            rls_filters: Vec::new(),
            surrogate_ceiling: None,
            system_time: nodedb_types::SystemTimeScope::Current,
        }),
        None,
    )
}

#[test]
fn transfer_item_and_resolved_write_propagate_kv_identity_conflict() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: 0,
            tenant_id: 2,
            collection: "inventory",
            key: b"sword",
            value: b"steel",
            ttl_ms: 0,
            now_ms: current_ms(),
            surrogate: Surrogate::new(5),
        })
        .expect("seed source");
    core.kv_engine
        .seed_conflicting_identity_for_test(0, 2, "dest_coll", 0, 1, "held");

    let t = task(2);
    let check = RlsWriteCheck::already_decided_elsewhere();
    let move_resp = core.execute_kv_transfer_item(
        &t,
        TransferItemParams {
            did: 0,
            tid: 2,
            source_collection: "inventory",
            dest_collection: "dest_coll",
            item_key: b"sword",
            dest_key: b"sword_dst",
            surrogate: Surrogate::new(6),
            source_rls_write_check: &check,
            dest_rls_write_check: &check,
            declared: &[],
        },
    );
    assert_eq!(move_resp.status, Status::Error);
    assert!(matches!(
        move_resp.error_code.as_deref(),
        Some(ErrorCode::Internal { detail })
            if detail.contains("dest_coll") && detail.contains("already held")
    ));
    // Source item must remain intact when destination identity conflicts.
    assert_eq!(
        core.kv_engine
            .get(0, 2, "inventory", b"sword", current_ms()),
        Some(b"steel".to_vec())
    );

    let resolved_resp = core.execute_kv_resolved_write(
        &t,
        0,
        2,
        &[
            KvResolvedMutation::Delete {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "inventory"),
                key: b"sword".to_vec(),
                precondition: Some(b"steel".to_vec()),
            },
            KvResolvedMutation::Put {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "dest_coll"),
                key: b"sword_dst".to_vec(),
                value: b"steel".to_vec(),
                ttl_ms: 0,
                expire_at_ms: 0,
                surrogate: Surrogate::new(6),
                precondition: None,
            },
        ],
        &[],
        &check,
    );
    assert_eq!(resolved_resp.status, Status::Error);
    assert!(matches!(
        resolved_resp.error_code.as_deref(),
        Some(ErrorCode::Internal { .. })
    ));
    assert_eq!(
        core.kv_engine
            .get(0, 2, "inventory", b"sword", current_ms()),
        Some(b"steel".to_vec())
    );
}
