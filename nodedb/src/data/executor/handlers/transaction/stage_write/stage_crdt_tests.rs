use nodedb_physical::physical_plan::{CrdtDeleteTarget, CrdtOp, CrdtWriteVerb};
use nodedb_types::{DatabaseId, QualifiedCollection, StorageKey, Surrogate};

use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::doc_format;
use crate::data::executor::handlers::transaction::overlay::Staged;
use crate::data::executor::task::ExecutionTask;
use crate::types::{TenantId, TxnId};

#[test]
fn doc_delete_many_stages_bound_rows_and_skips_unbound_or_absent() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx): (CoreLoop, _, _) = make_core_with_dir(dir.path());
    let txn_id = TxnId::new(12);
    let mut request = make_default_task().request;
    request.txn_id = Some(txn_id);
    let task = ExecutionTask::new(request);
    let tid = task.request.tenant_id.as_u64();

    // Seed base rows n1 (7) and n2 (8).
    let body = doc_format::encode_to_msgpack(&serde_json::json!({"a": "v"}));
    let ord = core.bitemporal_ordinal();
    for s in [7u32, 8u32] {
        core.sparse
            .put(
                DatabaseId::DEFAULT.as_u64(),
                tid,
                "notes",
                &StorageKey::for_surrogate(Surrogate::new(s)),
                &body,
                ord,
            )
            .expect("seed base row");
    }

    // Also stage an in-txn upsert for n3 (9) via DocUpsert.
    let fields =
        nodedb_physical::physical_plan::encode_fields_body(&std::collections::HashMap::from([(
            "a".to_string(),
            nodedb_types::Value::String("staged".into()),
        )]))
        .expect("encode fields");
    let upsert = PhysicalPlan::Crdt(CrdtOp::DocUpsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "notes"),
        document_id: "n3".to_string(),
        fields,
        surrogate: Surrogate::new(9),
        partial: false,
        verb: CrdtWriteVerb::Insert,
        valid_time: Default::default(),
        returning: None,
        rls_filters: Vec::new(),
    });
    assert_eq!(
        core.execute_stage_write(&task, tid, &upsert).status,
        Status::Ok
    );

    let delete_many = PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "notes"),
        targets: vec![
            CrdtDeleteTarget {
                document_id: "n1".to_string(),
                surrogate: Some(Surrogate::new(7)),
            },
            CrdtDeleteTarget {
                document_id: "n3".to_string(),
                surrogate: Some(Surrogate::new(9)),
            },
            CrdtDeleteTarget {
                document_id: "absent".to_string(),
                surrogate: Some(Surrogate::new(10)),
            },
            CrdtDeleteTarget {
                document_id: "ghost".to_string(),
                surrogate: None,
            },
        ],
        returning: None,
        rls_filters: Vec::new(),
    });

    let resp = core.execute_stage_write(&task, tid, &delete_many);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    let payload =
        nodedb_types::json_from_msgpack(resp.payload.as_bytes()).expect("decode affected");
    assert_eq!(payload["affected"], 2);

    let coll_key = (
        task.request.database_id,
        TenantId::new(tid),
        "notes".to_string(),
    );
    let overlay = core.txn_overlays.get(&txn_id).expect("overlay");
    assert_eq!(
        overlay.get(&coll_key, 7).expect("get 7").as_deref(),
        Some(&Staged::Tombstone)
    );
    assert_eq!(
        overlay.get(&coll_key, 9).expect("get 9").as_deref(),
        Some(&Staged::Tombstone)
    );
    assert_eq!(overlay.get(&coll_key, 8).expect("get 8").as_deref(), None);
    assert_eq!(overlay.get(&coll_key, 10).expect("get 10").as_deref(), None);

    // Re-running in the same txn sees the tombstones and matches 0.
    let second = core.execute_stage_write(&task, tid, &delete_many);
    assert_eq!(second.status, Status::Ok, "{:?}", second.error_code);
    let payload2 =
        nodedb_types::json_from_msgpack(second.payload.as_bytes()).expect("decode affected");
    assert_eq!(payload2["affected"], 0);
}
