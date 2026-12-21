use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::write_note::tests::{make_core, make_default_task};
use nodedb_physical::physical_plan::StorageMode;
use nodedb_types::{Hlc, Surrogate};

fn run_kv_convert(core: &mut CoreLoop, task: &ExecutionTask) -> Response {
    core.convert_collection_versions(
        task,
        VersionConvert {
            tid: 1,
            collection: "docs",
            target_type: "kv",
            schema_json: "",
            source_format: SparseBodyFormat::Document,
            bitemporal: false,
            record: StorageConversionRecord {
                generation: 1,
                incarnation: Hlc::ZERO,
                target: StorageMode::Schemaless,
            },
        },
    )
}

#[test]
fn populated_collection_convert_to_kv_is_refused() {
    let (mut core, _req_tx, _resp_rx, _dir) = make_core();
    let task = make_default_task();
    let body = nodedb_types::json_to_msgpack(&serde_json::json!({ "id": "d1" })).expect("body");
    core.sparse
        .versioned_put(VersionedPut {
            database_id: task.request.database_id.as_u64(),
            tenant: 1,
            coll: "docs",
            doc_id: &StorageKey::for_surrogate(Surrogate::new(1)),
            sys_from: 1,
            valid_from_ms: 0,
            valid_until_ms: 0,
            body: &body,
        })
        .expect("seed row");

    let resp = run_kv_convert(&mut core, &task);
    assert_eq!(resp.status, Status::Error);
    assert!(matches!(
        resp.error_code.as_deref(),
        Some(ErrorCode::Unsupported { .. })
    ));
}

#[test]
fn empty_collection_convert_to_kv_succeeds() {
    let (mut core, _req_tx, _resp_rx, _dir) = make_core();
    let task = make_default_task();
    let resp = run_kv_convert(&mut core, &task);
    assert_eq!(resp.status, Status::Ok);
}
