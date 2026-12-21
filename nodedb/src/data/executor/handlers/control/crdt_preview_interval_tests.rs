use loro::LoroValue;

use crate::bridge::envelope::{ErrorCode, Status};
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};

#[test]
fn an_existing_row_previews_as_it_is() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let source = nodedb_crdt::CrdtState::new(42).expect("source");
    source
        .upsert("docs", "one", &[("value", LoroValue::String("v1".into()))])
        .expect("write");
    let snapshot = source.export_snapshot().expect("snapshot");
    core.get_crdt_engine(task.request.database_id, task.request.tenant_id)
        .expect("engine")
        .import_snapshot_bytes("docs", &snapshot, &nodedb_crs::CrsContext::builtin_only())
        .expect("import");
    let response = core.execute_crdt_preview_apply(&task, "docs", "one", &[], true);
    assert_eq!(response.status, Status::Ok);
    let result: nodedb_types::CrdtPreviewResult =
        zerompk::from_msgpack(response.payload.as_bytes()).expect("preview result");
    assert_eq!(result.imported_ops, 0);
    assert_eq!(result.post_image_msgpack, result.pre_image_msgpack);
}

#[test]
fn a_missing_row_is_a_typed_refusal() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let response = core.execute_crdt_preview_apply(&task, "docs", "missing", &[], true);
    assert_eq!(response.status, Status::Error);
    assert!(
        matches!(
            response.error_code.as_deref(),
            Some(ErrorCode::RejectedConstraint { constraint, .. })
                if constraint == super::CRDT_INTERVAL_ONLY_ROW_MISSING
        ),
        "got {:?}",
        response.error_code
    );
}
