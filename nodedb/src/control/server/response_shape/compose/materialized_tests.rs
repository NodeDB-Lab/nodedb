use std::sync::Arc;

use crate::wal::WalManager;
use nodedb_types::CrdtPreviewResult;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::response_shape::types::describe_plan;
use crate::control::state::SharedState;
use nodedb_types::{DatabaseId, TenantId};

fn preview_plan() -> PhysicalPlan {
    PhysicalPlan::Crdt(nodedb_physical::physical_plan::CrdtOp::PreviewApply {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "tasks"),
        document_id: "task-1".to_string(),
        delta: vec![0x92, 0x01],
        interval_only: false,
    })
}

fn preview_payload() -> (CrdtPreviewResult, Vec<u8>) {
    let result = CrdtPreviewResult {
        post_image_msgpack: vec![0xc0],
        pre_image_msgpack: vec![0xc0],
        imported_ops: 17,
        trimmed_ops: 0,
        frontier_digest: [0x5a; 32],
    };
    let payload = zerompk::to_msgpack_vec(&result).expect("preview result serializes");
    (result, payload)
}

/// Build the minimum real shared state needed by the materialized entry
/// point. Execution plans return before consulting it, which is exactly
/// the property this test protects.
fn shared_state() -> Arc<SharedState> {
    let directory = tempfile::tempdir().expect("temporary WAL directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("response-shape.wal"))
            .expect("test WAL"),
    );
    let (dispatcher, _) = Dispatcher::new(1, 1);
    SharedState::new(dispatcher, wal).expect("test shared state")
}

#[tokio::test]
async fn crdt_preview_is_byte_preserving_through_both_shaping_entry_points() {
    let plan = preview_plan();
    let kind = describe_plan(&plan);
    assert!(matches!(kind, PlanKind::Execution));
    let (expected, payload) = preview_payload();
    let original_payload = payload.clone();

    let state = shared_state();
    let materialized = shape_response_materialized(MaterializedShapeRequest {
        payload: &payload,
        found: !payload.is_empty(),
        plan: &plan,
        plan_kind: kind,
        projection: None,
        state: &state,
        database_id: DatabaseId::new(1),
        tenant_id: TenantId::new(1),
        redaction: None,
        sequences: None,
    })
    .await
    .expect("execution plan passthrough");
    assert!(matches!(materialized, ShapeOutcome::Passthrough));
    assert_eq!(
        payload, original_payload,
        "materialized path must not rewrite bytes"
    );
    assert_eq!(
        zerompk::from_msgpack::<CrdtPreviewResult>(&payload)
            .expect("materialized passthrough remains decodable"),
        expected
    );

    let no_plan = shape_payload_no_plan(
        &payload,
        kind,
        RowContext::Flat,
        None,
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    );
    assert!(matches!(no_plan, Ok(ShapeOutcome::Passthrough)));
    assert_eq!(
        payload, original_payload,
        "no-plan path must not rewrite bytes"
    );
    assert_eq!(
        zerompk::from_msgpack::<CrdtPreviewResult>(&payload)
            .expect("no-plan passthrough remains decodable"),
        expected
    );
}

/// A msgpack `bin` cell reaches the shaped row as `Value::Bytes`; its
/// text form is decided at the protocol edge.
#[test]
fn a_byte_cell_shapes_as_bytes() {
    let mut row = std::collections::HashMap::new();
    row.insert(
        "blob".to_string(),
        nodedb_types::Value::Bytes(vec![0, 255, 7]),
    );
    let payload = nodedb_types::value_to_msgpack(&nodedb_types::Value::Array(vec![
        nodedb_types::Value::Object(row),
    ]))
    .expect("encode");

    let ShapeOutcome::Rows(shaped) = shape_payload_no_plan(
        &payload,
        PlanKind::MultiRow,
        RowContext::Flat,
        None,
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape") else {
        panic!("multi-row plan must yield rows");
    };
    assert_eq!(
        shaped.rows[0]["blob"],
        nodedb_types::Value::Bytes(vec![0, 255, 7])
    );
}

#[test]
fn empty_point_get_preserves_projected_column_headers() {
    use crate::control::server::response_shape::schema::{OutputColumn, OutputSchema};
    use crate::control::server::response_shape::types::DdlColType;

    let projection = OutputSchema {
        columns: vec![
            OutputColumn {
                lookup_key: "id".to_string(),
                display_name: "id".to_string(),
                ty: DdlColType::Text,
            },
            OutputColumn {
                lookup_key: "amount".to_string(),
                display_name: "amount".to_string(),
                ty: DdlColType::Int8,
            },
        ],
        is_star: false,
        star: Default::default(),
        declared_key: None,
        cp_computed: Vec::new(),
    };

    let ShapeOutcome::Rows(shaped) = shape_payload_no_plan(
        &[],
        PlanKind::SingleDocument,
        RowContext::Flat,
        Some(&projection),
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("empty point get shapes") else {
        panic!("empty point get must yield Rows");
    };
    assert_eq!(shaped.columns, vec!["id".to_string(), "amount".to_string()]);
    assert_eq!(
        shaped.column_types,
        vec![DdlColType::Text, DdlColType::Int8]
    );
    assert!(shaped.rows.is_empty());
}
