use super::*;
use crate::control::server::payload_merge::{encode_msgpack_array, extract_msgpack_elements};

/// One flat row, the plain msgpack map `{"k": value}` a shard emits.
/// `nodedb_types::Value` encodes as a tagged array, not a plain map, so
/// the bytes are written directly: fixmap of 1, fixstr "k", positive
/// fixint `value`.
fn row(value: u8) -> Vec<u8> {
    assert!(value < 0x80, "a positive fixint holds 0..=127");
    vec![0x81, 0xa1, b'k', value]
}

fn array_id() -> nodedb_array::types::ArrayId {
    nodedb_array::types::ArrayId::new(nodedb_types::TenantId::new(1), "grid")
}

fn slice_op() -> ClusterArrayOp {
    ClusterArrayOp::Slice {
        array_id: array_id(),
        slice_msgpack: Vec::new(),
        attr_projection: Vec::new(),
        limit: None,
        slice_tile_keys: Vec::new(),
        prefix_bits: 0,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        zone_msgpack: Vec::new(),
        physical: false,
    }
}

fn agg_op() -> ClusterArrayOp {
    ClusterArrayOp::Agg {
        array_id: array_id(),
        attr_idx: 0,
        reducer_msgpack: Vec::new(),
        group_by_dim: -1,
        slice_tile_keys: Vec::new(),
        prefix_bits: 0,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        region_msgpack: Vec::new(),
        physical: false,
    }
}

#[test]
fn a_slice_envelope_yields_its_rows() {
    let rows = vec![row(1), row(2)];
    let envelope = zerompk::to_msgpack_vec(&ArraySliceResponse {
        rows_msgpack: encode_msgpack_array(&rows),
        truncated_before_horizon: false,
    })
    .expect("encode slice envelope");
    let out = cluster_array_rows(&slice_op(), envelope).expect("slice rows");
    assert_eq!(extract_msgpack_elements(&out).expect("extract"), rows);
}

/// A named slice row whose attr is called `data` stays a whole row: the
/// rows reach the relational tail unflattened.
#[test]
fn an_attr_named_data_is_a_column_not_an_envelope() {
    // fixmap of 2: "x" => 1, "data" => 7.
    let named = vec![0x82, 0xa1, b'x', 1, 0xa4, b'd', b'a', b't', b'a', 7];
    let envelope = zerompk::to_msgpack_vec(&ArraySliceResponse {
        rows_msgpack: encode_msgpack_array(std::slice::from_ref(&named)),
        truncated_before_horizon: false,
    })
    .expect("encode slice envelope");
    let out = cluster_array_rows(&slice_op(), envelope).expect("slice rows");
    assert_eq!(
        extract_msgpack_elements(&out).expect("extract"),
        vec![named]
    );
}

#[tokio::test]
async fn a_truncated_slice_raises_the_horizon_notice() {
    use crate::control::server::shared::session::{conn_scope, statement_notice};
    conn_scope::scoped(async {
        let envelope = zerompk::to_msgpack_vec(&ArraySliceResponse {
            rows_msgpack: encode_msgpack_array(&[row(1)]),
            truncated_before_horizon: true,
        })
        .expect("encode slice envelope");
        cluster_array_rows(&slice_op(), envelope).expect("slice rows");
        assert_eq!(
            statement_notice::take(),
            vec![
                crate::control::server::response_shape::compose::array_slice::TRUNCATED_BEFORE_HORIZON_NOTICE
                    .to_string()
            ]
        );
    })
    .await;
}

#[test]
fn an_aggregate_payload_yields_its_rows() {
    let rows = vec![row(10), row(20), row(30)];
    let out = cluster_array_rows(&agg_op(), encode_msgpack_array(&rows)).expect("agg rows");
    assert_eq!(extract_msgpack_elements(&out).expect("extract"), rows);
}

#[test]
fn an_elementwise_payload_yields_its_rows() {
    let op = ClusterArrayOp::Elementwise {
        left: array_id(),
        right: array_id(),
        op: nodedb_physical::physical_plan::ArrayBinaryOp::Add,
        attr_idx: 0,
        prefix_bits: 0,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
    };
    let rows = vec![row(1), row(2)];
    let out = cluster_array_rows(&op, encode_msgpack_array(&rows)).expect("elementwise rows");
    assert_eq!(extract_msgpack_elements(&out).expect("extract"), rows);
}
