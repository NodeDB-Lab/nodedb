// SPDX-License-Identifier: BUSL-1.1

use super::*;
use crate::bridge::envelope::ErrorCode;

/// Each array size takes the shortest msgpack header that holds it.
#[test]
fn an_array_header_takes_the_shortest_form() {
    let header = |len: usize| {
        let mut out = Vec::new();
        write_array_header(&mut out, len).expect("in range");
        out
    };
    assert_eq!(header(15), vec![0x9f]);
    assert_eq!(header(16), vec![0xdc, 0, 16]);
    assert_eq!(header(65_535), vec![0xdc, 0xff, 0xff]);
    assert_eq!(header(65_536), vec![0xdd, 0, 1, 0, 0]);
    assert_eq!(
        header(u32::MAX as usize),
        vec![0xdd, 0xff, 0xff, 0xff, 0xff]
    );
}

/// A row count past `u32::MAX` refuses and never wraps to a small header.
#[test]
fn a_row_count_past_the_msgpack_limit_refuses() {
    let mut out = Vec::new();
    let refused = write_array_header(&mut out, u32::MAX as usize + 1);
    assert!(matches!(
        refused,
        Err(Error::DataPlane(ErrorCode::ProgramLimitExceeded { .. }))
    ));
    assert!(out.is_empty());
}

#[test]
fn encoded_rows_follow_their_header() {
    let rows = vec![vec![0x01], vec![0x02, 0x03]];
    assert_eq!(
        encode_row_array(&rows).expect("in range"),
        vec![0x92, 0x01, 0x02, 0x03]
    );
}

/// A grouped row writes its dim value typed as the dim: a Float64 dim
/// writes the float and a String dim the string, never a bit pattern or
/// a hash.
#[test]
fn a_grouped_row_writes_the_typed_dim_value() {
    use nodedb_physical::physical_plan::ArrayReducer;
    let partials = vec![
        ArrayAggPartial::from_single(ArrayAggGroupKey::Float64(101.5), 2.0),
        ArrayAggPartial::from_single(ArrayAggGroupKey::String("chrX".into()), 3.0),
        ArrayAggPartial::from_single(ArrayAggGroupKey::Int64(7), 4.0),
    ];
    let rows =
        finalize_agg_partials(&partials, &ArrayReducer::Sum, 0, false, false).expect("finalize");
    let bytes = zerompk::to_msgpack_vec(&rows).expect("encode rows");
    let json = nodedb_types::msgpack_to_json_string(&bytes).expect("rows to json");
    let rows: serde_json::Value = serde_json::from_str(&json).expect("parse json");
    assert_eq!(rows[0]["group"].as_f64(), Some(101.5));
    assert_eq!(rows[1]["group"].as_str(), Some("chrX"));
    assert_eq!(rows[2]["group"].as_i64(), Some(7));
    assert_eq!(rows[2]["result"].as_f64(), Some(4.0));
}

/// A timestamp group writes the naive instant a slice row writes for the
/// same dim, never the raw milliseconds.
#[test]
fn a_timestamp_group_writes_a_naive_instant() {
    use nodedb_physical::physical_plan::ArrayReducer;
    let ms = 1_768_435_200_000;
    let partials = vec![ArrayAggPartial::from_single(
        ArrayAggGroupKey::TimestampMs(ms),
        2.0,
    )];
    let rows =
        finalize_agg_partials(&partials, &ArrayReducer::Sum, 0, false, false).expect("finalize");
    let bytes = zerompk::to_msgpack_vec(&rows).expect("encode rows");
    let decoded = nodedb_types::json_msgpack::value_from_msgpack(&bytes).expect("decode");
    let nodedb_types::Value::Array(rows) = decoded else {
        panic!("rows are an array: {decoded:?}");
    };
    let nodedb_types::Value::Object(row) = &rows[0] else {
        panic!("row is a map: {:?}", rows[0]);
    };
    let want = nodedb_types::NdbDateTime::from_millis(ms).expect("in range");
    assert_eq!(
        row.get("group"),
        Some(&nodedb_types::Value::NaiveDateTime(want))
    );
}

/// An integer SUM finalizes as an exact integer, and one past `i64`
/// refuses with SQLSTATE 22003 as on a single node.
#[test]
fn an_integer_sum_is_exact_and_refuses_past_bigint() {
    use nodedb_physical::physical_plan::ArrayReducer;
    let big = (1i64 << 53) + 1;
    let mut exact = ArrayAggPartial::from_single_int(ArrayAggGroupKey::Scalar, big);
    exact.merge(&ArrayAggPartial::from_single_int(
        ArrayAggGroupKey::Scalar,
        0,
    ));
    let rows =
        finalize_agg_partials(&[exact], &ArrayReducer::Sum, -1, false, false).expect("finalize");
    assert!(matches!(rows[0].get("result"), Some(AggValue::Int(v)) if *v == big));

    let mut over = ArrayAggPartial::from_single_int(ArrayAggGroupKey::Scalar, i64::MAX);
    over.merge(&ArrayAggPartial::from_single_int(
        ArrayAggGroupKey::Scalar,
        1,
    ));
    assert!(matches!(
        finalize_agg_partials(&[over], &ArrayReducer::Sum, -1, false, false),
        Err(Error::NumericValueOutOfRange { .. })
    ));
}

/// Exact median, mode, variance and histogram finalize from merged shard
/// partials, and a distribution past its budget refuses with `54000`.
#[test]
fn new_reducers_finalize_from_merged_partials() {
    use nodedb_physical::physical_plan::ArrayReducer;
    use nodedb_types::array_agg::{IntRun, ValueDist};
    let dist = |runs: &[(i64, u64)]| ArrayAggPartial {
        count: runs.iter().map(|r| r.1).sum(),
        dist: ValueDist::Ints(
            runs.iter()
                .map(|&(value, count)| IntRun { value, count })
                .collect(),
        ),
        ..ArrayAggPartial::empty(ArrayAggGroupKey::Scalar)
    };
    let mut merged = dist(&[(1, 1), (4, 2)]);
    merged.merge(&dist(&[(2, 1), (4, 1)]));
    let result = |reducer: ArrayReducer, p: &ArrayAggPartial| {
        let rows = finalize_agg_partials(std::slice::from_ref(p), &reducer, -1, false, false)
            .expect("finalize");
        match rows[0].get("result") {
            Some(AggValue::Float(v)) => *v,
            Some(AggValue::Int(v)) => *v as f64,
            _ => f64::NAN,
        }
    };
    // Values 1, 2, 4, 4, 4.
    assert_eq!(result(ArrayReducer::Median, &merged), 4.0);
    assert_eq!(result(ArrayReducer::Mode, &merged), 4.0);
    assert_eq!(result(ArrayReducer::Percentile { p: 0.25 }, &merged), 2.0);

    let mut a = ArrayAggPartial {
        count: 2,
        welford_mean: 3.0,
        welford_m2: 2.0,
        ..ArrayAggPartial::empty(ArrayAggGroupKey::Scalar)
    };
    a.merge(&ArrayAggPartial {
        count: 2,
        welford_mean: 7.0,
        welford_m2: 2.0,
        ..ArrayAggPartial::empty(ArrayAggGroupKey::Scalar)
    });
    // Values 2, 4, 6, 8: population variance 5.
    assert!((result(ArrayReducer::VarPop, &a) - 5.0).abs() < 1e-9);

    let hist = ArrayAggPartial {
        count: 3,
        bins: vec![1, 2],
        ..ArrayAggPartial::empty(ArrayAggGroupKey::Int64(7))
    };
    let rows = finalize_agg_partials(
        &[hist],
        &ArrayReducer::Histogram {
            bins: 2,
            lo: 0.0,
            hi: 1.0,
        },
        0,
        false,
        false,
    )
    .expect("bins");
    assert_eq!(rows.len(), 2);
    assert!(matches!(rows[1].get("count"), Some(AggValue::Int(2))));
    assert!(matches!(rows[1].get("bin_lo"), Some(AggValue::Float(v)) if *v == 0.5));
    assert!(matches!(rows[1].get("group"), Some(AggValue::Int(7))));

    let over = ArrayAggPartial {
        count: 1,
        dist: ValueDist::OverBudget { distinct: 9 },
        ..ArrayAggPartial::empty(ArrayAggGroupKey::Scalar)
    };
    assert!(matches!(
        finalize_agg_partials(&[over], &ArrayReducer::Median, -1, false, false),
        Err(Error::DataPlane(ErrorCode::ProgramLimitExceeded { .. }))
    ));
}

/// A shard request that never went out answers `NoLeader` for that
/// shard: nothing ran, so the refusal is definite.
#[test]
fn an_unsent_shard_request_is_no_leader_for_its_vshard() {
    let unsent = ArrayCoordError::Shard(ShardFailure {
        vshard_id: 41,
        error: ClusterError::Transport {
            detail: "connect refused".into(),
        },
    });
    match coord_err(unsent) {
        Error::NoLeader { vshard_id } => assert_eq!(vshard_id.as_u32(), 41),
        other => panic!("expected NoLeader for vshard 41, got {other:?}"),
    }
}

/// Every other shard failure maps as `cluster_err` does.
#[test]
fn a_lost_shard_answer_stays_an_unknown_outcome() {
    let lost = ArrayCoordError::Shard(ShardFailure {
        vshard_id: 41,
        error: ClusterError::Unanswered {
            node_id: 2,
            detail: "stream reset".into(),
        },
    });
    assert!(matches!(coord_err(lost), Error::DeadlineExceeded { .. }));
}

/// A coordinator-side transport error names no shard, so it keeps its
/// `cluster_err` mapping.
#[test]
fn a_coordinator_error_maps_as_cluster_err() {
    let local = ArrayCoordError::Coordinator(ClusterError::Codec {
        detail: "encode".into(),
    });
    assert!(matches!(coord_err(local), Error::Internal { .. }));
}

/// A shard verdict that crossed the cluster keeps its code at the
/// coordinator, never `Internal`.
#[test]
fn a_shard_verdict_keeps_its_code() {
    let code = ErrorCode::Unsupported {
        detail: "not on this engine".into(),
    };
    let wire = nodedb_cluster::error::ClusterError::DataPlane {
        code: code.clone().into(),
    };
    match cluster_err(wire) {
        Error::DataPlane(rebuilt) => assert_eq!(rebuilt, code),
        other => panic!("expected the typed verdict, got {other:?}"),
    }
}

/// A shard that still refused after the reroute retry answers the
/// retryable leader class, never `Internal`.
#[test]
fn a_persistent_wrong_owner_is_a_leader_error() {
    let known = nodedb_cluster::error::ClusterError::WrongOwner {
        vshard_id: 7,
        expected_owner_node: Some(3),
    };
    assert!(matches!(
        cluster_err(known),
        Error::NotLeader { leader_node: 3, .. }
    ));
    let unknown = nodedb_cluster::error::ClusterError::WrongOwner {
        vshard_id: 7,
        expected_owner_node: None,
    };
    assert!(matches!(cluster_err(unknown), Error::NoLeader { .. }));
}

/// A vShard mid-migration has no serving owner, so the statement answers
/// the retryable no-leader class, never `Internal`.
#[test]
fn a_migrating_vshard_is_a_no_leader_error() {
    let wire = ClusterError::MigrationInProgress { vshard_id: 5 };
    match cluster_err(wire) {
        Error::NoLeader { vshard_id } => assert_eq!(vshard_id.as_u32(), 5),
        other => panic!("expected NoLeader, got {other:?}"),
    }
}

/// A typed terminal error is rebuilt, never flattened to `Internal`.
#[test]
fn a_typed_terminal_error_is_rebuilt() {
    let typed = nodedb_cluster::rpc_codec::TypedClusterError::DataPlane {
        code: ErrorCode::DivisionByZero.into(),
    };
    let wire = ClusterError::StreamTerminal {
        error: Box::new(typed),
        detail: "division by zero".into(),
    };
    match cluster_err(wire) {
        Error::DataPlane(code) => assert_eq!(code, ErrorCode::DivisionByZero),
        other => panic!("expected the typed verdict, got {other:?}"),
    }
}
