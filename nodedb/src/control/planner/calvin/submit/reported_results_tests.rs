use super::*;
use crate::control::state::{AckReturning, CalvinAckResult};
use crate::engine::timeseries::install_counts::{TsInstallCount, TsInstallCounts};

fn counts(collection: &str, accepted: u64, rejected: u64) -> Vec<u8> {
    TsInstallCounts::new(vec![TsInstallCount {
        collection: collection.into(),
        accepted,
        rejected,
    }])
    .to_bytes()
    .expect("encode install counts")
}

fn ack(counts: Vec<u8>, returning: Option<AckReturning>) -> Vec<u8> {
    CalvinAckResult {
        counts,
        returning,
        reply: None,
    }
    .to_bytes()
    .expect("encode ack result")
}

/// A sidecar entry that holds the plain answer `response`.
fn plain(response: Response) -> Option<CalvinApplyResult> {
    Some(CalvinApplyResult {
        plain: Some(response),
        ..CalvinApplyResult::default()
    })
}

/// A sidecar entry that holds one participant's `RETURNING` answer.
fn returning(response: Response) -> Option<CalvinApplyResult> {
    Some(CalvinApplyResult {
        returning: std::collections::BTreeMap::from([(0, response)]),
        ..CalvinApplyResult::default()
    })
}

fn replied(affected: usize) -> Vec<u8> {
    let payload = crate::data::executor::response_codec::encode_count("affected", affected)
        .expect("encode count");
    CalvinAckResult {
        counts: Vec::new(),
        returning: None,
        reply: Some(crate::control::state::AckReply::Payload { payload }),
    }
    .to_bytes()
    .expect("encode ack result")
}

/// A Calvin write whose coordinator hosts no participant vShard answers
/// with the affected count its primary participant reported in its ack.
/// The acks hold every participant's slice, so they stand over the one
/// slice a local deposit knows.
#[test]
fn a_coordinator_with_no_participant_answers_the_reported_count() {
    use crate::control::server::shared::sql::staging_predicates::extract_affected_count;
    let answer = with_reported_results(
        None,
        &[ack(Vec::new(), None), replied(3)],
        ReplyFold::SumSlices,
    )
    .expect("a report")
    .expect("an answer");
    assert_eq!(extract_affected_count(answer.payload.as_bytes()), Some(3));

    let local_payload =
        crate::data::executor::response_codec::encode_count("affected", 5).expect("encode count");
    let local = synthetic_returning_response(local_payload);
    let answer = with_reported_results(plain(local), &[replied(3)], ReplyFold::SumSlices)
        .expect("a report")
        .expect("an answer");
    assert_eq!(extract_affected_count(answer.payload.as_bytes()), Some(3));
}

/// Each participant's slice answers its own count, so the statement's
/// count is their sum. A slice that matched no row adds nothing.
#[test]
fn plain_answers_of_several_participants_add_up() {
    use crate::control::server::shared::sql::staging_predicates::extract_affected_count;
    let local = synthetic_returning_response(
        crate::data::executor::response_codec::encode_count("affected", 1).expect("encode count"),
    );
    let answer = with_reported_results(
        plain(local),
        &[replied(1), replied(0), replied(2)],
        ReplyFold::SumSlices,
    )
    .expect("a report")
    .expect("an answer");
    assert_eq!(extract_affected_count(answer.payload.as_bytes()), Some(3));

    let answer = with_reported_results(None, &[replied(0), replied(4)], ReplyFold::SumSlices)
        .expect("a report")
        .expect("an answer");
    assert_eq!(extract_affected_count(answer.payload.as_bytes()), Some(4));
}

/// A report that does not decode leaves the count unknown, so it fails the
/// statement instead of answering a smaller count.
#[test]
fn an_unreadable_report_fails_the_statement() {
    let unreadable = crate::control::state::UNREADABLE_ACK_REPORT.to_vec();
    assert!(with_reported_results(None, &[replied(1), unreadable], ReplyFold::SumSlices).is_err());
}

/// A plain slice's count joins a timeseries slice's install counts, and
/// `accepted` stays the rows the installs stored.
#[test]
fn a_plain_slice_beside_a_timeseries_install_adds_its_count() {
    use crate::control::server::shared::sql::staging_predicates::extract_affected_count;
    let answer = with_reported_results(
        None,
        &[counted("cpu", 2, 1), replied(3)],
        ReplyFold::SumSlices,
    )
    .expect("a report")
    .expect("an answer");
    assert_eq!(extract_affected_count(answer.payload.as_bytes()), Some(5));
    let reported = decoded(&answer);
    assert_eq!((reported.accepted, reported.rejected), (2, 1));
}

/// An install that failed to render its answer fails the statement, even
/// beside a local deposit.
#[test]
fn a_failed_answer_fails_the_statement() {
    let failed = CalvinAckResult {
        counts: Vec::new(),
        returning: None,
        reply: Some(crate::control::state::AckReply::Failed {
            detail: "render".to_owned(),
        }),
    }
    .to_bytes()
    .expect("encode ack result");
    let local = synthetic_returning_response(
        crate::data::executor::response_codec::encode_count("affected", 1).expect("encode count"),
    );
    assert!(
        with_reported_results(plain(local), &[replied(1), failed], ReplyFold::SumSlices).is_err()
    );
}

/// An edge write with no write of its own sums every home's owned
/// count, whatever a local home deposited: each edge counts once, at
/// its owner.
#[test]
fn an_edge_only_write_sums_its_homes_owned_counts() {
    use crate::control::server::shared::sql::staging_predicates::extract_affected_count;
    let local = synthetic_returning_response(
        crate::data::executor::response_codec::encode_count("affected", 2).expect("encode count"),
    );
    let answer = with_reported_results(
        plain(local),
        &[replied(2), replied(0), replied(5)],
        ReplyFold::SumOwnedEdges,
    )
    .expect("a report")
    .expect("an answer");
    assert_eq!(extract_affected_count(answer.payload.as_bytes()), Some(7));
}

fn counted(collection: &str, accepted: u64, rejected: u64) -> Vec<u8> {
    ack(counts(collection, accepted, rejected), None)
}

fn decoded(response: &Response) -> TsInstallCounts {
    TsInstallCounts::from_payload(response.payload.as_bytes()).expect("install counts")
}

/// With one replica per vShard, the coordinator's node hosts no replica of
/// either participant, so its sidecar holds nothing. The counts both
/// participants' acks carried still reach the statement.
#[test]
fn remote_participants_report_their_counts_through_their_acks() {
    let answer = with_reported_results(
        None,
        &[counted("cpu", 2, 1), counted("mem", 1, 3)],
        ReplyFold::SumSlices,
    )
    .expect("a report")
    .expect("an answer");
    let reported = decoded(&answer);
    assert_eq!((reported.accepted, reported.rejected), (3, 4));
    assert_eq!(reported.by_collection().get("mem"), Some(&(1, 3)));
}

/// A count that does not decode fails the statement wherever its report
/// stands: a dropped one makes the statement's count too small.
#[test]
fn an_undecodable_count_fails_in_every_report_order() {
    let corrupt = || ack(vec![0xc1], None);
    let good = || counted("cpu", 2, 1);
    for reports in [
        vec![corrupt()],
        vec![corrupt(), good()],
        vec![good(), corrupt()],
    ] {
        assert!(with_reported_results(None, &reports, ReplyFold::SumSlices).is_err());
    }
}

/// A local participant's sidecar answer takes every participant's
/// counts. A `RETURNING` answer keeps its rows. A write whose acks carry
/// no counts keeps its answer, or has none.
#[test]
fn acked_counts_replace_a_plain_answer_and_keep_rows() {
    let local = synthetic_returning_response(counts("cpu", 2, 0));
    let answer = with_reported_results(
        plain(local),
        &[counted("cpu", 2, 0), counted("mem", 0, 2)],
        ReplyFold::SumSlices,
    )
    .expect("a report")
    .expect("an answer");
    assert_eq!(decoded(&answer).rejected, 2);

    let rows = synthetic_returning_response(vec![0x90]);
    let reported = ack(
        counts("cpu", 1, 1),
        Some(AckReturning::Rows { rows: vec![0x90] }),
    );
    let answer = with_reported_results(returning(rows), &[reported], ReplyFold::SumSlices)
        .expect("a report")
        .expect("an answer");
    assert_eq!(answer.payload.as_bytes(), &[0x90]);

    assert!(
        with_reported_results(None, &[], ReplyFold::SumSlices)
            .expect("a report")
            .is_none()
    );
}

/// A participant on another node answers a `RETURNING` statement with
/// the rows its ack carried, next to a plain participant's counts.
#[test]
fn remote_rows_answer_the_statement() {
    let rows = vec![0x91, 0x01];
    let answer = with_reported_results(
        plain(synthetic_returning_response(Vec::new())),
        &[
            ack(
                counts("cpu", 1, 1),
                Some(AckReturning::Rows { rows: rows.clone() }),
            ),
            counted("mem", 2, 0),
        ],
        ReplyFold::SumSlices,
    )
    .expect("a report")
    .expect("an answer");
    assert_eq!(answer.payload.as_bytes(), rows.as_slice());
}

/// Remote rows past the limit fail the statement with the error a local
/// `RETURNING` over the limit gives. Two participants whose rows are no
/// frozen replies cannot form a union.
#[test]
fn remote_rows_past_the_limit_or_unfrozen_rows_of_two_participants_fail() {
    let over = ack(
        Vec::new(),
        Some(AckReturning::OverLimit {
            vshard: 0,
            bytes: 64,
            limit: 16,
        }),
    );
    match with_reported_results(None, &[over], ReplyFold::SumSlices) {
        Err(Error::ExecutionLimitExceeded { detail }) => assert_eq!(
            detail,
            "query result exceeded max_query_result_bytes (64 > 16 bytes)"
        ),
        other => panic!("expected the result limit error, got {other:?}"),
    }

    let one = ack(Vec::new(), Some(AckReturning::Rows { rows: vec![0x90] }));
    match with_reported_results(None, &[one.clone(), one], ReplyFold::SumSlices) {
        Err(Error::Internal { detail }) => {
            assert!(detail.contains("no frozen reply"), "{detail}")
        }
        other => panic!("expected the union error, got {other:?}"),
    }
}

/// Coarsening turns `EngineKeySet::Edge` into `EngineKeySet::Collection`,
/// so `ReplyFold::of_prepared` must decide from the plans or the multi-part
/// manifest rather than scanning `write_set` for `EngineKeySet::Edge`.
#[test]
fn of_prepared_returns_sum_owned_edges_after_edge_coarsening() {
    use nodedb_cluster::calvin::types::{
        EngineKeySet, MultiPartPlans, PartStreamId, ReadWriteSet, SortedVec, VShardParts,
        VersionedReadSet,
    };
    use nodedb_physical::physical_plan::{BatchEdge, DocumentOp, GraphOp};
    use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate, TenantId};

    let mut tx_class = TxClass::new_single_vshard(
        ReadWriteSet::new(Vec::new()),
        ReadWriteSet::new(vec![EngineKeySet::Collection {
            collection: "g".to_owned(),
            vshards: SortedVec::new(vec![1, 2]),
        }]),
        Vec::new(),
        TenantId::new(1),
        None,
        VersionedReadSet::default(),
    )
    .expect("tx class");

    let edge_plan = PhysicalPlan::Graph(GraphOp::EdgePutBatch {
        edges: vec![BatchEdge {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "g"),
            src_id: "a".to_owned(),
            label: "L".to_owned(),
            dst_id: "b".to_owned(),
            edge_id: String::new(),
            src_surrogate: Surrogate::new(1),
            dst_surrogate: Surrogate::new(2),
            valid_from_ms: None,
            valid_until_ms: None,
            properties: Vec::new(),
            precondition: nodedb_physical::physical_plan::EdgePrecondition::Unconditional,
        }],
    });
    assert_eq!(
        ReplyFold::of_prepared(&tx_class, std::slice::from_ref(&edge_plan)),
        ReplyFold::SumOwnedEdges
    );

    let user_plan = PhysicalPlan::Document(DocumentOp::Truncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        restart_identity: false,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
    });
    assert_eq!(
        ReplyFold::of_prepared(&tx_class, &[edge_plan, user_plan]),
        ReplyFold::SumSlices
    );

    let manifest = |edge_write, user_write| MultiPartPlans {
        stream: PartStreamId { node: 1, seq: 1 },
        part_count: 1,
        total_tasks: 1,
        user_write,
        client_write: true,
        edge_write,
        per_vshard: vec![VShardParts {
            vshard: 1,
            parts: 1,
        }],
    };

    tx_class.multi_part = Some(manifest(true, false));
    assert_eq!(
        ReplyFold::of_prepared(&tx_class, &[]),
        ReplyFold::SumOwnedEdges
    );

    tx_class.multi_part = Some(manifest(true, true));
    assert_eq!(ReplyFold::of_prepared(&tx_class, &[]), ReplyFold::SumSlices);

    tx_class.multi_part = Some(manifest(false, false));
    assert_eq!(ReplyFold::of_prepared(&tx_class, &[]), ReplyFold::SumSlices);

    tx_class.set_answer_counts_only();
    assert_eq!(
        ReplyFold::of_prepared(&tx_class, &[]),
        ReplyFold::InstallCounts
    );
    let over = CalvinAckResult {
        returning: Some(AckReturning::OverLimit {
            vshard: 0,
            bytes: 64,
            limit: 16,
        }),
        ..CalvinAckResult::default()
    }
    .to_bytes_or_failed();
    assert!(
        with_reported_results(None, &[over], ReplyFold::InstallCounts)
            .expect("commit flush ignores over-limit returning")
            .is_none()
    );
}
