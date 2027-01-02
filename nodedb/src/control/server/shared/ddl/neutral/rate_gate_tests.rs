// SPDX-License-Identifier: BUSL-1.1

use nodedb_types::error::sqlstate;

use super::*;
use crate::bridge::envelope::{Payload, Response, Status};
use crate::types::{Lsn, RequestId};

fn refusal(code: Option<ErrorCode>) -> Response {
    Response {
        request_id: RequestId::new(1),
        status: Status::Error,
        attempt: 1,
        partial: false,
        payload: Payload::empty(),
        watermark_lsn: Lsn::ZERO,
        error_code: code.map(Box::new),
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

/// A refused counter write keeps its SQLSTATE and code, with the function
/// name before the message.
#[test]
fn a_coded_refusal_keeps_its_sqlstate() {
    let refused = refusal(Some(ErrorCode::Unsupported {
        detail: "not on this engine".into(),
    }));
    let err = counter_write_payload("RATE_CHECK", Ok(refused))
        .expect_err("a refused counter write fails the call");
    assert_eq!(err.sqlstate, sqlstate::FEATURE_NOT_SUPPORTED, "{err:?}");
    assert_eq!(err.code, nodedb_types::error::ErrorCode::SQL_NOT_ENABLED);
    assert!(err.message.starts_with("RATE_CHECK: "), "{}", err.message);
}

/// A dispatch error keeps its own class too.
#[test]
fn a_dispatch_error_keeps_its_sqlstate() {
    let deadline = crate::Error::DeadlineExceeded {
        request_id: RequestId::new(1),
    };
    let err = counter_write_payload("RATE_RESET", Err(deadline))
        .expect_err("a failed dispatch fails the call");
    assert_eq!(err.sqlstate, sqlstate::QUERY_CANCELED.0, "{err:?}");
}

/// A refusal with no code has no class of its own.
#[test]
fn a_refusal_with_no_code_is_internal() {
    let err = counter_write_payload("RATE_RESET", Ok(refusal(None)))
        .expect_err("a refused counter write fails the call");
    assert_eq!(err.sqlstate, sqlstate::INTERNAL_ERROR, "{err:?}");
}

fn answer(payload: Vec<u8>) -> Response {
    Response {
        status: Status::Ok,
        payload: Payload::from_vec(payload),
        error_code: None,
        ..refusal(None)
    }
}

/// The msgpack map `{"ttl_ms": ttl}` a `GetTtl` read answers with. `ttl`
/// fits a msgpack fixint.
fn ttl_payload(ttl: i8) -> Vec<u8> {
    let mut bytes = vec![0x81, 0xa6];
    bytes.extend_from_slice(b"ttl_ms");
    bytes.push(ttl.to_ne_bytes()[0]);
    bytes
}

fn deadline() -> crate::Error {
    crate::Error::DeadlineExceeded {
        request_id: RequestId::new(1),
    }
}

fn not_found() -> Response {
    refusal(Some(ErrorCode::NotFound))
}

/// The TTL read propagates a dispatch error and a coded refusal with their
/// own class, instead of reading them as "no key".
#[test]
fn the_ttl_parse_propagates_errors() {
    let err = ttl_from("RATE_CHECK", Err(deadline())).expect_err("a failed read fails");
    assert_eq!(err.sqlstate, sqlstate::QUERY_CANCELED.0, "{err:?}");
    assert!(err.message.starts_with("RATE_CHECK: "), "{}", err.message);

    let refused = refusal(Some(ErrorCode::Unsupported {
        detail: "not on this engine".into(),
    }));
    let err = ttl_from("RATE_CHECK", Ok(refused)).expect_err("a refused read fails");
    assert_eq!(err.sqlstate, sqlstate::FEATURE_NOT_SUPPORTED, "{err:?}");
}

/// An absent key reads as absent, whether the read answers `-2` or a
/// `NotFound` verdict. A live key reads as present.
#[test]
fn the_ttl_parse_reads_absence_as_a_result() {
    assert_eq!(
        ttl_from("RATE_CHECK", Ok(answer(ttl_payload(-2)))).expect("read succeeds"),
        None
    );
    assert_eq!(
        ttl_from("RATE_CHECK", Ok(not_found())).expect("read succeeds"),
        None
    );
    assert_eq!(
        ttl_from("RATE_CHECK", Ok(answer(ttl_payload(30)))).expect("read succeeds"),
        Some(30)
    );
    assert_eq!(
        ttl_from("RATE_CHECK", Ok(answer(ttl_payload(-1)))).expect("read succeeds"),
        Some(-1)
    );
}

/// A TTL read that answers no `ttl_ms` is an internal error, never a guess.
#[test]
fn a_ttl_read_with_no_ttl_is_internal() {
    let err = ttl_from("RATE_CHECK", Ok(answer(Vec::new()))).expect_err("no ttl_ms fails");
    assert_eq!(err.sqlstate, sqlstate::INTERNAL_ERROR, "{err:?}");
}

/// The counter read propagates a dispatch error instead of reading it as
/// no usage.
#[test]
fn the_counter_read_propagates_errors() {
    let err = counter_from("_rate:g:k", Err(deadline())).expect_err("a failed read fails");
    assert_eq!(err.sqlstate, sqlstate::QUERY_CANCELED.0, "{err:?}");
    assert!(
        err.message.starts_with("RATE_REMAINING: "),
        "{}",
        err.message
    );
}

/// An absent counter reads as zero usage. A stored counter reads as its
/// decimal value.
#[test]
fn the_counter_read_reads_absence_as_zero() {
    assert_eq!(
        counter_from("_rate:g:k", Ok(answer(Vec::new()))).expect("read succeeds"),
        0
    );
    assert_eq!(
        counter_from("_rate:g:k", Ok(not_found())).expect("read succeeds"),
        0
    );
    assert_eq!(
        counter_from("_rate:g:k", Ok(answer(b"7".to_vec()))).expect("read succeeds"),
        7
    );
}

/// A counter that holds text other than a decimal is a stored value the
/// read cannot parse: `22P02`, never an internal error.
#[test]
fn a_non_decimal_counter_is_invalid_text() {
    let err = counter_from("_rate:g:k", Ok(answer(b"abc".to_vec())))
        .expect_err("a non-decimal counter fails the read");
    assert_eq!(
        err.sqlstate,
        sqlstate::INVALID_TEXT_REPRESENTATION,
        "{err:?}"
    );
    assert_eq!(
        err.code,
        nodedb_types::error::ErrorCode::INVALID_TEXT_REPRESENTATION
    );
}

/// The TTL read behind `retry after` propagates a dispatch error instead
/// of reading it as no time left.
#[test]
fn the_ttl_read_propagates_errors() {
    let err = remaining_ttl_ms("RATE_REMAINING", Err(deadline())).expect_err("a failed read fails");
    assert_eq!(err.sqlstate, sqlstate::QUERY_CANCELED.0, "{err:?}");
}

/// An absent key and a key with no expiry leave no time. A live key
/// leaves its TTL.
#[test]
fn the_ttl_read_reads_absence_as_zero() {
    assert_eq!(
        remaining_ttl_ms("RATE_REMAINING", Ok(not_found())).expect("read succeeds"),
        0
    );
    for (ttl, expected) in [(-2, 0), (-1, 0), (30, 30)] {
        let remaining = remaining_ttl_ms("RATE_REMAINING", Ok(answer(ttl_payload(ttl))))
            .expect("read succeeds");
        assert_eq!(remaining, expected, "ttl_ms {ttl}");
    }
}

#[test]
fn window_secs_to_ttl_ms_rejects_zero_and_millisecond_overflow() {
    let zero_err = window_secs_to_ttl_ms(0).expect_err("zero window_secs must fail");
    assert_eq!(zero_err.sqlstate, "42601", "{zero_err:?}");

    let max_ok = i64::MAX as u64 / 1000;
    assert_eq!(
        window_secs_to_ttl_ms(max_ok).expect("max valid window_secs"),
        max_ok * 1000
    );

    for overflow in [max_ok + 1, u64::MAX / 1000, u64::MAX / 1000 + 1, u64::MAX] {
        let overflow_err =
            window_secs_to_ttl_ms(overflow).expect_err("overflowing window_secs must fail");
        assert_eq!(overflow_err.sqlstate, "22003", "{overflow_err:?}");
        assert!(
            overflow_err.message.contains("overflows millisecond range"),
            "{}",
            overflow_err.message
        );
    }
}

/// `RATE_CHECK` arms its window inside the increment: the mode is
/// `OnCreate` with the full window, never a TTL the caller picked from an
/// earlier read.
#[test]
fn rate_check_arms_its_window_only_on_a_new_key() {
    let plan = rate_incr_plan("_rate:g:k", 1_000, nodedb_types::Surrogate::new(1));
    let (key, delta, ttl_ms, ttl_mode) = match plan {
        PhysicalPlan::Kv(KvOp::Incr {
            key,
            delta,
            ttl_ms,
            ttl_mode,
            ..
        }) => (key, delta, ttl_ms, ttl_mode),
        other => panic!("RATE_CHECK increments its counter: {other:?}"),
    };
    assert_eq!(key, b"_rate:g:k".to_vec());
    assert_eq!(delta, 1);
    assert_eq!(ttl_ms, 1_000);
    assert_eq!(
        ttl_mode,
        nodedb_physical::physical_plan::KvTtlMode::OnCreate
    );
}
