// SPDX-License-Identifier: BUSL-1.1

//! Admit the valid interval a delta's envelope names.

use nodedb_physical::physical_plan::ValidTimeChange;
use nodedb_sql::valid_time::ValidTimeWriteError;
use nodedb_types::columnar::schema::{TS_VALID_FROM, TS_VALID_UNTIL};

use super::super::super::wire::{CompensationHint, DeltaPushMsg};
use super::apply::DeltaDispatchOutcome;
use super::refusal::terminal_reject;

/// The valid-time change every row version `delta_msg` writes takes.
///
/// `bitemporal` is the target collection's catalog flag. An interval that
/// breaks the INSERT rule, or one sent to a collection without valid time,
/// is refused terminally. The reject names the envelope bound at fault.
pub(super) fn admit_valid_time(
    delta_msg: &DeltaPushMsg,
    bitemporal: bool,
) -> Result<ValidTimeChange, DeltaDispatchOutcome> {
    crate::control::crdt_admission::delta_valid_time(
        &delta_msg.collection,
        bitemporal,
        delta_msg.valid_from_ms,
        delta_msg.valid_until_ms,
    )
    .map_err(|fault| {
        let field = refused_bound(&fault);
        let reason = fault.to_string();
        terminal_reject(
            delta_msg,
            reason.clone(),
            CompensationHint::SchemaViolation {
                field: field.to_string(),
                reason,
            },
        )
    })
}

/// The bound `fault` refuses: the end for an interval that needs a start
/// or holds no instant, the start otherwise.
fn refused_bound(fault: &ValidTimeWriteError) -> &'static str {
    match fault {
        ValidTimeWriteError::UntilWithoutFrom { .. }
        | ValidTimeWriteError::EmptyInterval { .. }
        | ValidTimeWriteError::ClauseUntilWithoutFrom { .. }
        | ValidTimeWriteError::ClauseEmptyInterval { .. } => TS_VALID_UNTIL,
        ValidTimeWriteError::SystemColumn { .. }
        | ValidTimeWriteError::NotBitemporal { .. }
        | ValidTimeWriteError::NotATime { .. }
        | ValidTimeWriteError::BadTimeString { .. }
        | ValidTimeWriteError::UnsupportedTarget { .. }
        | ValidTimeWriteError::IntervalCountMismatch { .. }
        | ValidTimeWriteError::TemporalClause { .. }
        | ValidTimeWriteError::ClauseNotATime { .. }
        | ValidTimeWriteError::ClauseBadTimeString { .. } => TS_VALID_FROM,
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::super::wire::{DeltaRejectMsg, SyncMessageType};
    use super::*;

    fn delta(valid_from_ms: Option<i64>, valid_until_ms: Option<i64>) -> DeltaPushMsg {
        DeltaPushMsg {
            collection: "notes".into(),
            document_id: "n1".into(),
            delta: Vec::new(),
            peer_id: 1,
            mutation_id: 9,
            checksum: 0,
            valid_from_ms,
            valid_until_ms,
            device_sent_ms: 0,
            producer_id: 1,
            epoch: 1,
            seq: 1,
            device_id: 0,
            delta_signature: [0u8; 32],
            collection_incarnation: nodedb_types::Hlc::new(1_000, 0),
        }
    }

    fn rejected_field(outcome: DeltaDispatchOutcome) -> String {
        let frame = outcome.frame.expect("a refusal answers with a frame");
        assert_eq!(frame.msg_type, SyncMessageType::DeltaReject);
        let reject: DeltaRejectMsg = frame.decode_body().expect("decode the reject");
        match reject.compensation {
            Some(CompensationHint::SchemaViolation { field, .. }) => field,
            other => panic!("expected a schema violation, got {other:?}"),
        }
    }

    #[test]
    fn an_interval_lands_on_a_bitemporal_collection() {
        let change = admit_valid_time(&delta(Some(100), Some(200)), true)
            .unwrap_or_else(|_| panic!("a valid interval is admitted"));
        assert_eq!(change.from_ms, Some(100));
        assert_eq!(change.until_ms, Some(200));
    }

    #[test]
    fn an_invalid_interval_is_a_typed_reject() {
        let Err(empty) = admit_valid_time(&delta(Some(200), Some(200)), true) else {
            panic!("an empty interval is refused");
        };
        assert_eq!(rejected_field(empty), TS_VALID_UNTIL);
        let Err(until_alone) = admit_valid_time(&delta(None, Some(200)), true) else {
            panic!("an end without a start is refused");
        };
        assert_eq!(rejected_field(until_alone), TS_VALID_UNTIL);
        let Err(plain) = admit_valid_time(&delta(Some(100), Some(200)), false) else {
            panic!("a collection without valid time refuses an interval");
        };
        assert_eq!(rejected_field(plain), TS_VALID_FROM);
    }
}
