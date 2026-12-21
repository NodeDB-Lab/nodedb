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
///
/// An interval-only delta changes nothing but the interval, so one that
/// names no bound is refused terminally too.
pub(super) fn admit_valid_time(
    delta_msg: &DeltaPushMsg,
    bitemporal: bool,
) -> Result<ValidTimeChange, DeltaDispatchOutcome> {
    if delta_msg.interval_only
        && delta_msg.valid_from_ms.is_none()
        && delta_msg.valid_until_ms.is_none()
    {
        let reason = format!(
            "the interval-only delta for {}/{} names no valid-time bound; name \
             {TS_VALID_FROM} or {TS_VALID_UNTIL}",
            delta_msg.collection, delta_msg.document_id
        );
        return Err(terminal_reject(
            delta_msg,
            reason.clone(),
            CompensationHint::Custom {
                constraint: CompensationHint::INTERVAL_ONLY.into(),
                detail: reason,
            },
        ));
    }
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
#[path = "valid_time_tests.rs"]
mod tests;
