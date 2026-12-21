// SPDX-License-Identifier: BUSL-1.1

//! The one merge rule every all-core gather applies to its per-core answers.
//!
//! Each core holds only the state its own vShards home to. A gather that
//! merges the cores that answered and skips a core that failed returns a
//! partial answer as a complete one. Every all-core gather therefore
//! classifies each core's response here and merges through
//! [`require_every_core`].

use crate::bridge::envelope::{Response, Status};

/// One core's answer: `Some` when the core answered, `None` when it refused
/// with `NotFound`, `Err` when it failed.
pub(crate) type CoreOutcome<T> = crate::Result<Option<T>>;

/// Classify one core's collected response.
///
/// - `NotFound` is `Ok(None)`: the core holds no slice of the target.
/// - An empty payload is `Ok(Some)`: the core answered with no rows.
/// - Every other error status is `Err` with the core's typed error.
pub(crate) fn classify_core_response(collected: crate::Result<Response>) -> CoreOutcome<Response> {
    let resp = collected?;
    if resp.status == Status::Error {
        crate::control::local_dispatch::reject_data_plane_error(&resp)?;
        return Ok(None);
    }
    Ok(Some(resp))
}

/// The vShards every core read, a `NotFound` refusal's included. A refusal
/// read its vShards with no matching row, and a transaction validates that
/// read on each of them.
pub(crate) fn reported_vshards<'a>(
    collected: impl IntoIterator<Item = &'a crate::Result<Response>>,
) -> crate::types::ReadShards {
    let mut shards = crate::types::ReadShards::new();
    for resp in collected.into_iter().flatten() {
        shards.merge(&resp.read_vshards);
    }
    shards
}

/// Require every core to answer, and return the answers in core order.
///
/// The first error in core order fails the whole gather. It crosses as the
/// core's own typed error, so its SQLSTATE class survives.
pub(crate) fn require_every_core<T>(
    outcomes: impl IntoIterator<Item = CoreOutcome<T>>,
) -> crate::Result<Vec<T>> {
    let mut answered = Vec::new();
    let mut first_vec_not_found: Option<crate::Error> = None;
    for outcome in outcomes {
        match outcome {
            Ok(Some(answer)) => answered.push(answer),
            Ok(None) => {}
            Err(err)
                if matches!(
                    err,
                    crate::Error::VectorIndexNotFound { .. }
                        | crate::Error::DataPlane(
                            crate::bridge::envelope::ErrorCode::VectorIndexNotFound { .. }
                        )
                ) =>
            {
                if first_vec_not_found.is_none() {
                    first_vec_not_found = Some(err);
                }
            }
            Err(err) => return Err(err),
        }
    }
    if answered.is_empty()
        && let Some(err) = first_vec_not_found
    {
        return Err(err);
    }
    Ok(answered)
}

#[cfg(test)]
#[path = "core_outcome_tests.rs"]
mod tests;
