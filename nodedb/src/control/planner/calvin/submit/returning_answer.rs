// SPDX-License-Identifier: BUSL-1.1

//! The `RETURNING` answer of a completed Calvin statement, from every
//! participant that carries `RETURNING`.
//!
//! Each such participant answers in its `CompletionAck`, and this node's
//! sidecar holds the answer of each one it hosts a replica of. One
//! participant answers with its own rows. Several answer with their frozen
//! replies, and the statement answers the union of them in statement order,
//! as the per-task path appends each task's rows.

use std::collections::{BTreeMap, BTreeSet};

use super::local::synthetic_returning_response;
use crate::Error;
use crate::bridge::envelope::Response;
use crate::control::state::AckReturning;
use crate::control::wal_replication::types::CalvinFrozenReply;

/// The statement's `RETURNING` answer: `local`, the answers this node's
/// replicas deposited by vShard, and `reported`, every participant's acked
/// answer. `None` when no participant carries `RETURNING`.
///
/// A local answer stands for its own vShard's report, and the local
/// response path enforces the result limit on it. A reported answer past
/// the limit fails the statement with the error a local `RETURNING` over the
/// limit gives, unless a local answer of its vShard stands for it.
pub(super) fn returning_answer(
    mut local: BTreeMap<u32, Response>,
    reported: &[&AckReturning],
) -> crate::Result<Option<Response>> {
    if reported.len() <= 1 && local.len() <= 1 {
        return one_answer(local, reported.first().copied());
    }
    let mut replies = Vec::with_capacity(reported.len().max(local.len()));
    let mut base: Option<Response> = None;
    for report in reported {
        match report {
            AckReturning::Rows { rows } => replies.push(frozen_reply(rows)?),
            AckReturning::OverLimit {
                vshard,
                bytes,
                limit,
            } => {
                let response = local
                    .remove(vshard)
                    .ok_or_else(|| over_limit_error(*bytes, *limit))?;
                replies.push(frozen_reply(response.payload.as_bytes())?);
                base.get_or_insert(response);
            }
            AckReturning::Failed { detail } => return Err(failed(detail)),
        }
    }
    // A local answer of a vShard that reported rows holds the same bytes. One
    // whose vShard reported nothing still answers its rows.
    let reported_vshards: BTreeSet<u32> = replies.iter().map(|reply| reply.vshard).collect();
    for (vshard, response) in local {
        if !reported_vshards.contains(&vshard) {
            replies.push(frozen_reply(response.payload.as_bytes())?);
        }
        base.get_or_insert(response);
    }
    let Some(union) = CalvinFrozenReply::union(replies)? else {
        return Ok(None);
    };
    let payload = crate::bridge::envelope::Payload::from_vec(union.to_bytes()?);
    Ok(Some(match base {
        Some(response) => Response {
            payload,
            ..response
        },
        None => Response {
            payload,
            ..synthetic_returning_response(Vec::new())
        },
    }))
}

/// The answer of a statement with at most one `RETURNING` participant: its
/// local answer when this node hosts it, else its report. A report past the
/// limit is answered only by the local answer of its own vShard.
fn one_answer(
    local: BTreeMap<u32, Response>,
    reported: Option<&AckReturning>,
) -> crate::Result<Option<Response>> {
    if let Some((local_vshard, response)) = local.into_iter().next() {
        return match reported {
            Some(AckReturning::OverLimit {
                vshard,
                bytes,
                limit,
            }) if *vshard != local_vshard => Err(over_limit_error(*bytes, *limit)),
            _ => Ok(Some(response)),
        };
    }
    match reported {
        None => Ok(None),
        Some(AckReturning::Rows { rows }) => Ok(Some(synthetic_returning_response(rows.clone()))),
        Some(AckReturning::OverLimit { bytes, limit, .. }) => Err(over_limit_error(*bytes, *limit)),
        Some(AckReturning::Failed { detail }) => Err(failed(detail)),
    }
}

/// The frozen reply `bytes` encode. Only a participant that holds a
/// `RETURNING` contract answers one, and only those join a union.
fn frozen_reply(bytes: &[u8]) -> crate::Result<CalvinFrozenReply> {
    CalvinFrozenReply::from_bytes(bytes).map_err(|error| Error::Internal {
        detail: format!(
            "calvin RETURNING: several participants answer rows, and one answer is no frozen \
             reply: {error}"
        ),
    })
}

fn over_limit_error(bytes: u64, limit: u64) -> Error {
    Error::ExecutionLimitExceeded {
        detail: format!("query result exceeded max_query_result_bytes ({bytes} > {limit} bytes)"),
    }
}

fn failed(detail: &str) -> Error {
    Error::Internal {
        detail: format!("calvin RETURNING: {detail}"),
    }
}

#[cfg(test)]
#[path = "returning_answer_tests.rs"]
mod tests;
