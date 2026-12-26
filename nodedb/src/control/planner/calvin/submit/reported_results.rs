// SPDX-License-Identifier: BUSL-1.1

//! The statement's answer from a completed Calvin transaction: the local
//! participants' deposits and every participant's completion report.

use nodedb_cluster::calvin::types::TxClass;

use super::local::synthetic_returning_response;
use crate::Error;
use crate::bridge::envelope::{PhysicalPlan, Response};
use crate::control::server::shared::sql::staging_predicates::extract_affected_count;
use crate::control::state::CalvinApplyResult;

/// The applied answer the coordinator hands back, from what every
/// participant's `CompletionAck` reported.
///
/// The sidecar holds the applies of the participants this node hosts
/// replicas of. The acks reach this node from every participant:
/// - their timeseries install counts replace the sidecar's plain answer,
///   and stand alone when no local participant deposited one. A plain slice's
///   count joins them;
/// - every `RETURNING` participant's rows answer the statement, a local
///   deposit in place of its participant's report. Several participants
///   answer the union of their frozen replies, in statement order (see
///   `super::returning_answer`);
/// - every primary-write participant's plain answer holds the affected count of
///   its own slice. The sum of them answers the statement, in place of the one
///   slice a local deposit knows.
///
/// So a coordinator that hosts none of the participants answers with the
/// same result as one that hosts them all.
///
/// Under [`ReplyFold::SumOwnedEdges`] the answer is the sum of every home's
/// owned-edge count instead.
pub(crate) fn with_reported_results(
    applied: Option<CalvinApplyResult>,
    ack_results: &[Vec<u8>],
    fold: ReplyFold,
) -> crate::Result<Option<Response>> {
    use crate::control::state::{AckReply, AckReturning, CalvinAckResult};
    use crate::engine::timeseries::install_counts::{
        TsInstallCounts, add_plain_count, merge_count_payloads,
    };
    if fold == ReplyFold::InstallCounts {
        let local_plain = applied.and_then(|res| res.plain);
        return Ok(super::commit_answer::install_counts(
            local_plain,
            ack_results,
        ));
    }
    let CalvinApplyResult {
        plain: local_plain,
        returning: local_rows,
    } = applied.unwrap_or_default();
    // An installed txn whose reply failed to render deposits it as an error
    // for the statement.
    for response in local_plain.iter().chain(local_rows.values()) {
        crate::control::local_dispatch::reject_data_plane_error(response)?;
    }
    let mut reports: Vec<CalvinAckResult> = Vec::with_capacity(ack_results.len());
    for bytes in ack_results.iter().filter(|bytes| !bytes.is_empty()) {
        // A participant's count that does not read leaves the statement's
        // count unknown, so it is never a smaller number.
        reports.push(
            CalvinAckResult::from_bytes(bytes).ok_or_else(|| Error::Internal {
                detail: format!(
                    "a Calvin participant's completion report of {} bytes does not decode, so \
                     the statement's count is unknown; read the rows to see what it wrote",
                    bytes.len()
                ),
            })?,
        );
    }
    if fold == ReplyFold::SumOwnedEdges {
        return sum_owned_edges(&reports);
    }
    let plain = summed_replies(&reports)?;
    let counts = reports
        .iter()
        .filter(|report| !report.counts.is_empty())
        .try_fold(None::<Vec<u8>>, |held, report| {
            // The merge takes bytes that do not decode as no counts, so each
            // report is checked first.
            let merged = TsInstallCounts::from_payload(&report.counts).and_then(|_| {
                merge_count_payloads(held.as_deref().unwrap_or_default(), &report.counts)
            });
            merged.map(Some).ok_or_else(|| Error::Internal {
                detail: "a Calvin participant's timeseries install counts did not decode or \
                         merge; read the rows to see what it wrote"
                    .to_owned(),
            })
        })?;
    // A plain slice beside a timeseries install adds its count to the install's.
    let counts = match (counts, plain.as_deref().and_then(extract_affected_count)) {
        (Some(counts), Some(affected)) => {
            Some(add_plain_count(&counts, affected).ok_or_else(|| {
                Error::Internal {
                    detail: "a Calvin transaction's install counts did not encode with its plain \
                         count; read the rows to see what it wrote"
                        .to_owned(),
                }
            })?)
        }
        (counts, _) => counts,
    };
    let reported: Vec<&AckReturning> = reports
        .iter()
        .filter_map(|report| report.returning.as_ref())
        .collect();
    let rows = super::returning_answer::returning_answer(local_rows, &reported)?;
    Ok(match (local_plain, rows, counts) {
        (_, Some(rows), _) => Some(rows),
        (Some(response), None, Some(counts)) => Some(Response {
            payload: crate::bridge::envelope::Payload::from_vec(counts),
            ..response
        }),
        (Some(response), None, None) => Some(match plain {
            Some(payload) => Response {
                payload: crate::bridge::envelope::Payload::from_vec(payload),
                ..response
            },
            None => response,
        }),
        (None, None, Some(counts)) => Some(synthetic_returning_response(counts)),
        (None, None, None) => plain
            .or_else(|| {
                reports.iter().find_map(|report| match &report.reply {
                    Some(AckReply::Payload { payload }) => Some(payload.clone()),
                    Some(AckReply::Failed { .. }) | None => None,
                })
            })
            .map(synthetic_returning_response),
    })
}

/// The sum of the plain answers `reports` hold, in participant order. Each
/// participant's answer is the one its redo entry fixed, so every coordinator
/// reads the same counts. `None` when no answer carries a count. An install
/// that stored its writes and failed to render its answer fails the statement.
fn summed_replies(
    reports: &[crate::control::state::CalvinAckResult],
) -> crate::Result<Option<Vec<u8>>> {
    use crate::control::server::shared::sql::affected_payload::merge_affected_payloads;
    use crate::control::state::AckReply;
    let mut total: Option<Vec<u8>> = None;
    for report in reports {
        match &report.reply {
            Some(AckReply::Failed { detail }) => {
                return Err(Error::Internal {
                    detail: format!("calvin reply: {detail}"),
                });
            }
            Some(AckReply::Payload { payload }) if extract_affected_count(payload).is_some() => {
                total = Some(match total {
                    Some(held) => {
                        merge_affected_payloads(&held, payload).ok_or_else(|| Error::Internal {
                            detail: "calvin reply: two affected counts did not add".into(),
                        })?
                    }
                    None => payload.clone(),
                });
            }
            Some(AckReply::Payload { .. }) | None => {}
        }
    }
    Ok(total)
}

/// How the coordinator folds its participants' answers into the
/// statement's answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReplyFold {
    /// Every participant that holds the statement's own write answers its own
    /// slice's count, and the statement's count is their sum. One participant's
    /// `RETURNING` rows answer in place of a count.
    SumSlices,
    /// The transaction writes edges and nothing of its own. Each home
    /// counts only the edges it owns, so the sum of every home's count is
    /// the statement's count, each edge counted once.
    SumOwnedEdges,
    /// A COMMIT flush. Its statements answered when they ran, so the answer
    /// holds the install counts alone.
    InstallCounts,
}

impl ReplyFold {
    /// The fold of a transaction over `plans`.
    pub(crate) fn of_plans<'a>(plans: impl IntoIterator<Item = &'a PhysicalPlan> + Clone) -> Self {
        let writes_edges = plans
            .clone()
            .into_iter()
            .any(crate::control::planner::calvin::is_edge_write);
        if writes_edges
            && !crate::control::planner::calvin::write_class::plans_have_user_write(plans)
        {
            Self::SumOwnedEdges
        } else {
            Self::SumSlices
        }
    }

    /// The fold of `tx_class`, whose decoded plans are `plans`. A class
    /// split into parts reads its manifest; a single-entry class checks its
    /// decoded plans directly.
    pub(crate) fn of_prepared(tx_class: &TxClass, plans: &[PhysicalPlan]) -> Self {
        if tx_class.answer_counts_only {
            return Self::InstallCounts;
        }
        if let Some(manifest) = &tx_class.multi_part {
            return if manifest.edge_write && !manifest.user_write {
                Self::SumOwnedEdges
            } else {
                Self::SumSlices
            };
        }
        Self::of_plans(plans.iter())
    }
}

/// The sum of every home's owned-edge count, as the statement's answer.
fn sum_owned_edges(
    reports: &[crate::control::state::CalvinAckResult],
) -> crate::Result<Option<Response>> {
    use crate::control::state::AckReply;
    let mut total: Option<u64> = None;
    for report in reports {
        match &report.reply {
            Some(AckReply::Payload { payload }) => {
                let count = extract_affected_count(payload).ok_or_else(|| Error::Internal {
                    detail: "calvin edge write: a home's answer carries no affected count"
                        .to_owned(),
                })?;
                total = Some(total.unwrap_or(0).saturating_add(count));
            }
            Some(AckReply::Failed { detail }) => {
                return Err(Error::Internal {
                    detail: format!("calvin reply: {detail}"),
                });
            }
            None => {}
        }
    }
    let Some(total) = total else {
        return Ok(None);
    };
    let count = usize::try_from(total).map_err(|_| Error::Internal {
        detail: format!("calvin edge write: a count of {total} edges does not fit"),
    })?;
    let payload = crate::data::executor::response_codec::encode_count("affected", count)?;
    Ok(Some(synthetic_returning_response(payload)))
}

#[cfg(test)]
#[path = "reported_results_tests.rs"]
mod tests;
