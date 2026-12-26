// SPDX-License-Identifier: BUSL-1.1

//! The answer a COMMIT flush takes from a Calvin group that completed.
//!
//! Each statement of a block answered when it ran: its count, or its
//! `RETURNING` rows. The group commits after that, and the COMMIT returns
//! no rows. It reads only the timeseries install counts the participants
//! report, to raise a notice for the lines an install rejected.
//!
//! So a participant's rows past the result limit, two participants with
//! rows, or a reply that did not render never turns the committed group
//! into an error. An error there tells the client to retry a block that
//! applied, and the retry applies it twice.

use crate::bridge::envelope::Response;
use crate::control::state::CalvinAckResult;
use crate::engine::timeseries::install_counts::{TsInstallCounts, merge_count_payloads};

/// The merged install counts `ack_results` report, as a response. Falls back
/// to valid install counts from `local_plain` if an ack failed to decode and
/// no ack counts were merged. `None` when no participant reports a count.
pub(super) fn install_counts(
    local_plain: Option<Response>,
    ack_results: &[Vec<u8>],
) -> Option<Response> {
    if let Some(merged) = merged_counts(ack_results) {
        return Some(super::local::synthetic_returning_response(merged));
    }
    local_plain.filter(|resp| TsInstallCounts::from_payload(resp.payload.as_bytes()).is_some())
}

fn merged_counts(ack_results: &[Vec<u8>]) -> Option<Vec<u8>> {
    let mut held: Option<Vec<u8>> = None;
    for bytes in ack_results.iter().filter(|bytes| !bytes.is_empty()) {
        let Some(report) = CalvinAckResult::from_bytes(bytes) else {
            tracing::warn!(
                bytes = bytes.len(),
                "a Calvin participant's completion report does not decode; the COMMIT \
                 takes no install count from it"
            );
            continue;
        };
        if report.counts.is_empty() {
            continue;
        }
        if TsInstallCounts::from_payload(&report.counts).is_none() {
            tracing::warn!(
                bytes = report.counts.len(),
                "a Calvin participant's install counts payload does not decode; the COMMIT \
                 takes no install count from it"
            );
            continue;
        }
        held = match held {
            None => merge_count_payloads(&report.counts, &[]),
            Some(held) => merge_count_payloads(&held, &report.counts),
        };
    }
    held
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::state::{AckReply, AckReturning};

    fn report(result: CalvinAckResult) -> Vec<u8> {
        result.to_bytes_or_failed()
    }

    #[test]
    fn rows_over_limit_and_failed_reports_answer_no_count() {
        let reports = vec![
            report(CalvinAckResult {
                returning: Some(AckReturning::OverLimit {
                    vshard: 0,
                    bytes: 64,
                    limit: 16,
                }),
                ..CalvinAckResult::default()
            }),
            report(CalvinAckResult {
                returning: Some(AckReturning::Rows {
                    rows: vec![0x91, 0x01],
                }),
                ..CalvinAckResult::default()
            }),
            report(CalvinAckResult {
                returning: Some(AckReturning::Rows {
                    rows: vec![0x91, 0x02],
                }),
                ..CalvinAckResult::default()
            }),
            report(CalvinAckResult {
                reply: Some(AckReply::Failed {
                    detail: "render".into(),
                }),
                ..CalvinAckResult::default()
            }),
        ];
        assert!(install_counts(None, &reports).is_none());
    }

    fn counts(collection: &str, accepted: u64, rejected: u64) -> Vec<u8> {
        use crate::engine::timeseries::install_counts::TsInstallCount;
        TsInstallCounts::new(vec![TsInstallCount {
            collection: collection.into(),
            accepted,
            rejected,
        }])
        .to_bytes()
        .expect("encode install counts")
    }

    #[test]
    fn counts_of_every_participant_merge_beside_rows_over_limit() {
        let reports = vec![
            report(CalvinAckResult {
                counts: counts("metrics_a", 3, 1),
                returning: Some(AckReturning::OverLimit {
                    vshard: 0,
                    bytes: 64,
                    limit: 16,
                }),
                ..CalvinAckResult::default()
            }),
            report(CalvinAckResult {
                counts: counts("metrics_b", 2, 0),
                ..CalvinAckResult::default()
            }),
        ];
        let answer = install_counts(None, &reports).expect("the merged counts");
        let merged = TsInstallCounts::from_payload(answer.payload.as_bytes())
            .expect("the answer holds install counts");
        let by_collection = merged.by_collection();
        assert_eq!(by_collection.get("metrics_a"), Some(&(3, 1)));
        assert_eq!(by_collection.get("metrics_b"), Some(&(2, 0)));
    }

    #[test]
    fn corrupt_ack_falls_back_to_local_install_counts() {
        let local =
            super::super::local::synthetic_returning_response(counts("metrics_local", 5, 2));
        let corrupt_ack = report(CalvinAckResult {
            counts: vec![0xff, 0x00, 0xfe],
            ..CalvinAckResult::default()
        });
        let answer = install_counts(Some(local), &[corrupt_ack]).expect("local fallback counts");
        let merged =
            TsInstallCounts::from_payload(answer.payload.as_bytes()).expect("valid local counts");
        assert_eq!(merged.by_collection().get("metrics_local"), Some(&(5, 2)));
    }
}
