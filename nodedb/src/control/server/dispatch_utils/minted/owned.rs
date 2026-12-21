// SPDX-License-Identifier: BUSL-1.1

//! Waiting for a dispatched write's response in a task the caller does not
//! own.
//!
//! Once a write is enqueued, its records close from the core's final
//! response. A caller future dropped mid-wait will drop the records with it
//! and leak their window. The wait and the close run in a spawned task
//! instead. The caller awaits what the task reports, and a dropped caller
//! leaves the task running until the records close.

use std::sync::Arc;
use std::time::Instant;

use tokio::sync::oneshot;

use crate::bridge::envelope::Response;
use crate::control::ResponseReceiver;
use crate::control::local_dispatch::{DispatchCollectError, collect_bounded_response};
use crate::wal::WalManager;

use super::records::{MintedRecords, RecordOwner};
use super::resolve::{resolve_at_final, resolve_on_response};

/// How the owned task reads the response it reports.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Collect {
    /// Every frame up to the final one, merged, under a byte budget.
    Merged { max_result_bytes: usize },
}

/// Where the owned task waits, and how the records close.
pub(crate) struct OwnedWait {
    pub wal: Arc<WalManager>,
    pub owner: RecordOwner,
    /// The key a final refusal's abort marker carries, `0` when this write's
    /// refusals are never final.
    pub final_refusal_key: u64,
    /// The instant the caller stops waiting. `None` waits for the final
    /// response: a committed write, whose core never expires it.
    pub deadline: Option<Instant>,
    pub collect: Collect,
    /// Where the final response goes when it arrives after the caller
    /// stopped waiting.
    pub late: Option<oneshot::Sender<Response>>,
    /// The write's ordinal reservation, held until the task ends: the final
    /// response arrived, or the channel closed without one.
    pub reservation: Option<crate::control::read_cut::OrdinalReservation>,
}

/// What the owned task reports to the caller.
pub(crate) enum OwnedResponse {
    /// A response arrived by the deadline. `closed` is the result of closing
    /// the records from it: a failed cancel returns its error and holds the
    /// window. A partial response reports `Ok` here, and the task closes the
    /// records from the final one. The response is boxed: it is far larger
    /// than every other variant.
    Answered {
        response: Box<Response>,
        closed: crate::Result<()>,
    },
    /// The deadline passed first. The task closes the records once the
    /// final response arrives.
    DeadlineExceeded,
    /// The merged response outgrew its byte budget. The task closes the
    /// records once the final response arrives.
    OverBudget { bytes: usize },
    /// The final response arrived, but its streamed chunks do not merge into
    /// one payload. `closed` is the result of closing the records from that
    /// final response.
    Unmergeable {
        error: crate::Error,
        closed: crate::Result<()>,
    },
    /// The channel closed without a final response. The records are held.
    ChannelClosed,
}

/// What a task that owns a dispatched write's records reports. Dropping it
/// leaves the task to close the records.
pub(crate) struct OwnedReport {
    rx: oneshot::Receiver<OwnedResponse>,
}

impl OwnedReport {
    /// Wait for what the task reports.
    pub(crate) async fn recv(self) -> crate::Result<OwnedResponse> {
        self.rx.await.map_err(|_| crate::Error::Internal {
            detail: "the task waiting for a dispatched write's response ended without \
                     reporting"
                .into(),
        })
    }
}

/// Mark `minted` sent and hand it to a spawned task that waits for `rx`'s
/// response and closes the records from it.
///
/// Call it in the same synchronous step as the enqueue of the request that
/// carries the records. No caller future owns them after that, so no drop
/// at a later await leaks their window.
pub(crate) fn spawn_owned_wait(
    wait: OwnedWait,
    rx: ResponseReceiver,
    minted: MintedRecords,
) -> OwnedReport {
    minted.mark_sent();
    let (report_tx, report_rx) = oneshot::channel();
    tokio::spawn(wait_and_close(wait, rx, minted, report_tx));
    OwnedReport { rx: report_rx }
}

async fn wait_and_close(
    wait: OwnedWait,
    mut rx: ResponseReceiver,
    minted: MintedRecords,
    report: oneshot::Sender<OwnedResponse>,
) {
    let OwnedWait {
        wal,
        owner,
        final_refusal_key,
        deadline,
        collect,
        late,
        reservation,
    } = wait;
    // Released when the task ends, after the write's final response.
    let _reservation = reservation;
    let forward = |final_response: Option<Response>| {
        if let (Some(late), Some(response)) = (late, final_response) {
            let _ = late.send(response);
        }
    };
    let collected = match collect {
        Collect::Merged { max_result_bytes } => {
            let collect = collect_bounded_response(&mut rx, max_result_bytes);
            match deadline {
                Some(deadline) => {
                    tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), collect).await
                }
                None => Ok(collect.await),
            }
        }
    };
    match collected {
        Ok(Ok(response)) if response.partial => {
            let _ = report.send(OwnedResponse::Answered {
                response: Box::new(response),
                closed: Ok(()),
            });
            forward(resolve_at_final(&wal, owner, final_refusal_key, rx, minted).await);
        }
        Ok(Ok(response)) => {
            let closed =
                resolve_on_response(&wal, owner, final_refusal_key, &response, minted).await;
            let _ = report.send(OwnedResponse::Answered {
                response: Box::new(response),
                closed,
            });
        }
        Ok(Err(DispatchCollectError::OverBudget { bytes })) => {
            let _ = report.send(OwnedResponse::OverBudget { bytes });
            forward(resolve_at_final(&wal, owner, final_refusal_key, rx, minted).await);
        }
        Ok(Err(DispatchCollectError::ChannelClosed)) => {
            minted.hold();
            let _ = report.send(OwnedResponse::ChannelClosed);
        }
        Ok(Err(DispatchCollectError::Unmergeable { response, error })) => {
            let closed =
                resolve_on_response(&wal, owner, final_refusal_key, &response, minted).await;
            let _ = report.send(OwnedResponse::Unmergeable { error, closed });
            forward(Some(*response));
        }
        Err(_) => {
            let _ = report.send(OwnedResponse::DeadlineExceeded);
            forward(resolve_at_final(&wal, owner, final_refusal_key, rx, minted).await);
        }
    }
}

#[cfg(test)]
#[path = "owned_tests.rs"]
mod tests;
