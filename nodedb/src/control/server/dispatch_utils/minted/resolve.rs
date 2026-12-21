// SPDX-License-Identifier: BUSL-1.1

//! Close a write's outcome-floor window from the core's final response.
//!
//! A refusal whose code proves nothing applied cancels the records. Any other
//! final response settles them: the core's outcome is final, and restart
//! replay from the floor reproduces it.

use std::sync::Arc;

use crate::bridge::envelope::{ErrorCode, Response, Status};
use crate::wal::WalManager;

use super::super::write_abort::{refusal_is_final, write_definitely_not_applied};
use super::records::{MintedRecords, RecordOwner};

/// Close `minted` from the core's final `response`.
///
/// `final_refusal_key` is the proposal key a final refusal's marker carries,
/// `0` when no proposal carries this write. A failed cancel returns the error
/// and holds the window.
pub(crate) async fn resolve_on_response(
    wal: &Arc<WalManager>,
    owner: RecordOwner,
    final_refusal_key: u64,
    response: &Response,
    minted: MintedRecords,
) -> crate::Result<()> {
    let refusal = response.error_code.as_deref().filter(|code| {
        response.status != Status::Ok
            && response.write_set.is_empty()
            && write_definitely_not_applied(code)
    });
    match refusal {
        Some(code) => {
            let marker_key = if refusal_is_final(code) {
                final_refusal_key
            } else {
                0
            };
            // A refused sync frame advanced its stream's high-water mark. The
            // frame's record is cancelled, so the mark gets a record of its
            // own. The core moved the mark at the frame's record, so the mark
            // names it. A frame with no record, such as a sync refusal, puts
            // the mark at its own place.
            let mark = if let ErrorCode::SyncRejected { provenance, .. } = code {
                match wal.appender(marker_key).append_sync_mark(
                    nodedb_wal::record::SyncSeqAdvancePayload::new(
                        provenance.producer_id,
                        provenance.epoch,
                        provenance.stream_id,
                        provenance.seq,
                    )
                    .at_frame(minted.first_lsn().map_or(0, |lsn| lsn.as_u64())),
                ) {
                    Ok(lsn) => Some(lsn),
                    Err(error) => {
                        minted.hold();
                        return Err(error);
                    }
                }
            } else {
                None
            };
            minted.cancel(wal, owner, marker_key).await?;
            // The ack names the mark's sequence, so the mark is durable
            // first. A write with no record writes no abort marker whose
            // durability covers it.
            if let Some(lsn) = mark {
                wal.wait_durable(lsn).await?;
            }
            Ok(())
        }
        None => {
            minted.settle();
            Ok(())
        }
    }
}

/// Close `minted` once the core's final response arrives on `rx`, after the
/// caller stopped waiting for it.
///
/// A refusal that arrives after the caller timed out still cancels its
/// records, so a restart cannot apply a write the caller never saw applied. A
/// channel that closes before a final response leaves the outcome unknown:
/// the window holds. Returns the final response, when one arrived.
pub(crate) async fn resolve_at_final(
    wal: &Arc<WalManager>,
    owner: RecordOwner,
    final_refusal_key: u64,
    mut rx: crate::control::ResponseReceiver,
    minted: MintedRecords,
) -> Option<Response> {
    loop {
        match rx.recv().await {
            Some(response) if response.partial => continue,
            Some(response) => {
                if let Err(error) =
                    resolve_on_response(wal, owner, final_refusal_key, &response, minted).await
                {
                    tracing::error!(
                        %error,
                        "a late refusal's abort marker failed; its records stay replayable"
                    );
                }
                return Some(response);
            }
            None => {
                minted.hold();
                return None;
            }
        }
    }
}

#[cfg(test)]
#[path = "resolve_tests.rs"]
mod tests;
