// SPDX-License-Identifier: BUSL-1.1

//! Response polling for the bridge [`Dispatcher`], including the error
//! responses it synthesizes for a core that died.

use std::collections::HashSet;

use crate::bridge::envelope;
use crate::bridge::envelope::{ErrorCode, Payload, Status};
use crate::types::{Lsn, RequestId};

use super::dispatcher::Dispatcher;

impl Dispatcher {
    /// Poll responses from all Data Plane cores.
    ///
    /// A core whose channel has been observed dead contributes a synthesized
    /// error `Response` for every request still outstanding on it: the one a
    /// failed `try_push` consumed, everything still staged in its WFQ, and
    /// everything dispatched earlier that it never answered. Those travel back
    /// with the real responses so the single completion loop in the caller
    /// finishes each waiter, and the loop below releases each request's
    /// tenant in-flight slot exactly as a real response would — without which
    /// one dead core ratchets the tenant's in-flight count until the tenant is
    /// rejected on healthy cores too.
    ///
    /// Fires [`Dispatcher::capacity_freed`] once when the poll released at
    /// least one in-flight slot.
    pub fn poll_responses(&mut self) -> Vec<envelope::Response> {
        let mut responses = Vec::new();
        let mut batch = Vec::new();
        let mut freed = false;
        for (core_id, channel) in self.cores.iter_mut().enumerate() {
            batch.clear();
            let (_drained, mut producer_gone) = channel.response_rx.drain_into(&mut batch, 64);

            loop {
                for br in batch.drain(..) {
                    let rid = br.inner.request_id.as_u64();
                    // A streaming scan answers with many partials before its final
                    // response. The request is still executing on the core until
                    // that final one arrives, so releasing it here would let the
                    // shutdown drain call a live scan finished and would drop the
                    // tenant's in-flight slot mid-stream.
                    if !br.inner.partial {
                        channel.outstanding.remove(&rid);
                        self.dispatched_lsns.settle(rid);
                        freed |= self.tenants.release(rid);
                    }
                    responses.push(br.inner);
                }

                if !(producer_gone || channel.request_tx.is_disconnected()) {
                    // Opportunistically flush WFQ after draining responses to fill headroom.
                    channel.flush_wfq(self.outcome_floor.floor());
                    break;
                }

                // Drain every buffered response the dead core published before
                // synthesizing Status::Error for anything still unanswered.
                let (more, gone) = channel.response_rx.drain_into(&mut batch, 64);
                producer_gone |= gone;
                if more > 0 {
                    continue;
                }

                // The core is gone. Collect every request it can no longer answer:
                // items still staged in the WFQ first (dispatch order), then the
                // rest of the outstanding set. A staged item is also in
                // `outstanding`, so `seen` keeps each id to a single response.
                let mut seen = HashSet::new();
                let mut lost = Vec::new();
                for staged in channel.wfq.drain() {
                    let rid = staged.request_id.as_u64();
                    if seen.insert(rid) {
                        lost.push(rid);
                    }
                }
                for rid in channel.outstanding.drain() {
                    if seen.insert(rid) {
                        lost.push(rid);
                    }
                }

                // Idempotence: both sources are emptied here — `wfq.drain` leaves
                // the staging queue empty and `outstanding.drain` clears the set —
                // and `flush_wfq` refuses to stage anything new onto a
                // disconnected producer. A later poll therefore finds both empty
                // and emits nothing, so a permanently dead core costs one pass
                // over two empty containers rather than a repeating failure storm.
                for rid in lost {
                    // A dead core never publishes a watermark again.
                    self.dispatched_lsns.settle(rid);
                    freed |= self.tenants.release(rid);
                    responses.push(envelope::Response {
                        request_id: RequestId::new(rid),
                        status: Status::Error,
                        attempt: 1,
                        partial: false,
                        payload: Payload::empty(),
                        watermark_lsn: Lsn::ZERO,
                        error_code: Some(Box::new(ErrorCode::Internal {
                            detail: format!(
                                "core-{core_id} is gone; the request can never be executed"
                            ),
                        })),
                        stage_vote: None,
                        read_vshards: crate::types::ReadShards::new(),
                        write_set: Vec::new(),
                        read_surrogates: None,
                    });
                }
                break;
            }
        }
        if freed {
            self.capacity_freed.notify_waiters();
        }
        responses
    }
}

#[cfg(test)]
#[path = "response_poll_tests.rs"]
mod tests;
