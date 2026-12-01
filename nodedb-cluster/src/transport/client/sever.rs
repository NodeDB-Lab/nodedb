// SPDX-License-Identifier: BUSL-1.1

//! Fault-injection controls on [`NexarTransport`].
//!
//! A severed peer receives no RPC or reply from this node: every send to it
//! fails at once with a transport error, as if the network dropped it. Severing
//! one or both directions models asymmetric and symmetric network partitions;
//! [`NexarTransport::set_drop_every`] and [`NexarTransport::set_delay`] inject
//! deterministic packet loss and latency on outbound traffic.

use std::time::Duration;

use crate::error::Result;

use super::transport::NexarTransport;

impl NexarTransport {
    /// Stop sending to `peer` (outbound RPCs and inbound-stream replies) until
    /// [`Self::heal`] is called.
    pub fn sever(&self, peer: u64) {
        self.faults.sever(peer);
    }

    /// Resume sending to `peer`.
    pub fn heal(&self, peer: u64) {
        self.faults.heal(peer);
    }

    /// Deterministically drop every `every`-th outbound send attempt (`0`
    /// disables).
    pub fn set_drop_every(&self, every: u64) {
        self.faults.set_drop_every(every);
    }

    /// Delay every outbound send attempt by `delay` (`Duration::ZERO`
    /// disables).
    pub fn set_delay(&self, delay: Duration) {
        self.faults.set_delay(delay);
    }

    /// Clear every sever, drop cadence, and artificial delay on this transport.
    pub fn clear_faults(&self) {
        self.faults.clear();
    }

    /// Refuse a send to a severed peer.
    pub(super) fn check_not_severed(&self, target: u64) -> Result<()> {
        self.faults.check_not_severed(target)
    }
}
