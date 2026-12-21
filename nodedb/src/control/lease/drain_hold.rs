// SPDX-License-Identifier: BUSL-1.1

//! Ownership of started descriptor drains until something else ends them.
//!
//! A drain has no expiry, so a holder that gives up must end it explicitly.
//! [`DrainHolds`] records each drain a caller started. The caller calls
//! [`DrainHolds::keep`] once the entry whose apply ends the drains is
//! committed, or a record that ends them on cancel exists. Every other exit
//! ends them: [`DrainHolds::end`] proposes each end and waits for it, and a
//! drop (an early return, a cancelled future) hands each end to the
//! background lease releaser. Ending a drain that is not active is a no-op on
//! every node, so ending one twice is harmless.

use nodedb_cluster::{DescriptorId, DrainOwner};

use crate::control::state::SharedState;

use super::releaser::ReleaseRequest;

/// Drains a caller started and still owns.
#[must_use = "dropping the holds ends their drains"]
pub(crate) struct DrainHolds<'a> {
    shared: &'a SharedState,
    held: Vec<(DescriptorId, DrainOwner)>,
}

impl<'a> DrainHolds<'a> {
    pub(crate) fn new(shared: &'a SharedState) -> Self {
        Self {
            shared,
            held: Vec::new(),
        }
    }

    /// Own `owner`'s drain on `descriptor_id`. Call it before proposing the
    /// drain start: a start whose outcome is unknown can still apply.
    pub(crate) fn hold(&mut self, descriptor_id: DescriptorId, owner: DrainOwner) {
        self.held.push((descriptor_id, owner));
    }

    /// Stop owning the drains. Another path ends them.
    pub(crate) fn keep(mut self) {
        self.held.clear();
    }

    /// End every held drain and wait until each end applied here. An end
    /// that does not apply goes to the background releaser, which retries it
    /// and records a drain it never ends.
    pub(crate) async fn end(mut self) {
        for (descriptor_id, owner) in std::mem::take(&mut self.held) {
            if let Err(error) =
                super::end_drain_async(self.shared, descriptor_id.clone(), owner.clone()).await
            {
                tracing::debug!(
                    ?descriptor_id,
                    ?owner,
                    %error,
                    "descriptor drain end failed; the background releaser retries it"
                );
                submit_end(self.shared, descriptor_id, owner);
            }
        }
    }
}

impl Drop for DrainHolds<'_> {
    fn drop(&mut self) {
        for (descriptor_id, owner) in std::mem::take(&mut self.held) {
            submit_end(self.shared, descriptor_id, owner);
        }
    }
}

fn submit_end(shared: &SharedState, descriptor_id: DescriptorId, owner: DrainOwner) {
    shared
        .lease_runtime
        .releaser
        .submit(ReleaseRequest::DrainEnd {
            descriptor_id,
            owner,
        });
}

#[cfg(test)]
#[path = "drain_hold_tests.rs"]
mod tests;
