// SPDX-License-Identifier: BUSL-1.1

//! Native revocation feed consumer for OIDC/JWT providers (`GET /v1/revocations`).

pub mod index;
pub mod poller;
pub mod wire;

pub use index::{RevocationIndex, RevocationIndexHandle, RevocationIndexState, utc_now};
pub use poller::{PollSummary, RevocationFetchError, RevocationPoller, spawn_revocation_poll_loop};
pub use wire::{FEED_PATH, Feed, FeedEntry, RevocationScope};
