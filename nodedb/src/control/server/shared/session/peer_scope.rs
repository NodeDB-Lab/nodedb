// SPDX-License-Identifier: BUSL-1.1

//! The client address of the work running on this task.
//!
//! A DDL statement carries no address, and a rule that depends on where a
//! statement came from needs one. Each client transport runs its connection
//! or request inside [`scoped`]. Work outside any scope has no address:
//! Raft apply, the Event Plane and background loops. [`current`] then
//! answers `None`, and a rule with a source list refuses it.

use std::future::Future;
use std::net::IpAddr;

tokio::task_local! {
    static PEER: IpAddr;
}

/// Run `future` as the work of a client at `addr`.
pub fn scoped<F: Future>(addr: IpAddr, future: F) -> impl Future<Output = F::Output> {
    PEER.scope(addr.to_canonical(), future)
}

/// The client address of the work running on this task, if any.
pub fn current() -> Option<IpAddr> {
    PEER.try_with(|addr| *addr).ok()
}

#[cfg(test)]
#[path = "peer_scope_tests.rs"]
mod tests;
