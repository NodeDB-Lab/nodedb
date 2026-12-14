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
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_scope_names_its_client_and_ends_with_it() {
        assert_eq!(current(), None);
        let addr: IpAddr = "10.1.2.3".parse().expect("ip");
        scoped(addr, async {
            tokio::task::yield_now().await;
            assert_eq!(current(), Some(addr));
        })
        .await;
        assert_eq!(current(), None);
    }

    #[tokio::test]
    async fn a_mapped_v4_address_reads_back_as_v4() {
        let mapped: IpAddr = "::ffff:10.1.2.3".parse().expect("ip");
        scoped(mapped, async {
            assert_eq!(current(), Some("10.1.2.3".parse().expect("ip")));
        })
        .await;
    }
}
