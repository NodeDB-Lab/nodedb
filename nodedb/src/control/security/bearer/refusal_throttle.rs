// SPDX-License-Identifier: BUSL-1.1

//! Per-peer bound on the audit rows bearer refusals write.
//!
//! A refusal skips the lockout, the login rate limiter and the escalation ladder, by design.
//! No per-IP limiter runs on the bearer routes: HTTP, native `OidcBearer`, OTLP and sync handshakes.
//! So an unauthenticated client could force one audit WAL record per bad token.
//!
//! Each peer gets [`REFUSAL_ROWS_PER_WINDOW`] rows per window.
//! All peers together get [`MAX_ROWS_PER_WINDOW`] rows per window.
//! Past either limit a refusal is counted, and the window's close writes one row with the count.
//! The close writes at most [`MAX_SUMMARY_ROWS_PER_WINDOW`] rows.
//! Its smaller counts fold into the [`OTHER_PEERS`] row, so the sum stays exact.
//! The map holds at most [`MAX_TRACKED_PEERS`] peers, and later peers count in that row too.
//! The throttle changes audit rows only: the client's answer and the auth metrics stay the same.
//! An `AuthSuccess` row never passes through here.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Mutex, MutexGuard};

use crate::control::security::blacklist::ip::normalize_peer_ip;

/// Refusal rows one peer writes in one window.
pub const REFUSAL_ROWS_PER_WINDOW: u32 = 20;

/// Refusal rows all peers write in one window.
pub const MAX_ROWS_PER_WINDOW: u32 = 1024;

/// Summary rows one window's close writes.
pub const MAX_SUMMARY_ROWS_PER_WINDOW: usize = 64;

/// Peers one window tracks. A source address is attacker-chosen, so this map must stay bounded.
pub const MAX_TRACKED_PEERS: usize = 4096;

/// The audit source of the summary row for refusals no named row carries.
pub const OTHER_PEERS: &str = "<other peers>";

/// Longest text kept for a peer that is not an address.
const MAX_LABEL_CHARS: usize = 64;

/// Bits of an IPv6 address that name one peer. One client can hold a whole /64.
const IPV6_PEER_PREFIX_BITS: u32 = 64;

/// The refusals of one peer that one window did not record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefusalSummary {
    /// The audit source of the summary row.
    pub source: String,
    /// Refusals with no row of their own.
    pub unrecorded: u64,
}

impl RefusalSummary {
    /// The detail of the summary row.
    pub fn detail(&self) -> String {
        format!(
            "bearer login refused: {} more refusals in the last window, past the limits of \
             {REFUSAL_ROWS_PER_WINDOW} rows per peer and {MAX_ROWS_PER_WINDOW} rows in total",
            self.unrecorded
        )
    }
}

/// One peer's refusals in one window.
#[derive(Default)]
struct PeerCount {
    refusals: u64,
    /// Refusals of this peer that wrote their own row.
    rows: u32,
}

#[derive(Default)]
struct Window {
    /// Counts per peer in this window.
    refusals: HashMap<String, PeerCount>,
    /// Refusals of peers past the map's bound.
    other_peers: u64,
    /// Rows written in this window, across every peer.
    rows: u32,
}

/// Decides which bearer refusals write their own audit row.
#[derive(Default)]
pub struct BearerRefusalThrottle {
    window: Mutex<Window>,
}

impl BearerRefusalThrottle {
    fn lock(&self) -> MutexGuard<'_, Window> {
        match self.window.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    /// Count one refusal from `peer_addr`. Returns whether it writes its own audit row.
    pub fn admit(&self, peer_addr: &str) -> bool {
        let key = peer_key(peer_addr);
        let mut guard = self.lock();
        let window = &mut *guard;
        if !window.refusals.contains_key(&key) && window.refusals.len() >= MAX_TRACKED_PEERS {
            window.other_peers = window.other_peers.saturating_add(1);
            return false;
        }
        let peer = window.refusals.entry(key).or_default();
        peer.refusals = peer.refusals.saturating_add(1);
        if peer.rows >= REFUSAL_ROWS_PER_WINDOW || window.rows >= MAX_ROWS_PER_WINDOW {
            return false;
        }
        peer.rows += 1;
        window.rows += 1;
        true
    }

    /// End this window and start the next.
    ///
    /// Returns at most [`MAX_SUMMARY_ROWS_PER_WINDOW`] summaries, largest counts first.
    /// Smaller counts fold into the [`OTHER_PEERS`] summary, so the sum of `unrecorded` stays exact.
    pub fn close_window(&self) -> Vec<RefusalSummary> {
        let window = std::mem::take(&mut *self.lock());
        let mut summaries: Vec<RefusalSummary> = window
            .refusals
            .into_iter()
            .filter_map(|(source, peer)| {
                let unrecorded = peer.refusals.saturating_sub(u64::from(peer.rows));
                (unrecorded > 0).then_some(RefusalSummary { source, unrecorded })
            })
            .collect();
        summaries.sort_unstable_by(|a, b| {
            b.unrecorded
                .cmp(&a.unrecorded)
                .then_with(|| a.source.cmp(&b.source))
        });
        let mut other_peers = window.other_peers;
        // The row of other peers takes one of the summary rows when anything folds into it.
        let named = if other_peers > 0 || summaries.len() > MAX_SUMMARY_ROWS_PER_WINDOW {
            MAX_SUMMARY_ROWS_PER_WINDOW - 1
        } else {
            MAX_SUMMARY_ROWS_PER_WINDOW
        };
        if summaries.len() > named {
            for folded in summaries.drain(named..) {
                other_peers = other_peers.saturating_add(folded.unrecorded);
            }
        }
        if other_peers > 0 {
            summaries.push(RefusalSummary {
                source: OTHER_PEERS.to_string(),
                unrecorded: other_peers,
            });
        }
        summaries
    }
}

/// The key one peer counts under: its IP address, or its IPv6 /64.
fn peer_key(peer_addr: &str) -> String {
    match normalize_peer_ip(peer_addr) {
        Some(IpAddr::V4(ip)) => ip.to_string(),
        Some(IpAddr::V6(ip)) => {
            let network = u128::from(ip) & (u128::MAX << (128 - IPV6_PEER_PREFIX_BITS));
            format!(
                "{}/{IPV6_PEER_PREFIX_BITS}",
                std::net::Ipv6Addr::from(network)
            )
        }
        None => peer_addr.chars().take(MAX_LABEL_CHARS).collect(),
    }
}

#[cfg(test)]
#[path = "refusal_throttle_tests.rs"]
mod tests;
