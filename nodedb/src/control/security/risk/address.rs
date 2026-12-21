// SPDX-License-Identifier: BUSL-1.1

//! Peer-address normalization for risk scoring.
//!
//! Transports carry a peer address in whatever shape their socket layer
//! produced (`10.1.2.3:5432`, `[::1]:5432`, or a bare address). The scorer
//! keys its known-IP set on the address alone, so the port has to go — and
//! anything that is not an address at all must be rejected rather than
//! coerced. A scorer fed a placeholder would silently mis-score every
//! request behind that transport, which is worse than not scoring at all:
//! the caller leaves `$auth.risk_score` unset and the gate fails closed.

use std::net::{IpAddr, SocketAddr};

/// Extract the client IP from a transport-supplied peer address.
///
/// Returns `None` when `peer` is not an IP address or `address:port` pair.
pub fn client_ip_from_peer(peer: &str) -> Option<String> {
    let peer = peer.trim();
    if let Ok(addr) = peer.parse::<SocketAddr>() {
        return Some(addr.ip().to_string());
    }
    if let Ok(ip) = peer.parse::<IpAddr>() {
        return Some(ip.to_string());
    }
    None
}

#[cfg(test)]
#[path = "address_tests.rs"]
mod tests;
