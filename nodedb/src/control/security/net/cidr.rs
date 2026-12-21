// SPDX-License-Identifier: BUSL-1.1

//! A CIDR block: the one address-range type the IP blacklist, the
//! conditional-grant IP rule and the egress allow-list share.

use std::net::IpAddr;

/// The prefix bits of the IPv4-mapped range `::ffff:0:0/96`.
const MAPPED_PREFIX_BITS: u8 = 96;

/// An IPv4 or IPv6 address block. A block matches only addresses of its
/// own family. An IPv4-mapped IPv6 address matches as its IPv4 form, and a
/// block inside the IPv4-mapped range is the IPv4 block it names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cidr {
    base: u128,
    mask: u128,
    prefix_len: u8,
    is_v4: bool,
}

impl Cidr {
    /// Parse `"10.42.0.0/16"`, `"fd00::/8"`, or a single host such as
    /// `"192.168.1.100"` (a `/32` or `/128`). Returns `None` when the input
    /// is not an address with an optional prefix no wider than the family.
    pub fn parse(s: &str) -> Option<Self> {
        let (ip_str, prefix_str) = match s.split_once('/') {
            Some((ip, prefix)) => (ip, Some(prefix)),
            None => (s, None),
        };
        let ip: IpAddr = ip_str.parse().ok()?;
        let width = family_width(&ip);
        let prefix_len = match prefix_str {
            Some(p) => p.parse::<u8>().ok()?,
            None => width,
        };
        if prefix_len > width {
            return None;
        }
        let (ip, prefix_len) = canonical_block(ip, prefix_len);
        let mask = mask_of(prefix_len, family_width(&ip));
        Some(Self {
            base: bits_of(&ip) & mask,
            mask,
            prefix_len,
            is_v4: ip.is_ipv4(),
        })
    }

    /// The prefix length: 24 for a `/24`.
    pub fn prefix_len(&self) -> u8 {
        self.prefix_len
    }

    /// Whether `ip` lies inside the block.
    pub fn contains(&self, ip: &IpAddr) -> bool {
        let ip = ip.to_canonical();
        ip.is_ipv4() == self.is_v4 && bits_of(&ip) & self.mask == self.base
    }
}

/// The block as it matches. An address that matches arrives in its IPv4 form,
/// so a block inside `::ffff:0:0/96` becomes the IPv4 block it names:
/// `::ffff:10.0.0.0/104` is `10.0.0.0/8`.
fn canonical_block(ip: IpAddr, prefix_len: u8) -> (IpAddr, u8) {
    if let IpAddr::V6(v6) = ip
        && prefix_len >= MAPPED_PREFIX_BITS
        && let Some(v4) = v6.to_ipv4_mapped()
    {
        return (IpAddr::V4(v4), prefix_len - MAPPED_PREFIX_BITS);
    }
    (ip, prefix_len)
}

/// The address width of `ip`'s family in bits.
fn family_width(ip: &IpAddr) -> u8 {
    if ip.is_ipv4() { 32 } else { 128 }
}

/// The address as an integer. An IPv4 address fills the low 32 bits.
fn bits_of(ip: &IpAddr) -> u128 {
    match ip {
        IpAddr::V4(v4) => u128::from(u32::from(*v4)),
        IpAddr::V6(v6) => u128::from(*v6),
    }
}

/// The mask of the top `prefix_len` bits of a `width`-bit address.
fn mask_of(prefix_len: u8, width: u8) -> u128 {
    if prefix_len == 0 {
        return 0;
    }
    let full = u128::MAX >> (128 - u32::from(width));
    (full >> (width - prefix_len)) << (width - prefix_len)
}

#[cfg(test)]
#[path = "cidr_tests.rs"]
mod tests;
