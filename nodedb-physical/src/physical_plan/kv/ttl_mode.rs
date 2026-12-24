// SPDX-License-Identifier: Apache-2.0

//! How a KV counter `INCR` treats its `ttl_ms`.

/// How a KV write treats an entry with `ttl_ms == 0` on a live key.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Default,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum KvZeroTtl {
    /// Keep a live key's existing expiry (`expire_at_ms > now_ms`).
    /// An absent or already-expired key gets no expiry.
    Preserve,
    /// Clear any existing expiry (make persistent). Used for explicit
    /// `ttl: 0` or Redis `SET`/`MSET` semantics.
    #[default]
    Clear,
}

/// The TTL rule `KvOp::Incr` applies to its key.
///
/// The engine decides it on the core that owns the key, in the same pass
/// that reads the stored value and writes the new one, so no other write can
/// land between the existence test and the expiry it selects.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Default,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum KvTtlMode {
    /// `ttl_ms > 0` arms the TTL on a new key and re-arms it on a stored
    /// key. `ttl_ms == 0` acts as [`KvTtlMode::Preserve`].
    #[default]
    Reset,
    /// `ttl_ms` is not read. A stored key keeps its expiry. A new key has
    /// none.
    Preserve,
    /// `ttl_ms` arms the TTL only on a new key: absent, or expired at the
    /// write's instant. A stored live key keeps its expiry, so the first
    /// write of a window fixes when the window ends.
    OnCreate,
}

impl KvTtlMode {
    /// The mode of an `INCR` that names no mode: `ttl_ms > 0` resets the
    /// TTL, `0` preserves it.
    pub fn from_ttl_ms(ttl_ms: u64) -> Self {
        if ttl_ms > 0 {
            Self::Reset
        } else {
            Self::Preserve
        }
    }

    /// The TTL this write arms, in milliseconds. `0` keeps a stored key's
    /// expiry and gives a new key none. `key_is_new` is true when the key is
    /// absent or expired at the write's instant.
    pub fn effective_ttl_ms(self, ttl_ms: u64, key_is_new: bool) -> u64 {
        match self {
            Self::Reset => ttl_ms,
            Self::Preserve => 0,
            Self::OnCreate if key_is_new => ttl_ms,
            Self::OnCreate => 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::KvTtlMode;

    #[test]
    fn a_mode_from_ttl_keeps_the_implicit_rule() {
        assert_eq!(KvTtlMode::from_ttl_ms(0), KvTtlMode::Preserve);
        assert_eq!(KvTtlMode::from_ttl_ms(1), KvTtlMode::Reset);
    }

    #[test]
    fn each_mode_arms_the_ttl_it_names() {
        for key_is_new in [true, false] {
            assert_eq!(KvTtlMode::Reset.effective_ttl_ms(500, key_is_new), 500);
            assert_eq!(KvTtlMode::Reset.effective_ttl_ms(0, key_is_new), 0);
            assert_eq!(KvTtlMode::Preserve.effective_ttl_ms(500, key_is_new), 0);
        }
        assert_eq!(KvTtlMode::OnCreate.effective_ttl_ms(500, true), 500);
        assert_eq!(KvTtlMode::OnCreate.effective_ttl_ms(500, false), 0);
    }
}
