// SPDX-License-Identifier: Apache-2.0

//! `EdgePrecondition`: the stored edge a delete was decided against.

/// What an edge delete requires of the stored edge at the point it writes.
///
/// A governed delete decides its write policy in a read-only pass, against
/// the property bytes that pass read. The delete then applies only while the
/// edge still holds those bytes. A mismatch answers `OllpRetryRequired` and
/// writes nothing, so the caller decides the policy again.
///
/// Both homes of an edge hold its property bytes verbatim, so the same
/// precondition has the same answer on each home and on every replica.
///
/// "No requirement" and "the edge is absent" are separate values. A lost or
/// defaulted precondition never reads as a claim about the edge.
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum EdgePrecondition {
    /// The delete applies to whatever the edge holds. An ungoverned delete, a
    /// delete that carries its live predicate, and a WAL replay use it.
    #[default]
    Unconditional,
    /// No live edge exists.
    Absent,
    /// The live edge holds exactly these property bytes. Empty bytes name a
    /// live edge with no properties.
    Holds(Vec<u8>),
}

impl EdgePrecondition {
    /// The precondition that pins the edge to what a read of it returned.
    pub fn from_stored(stored: Option<Vec<u8>>) -> Self {
        match stored {
            Some(properties) => Self::Holds(properties),
            None => Self::Absent,
        }
    }

    /// Whether the delete depends on the stored edge at all.
    pub fn is_checked(&self) -> bool {
        !matches!(self, Self::Unconditional)
    }

    /// Whether an edge that reads as `stored` satisfies the precondition.
    pub fn admits(&self, stored: Option<&[u8]>) -> bool {
        match self {
            Self::Unconditional => true,
            Self::Absent => stored.is_none(),
            Self::Holds(expected) => stored == Some(expected.as_slice()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unconditional_admits_every_stored_state() {
        let precondition = EdgePrecondition::default();
        assert_eq!(precondition, EdgePrecondition::Unconditional);
        assert!(!precondition.is_checked());
        for stored in [None, Some(&b""[..]), Some(&b"x"[..])] {
            assert!(precondition.admits(stored));
        }
    }

    #[test]
    fn absent_admits_only_a_missing_edge() {
        let precondition = EdgePrecondition::from_stored(None);
        assert!(precondition.is_checked());
        assert!(precondition.admits(None));
        assert!(!precondition.admits(Some(b"")));
        assert!(!precondition.admits(Some(b"x")));
    }

    #[test]
    fn holds_admits_only_the_exact_bytes() {
        let precondition = EdgePrecondition::from_stored(Some(b"x".to_vec()));
        assert!(precondition.is_checked());
        assert!(precondition.admits(Some(b"x")));
        assert!(!precondition.admits(Some(b"xy")));
        assert!(!precondition.admits(None));

        let bare = EdgePrecondition::from_stored(Some(Vec::new()));
        assert!(bare.admits(Some(b"")));
        assert!(!bare.admits(None), "a bare live edge is not an absent edge");
    }

    #[test]
    fn every_state_survives_msgpack() {
        for precondition in [
            EdgePrecondition::Unconditional,
            EdgePrecondition::Absent,
            EdgePrecondition::Holds(Vec::new()),
            EdgePrecondition::Holds(vec![0x81, 0xa1, b'w', 0x01]),
        ] {
            let bytes = zerompk::to_msgpack_vec(&precondition).expect("encode");
            let decoded: EdgePrecondition = zerompk::from_msgpack(&bytes).expect("decode");
            assert_eq!(decoded, precondition);
        }
    }
}
