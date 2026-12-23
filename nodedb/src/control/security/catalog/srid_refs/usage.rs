// SPDX-License-Identifier: BUSL-1.1

//! What one part of a stored definition says about an SRID.

/// The answer of the scan for one definition part. The order ranks a part
/// that names the code above one the scan cannot read, so the `max` of
/// several parts is the answer for all of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum SridUse {
    /// The part does not name the code.
    Absent,
    /// The scan cannot read the part, and the part can name the code. It
    /// counts as a reference: a drop that proceeds leaves a definition that
    /// fails at its next evaluation.
    Unreadable,
    /// The part names the code in an SRID role.
    Named,
}

impl SridUse {
    /// `Named` when `names` holds, else `Absent`.
    pub fn from_names(names: bool) -> Self {
        if names { Self::Named } else { Self::Absent }
    }

    /// How the refused drop reports the part `label`. `None` when the part
    /// does not hold the drop.
    pub fn describe(self, label: &str) -> Option<String> {
        match self {
            Self::Absent => None,
            Self::Unreadable => Some(format!(
                "{label} (the scan cannot read it, so it counts as a reference)"
            )),
            Self::Named => Some(label.to_string()),
        }
    }
}
