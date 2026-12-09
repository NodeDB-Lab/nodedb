// SPDX-License-Identifier: BUSL-1.1

//! What applying one catalog entry did.

use crate::control::security::role_assignment::RoleRefusal;

/// Why a committed catalog entry could not apply at its log position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyRefusal {
    /// The entry violated a role inheritance or membership rule.
    Role(RoleRefusal),
    /// The entry conflicted with an already-committed row at its log position.
    CatalogConflict { detail: String },
}

impl From<RoleRefusal> for ApplyRefusal {
    fn from(refusal: RoleRefusal) -> Self {
        Self::Role(refusal)
    }
}

impl std::fmt::Display for ApplyRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Role(refusal) => write!(f, "{refusal}"),
            Self::CatalogConflict { detail } => write!(f, "{detail}"),
        }
    }
}

/// The result of applying a committed catalog entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyOutcome {
    /// The entry was written. Its post-apply side effects run.
    Applied,
    /// The entry wrote nothing and still concludes its DDL, such as an
    /// if-absent create for a descriptor that exists. No side effects run.
    Unchanged,
    /// The entry breaks a catalog or role rule at its log position, and is
    /// skipped. Every node applies the same log in the same order, so every
    /// node skips it alike. No side effects run.
    Refused(ApplyRefusal),
}

impl ApplyOutcome {
    /// Whether the entry was written, so its side effects must run.
    pub fn wrote(&self) -> bool {
        matches!(self, Self::Applied)
    }
}
