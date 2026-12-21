// SPDX-License-Identifier: BUSL-1.1

//! Divergence types — used by both `integrity` (cross-table
//! referential checks) and `registry_verify` (in-memory vs
//! redb).

use std::fmt;

/// What kind of divergence a single check detected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DivergenceKind {
    /// redb has a reference to an object that doesn't exist —
    /// e.g. `StoredOwner.owner_username` points to a user
    /// that isn't in `StoredUser`. Integrity violation.
    DanglingReference {
        from_kind: &'static str,
        from_key: String,
        to_kind: &'static str,
        to_key: String,
    },
    /// An object in redb has no matching parent — e.g. a
    /// `StoredCollection` with no `StoredOwner`. Integrity
    /// violation.
    OrphanRow {
        kind: &'static str,
        key: String,
        expected_parent_kind: &'static str,
    },
    /// A key is present in redb but missing from the in-memory
    /// registry. Registry `load_from` bug — repairable by
    /// re-loading.
    MissingInRegistry { registry: &'static str, key: String },
    /// A key is present in the in-memory registry but missing
    /// from redb. Either a registry bug writing phantom entries
    /// or a half-applied delete. Repairable by swap-in fresh.
    ExtraInRegistry { registry: &'static str, key: String },
    /// A key exists in both but the values differ. Highest-
    /// priority repair target because reads against the
    /// in-memory registry produce wrong results today.
    ValueMismatch {
        registry: &'static str,
        key: String,
        detail: String,
    },
    /// A `_system.*` table the integrity walk needs could not be
    /// loaded — either it was never bootstrapped (missing from the
    /// catalog's `BOOTSTRAP_TABLES` registry) or redb returned a read
    /// error. The walk cannot certify a catalog it cannot fully read,
    /// so it records this and bails rather than emitting spurious
    /// orphan / dangling-reference reports against an empty stand-in.
    /// Treated as an integrity violation: not registry-repairable, and
    /// it aborts startup — recovery is "re-run the applier from the
    /// raft log", same as any other redb corruption.
    TableLoadError { table: &'static str, detail: String },
}

impl DivergenceKind {
    /// Short label for metric `kind` dimension and structured
    /// logging.
    pub fn label(&self) -> &'static str {
        match self {
            Self::DanglingReference { .. } => "dangling_reference",
            Self::OrphanRow { .. } => "orphan_row",
            Self::MissingInRegistry { .. } => "missing_in_registry",
            Self::ExtraInRegistry { .. } => "extra_in_registry",
            Self::ValueMismatch { .. } => "value_mismatch",
            Self::TableLoadError { .. } => "table_load_error",
        }
    }

    /// Whether this divergence is a redb-side integrity bug
    /// (not repairable by re-loading a registry).
    pub fn is_integrity(&self) -> bool {
        matches!(
            self,
            Self::DanglingReference { .. } | Self::OrphanRow { .. } | Self::TableLoadError { .. }
        )
    }
}

/// Tagged divergence with its location. Produced by every
/// sub-check and aggregated into [`super::report::VerifyReport`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Divergence {
    pub kind: DivergenceKind,
}

impl Divergence {
    pub fn new(kind: DivergenceKind) -> Self {
        Self { kind }
    }
}

impl fmt::Display for Divergence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.kind {
            DivergenceKind::DanglingReference {
                from_kind,
                from_key,
                to_kind,
                to_key,
            } => write!(
                f,
                "dangling reference {from_kind}({from_key}) → {to_kind}({to_key}) not found"
            ),
            DivergenceKind::OrphanRow {
                kind,
                key,
                expected_parent_kind,
            } => write!(
                f,
                "orphan row {kind}({key}) — no matching {expected_parent_kind}"
            ),
            DivergenceKind::MissingInRegistry { registry, key } => {
                write!(f, "registry {registry}: key {key} missing in memory")
            }
            DivergenceKind::ExtraInRegistry { registry, key } => {
                write!(f, "registry {registry}: key {key} extra in memory")
            }
            DivergenceKind::ValueMismatch {
                registry,
                key,
                detail,
            } => write!(
                f,
                "registry {registry}: value mismatch for key {key} — {detail}"
            ),
            DivergenceKind::TableLoadError { table, detail } => {
                write!(f, "_system table {table} failed to load — {detail}")
            }
        }
    }
}

#[cfg(test)]
#[path = "divergence_tests.rs"]
mod tests;
