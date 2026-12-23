// SPDX-License-Identifier: BUSL-1.1

//! Whether metered work counts as a read or as a write.

use crate::control::security::identity::Permission;

/// The side of the usage summary a metered dispatch counts under.
///
/// It comes from the permission the plan requires. The operation name is a
/// cost-table key that reads and writes of one engine share, so it cannot
/// tell the two apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UsageAccess {
    Read,
    Write,
}

impl UsageAccess {
    /// The name `SHOW USAGE` and the usage exports print.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
        }
    }
}

impl From<Permission> for UsageAccess {
    /// `Read`, `Monitor` and `Execute` leave stored state as it is: a
    /// function body holds no side effect. Every other permission changes
    /// data, a definition or the server itself. `Backup` is a write because
    /// it covers restore too, and a backup writes the envelope it returns.
    fn from(permission: Permission) -> Self {
        match permission {
            Permission::Read | Permission::Monitor | Permission::Execute => Self::Read,
            Permission::Write
            | Permission::Create
            | Permission::Drop
            | Permission::Alter
            | Permission::Admin
            | Permission::Backup => Self::Write,
        }
    }
}

#[cfg(test)]
#[path = "access_tests.rs"]
mod tests;
