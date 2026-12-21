// SPDX-License-Identifier: BUSL-1.1

//! Forensic payloads for resource-quota capture sites.
//!
//! A quota that fails to install or persist leaves its scope uncapped, and
//! the only visible symptom is load that no cap refuses.

use faultbox::DomainContext;
use faultbox::serde_json::{Value, json};

/// Scope label a database-quota report carries.
pub const DATABASE_SCOPE: &str = "database";

/// Scope label a tenant-quota report carries.
pub const TENANT_SCOPE: &str = "tenant";

/// A persisted quota row that boot replay could not push into live
/// enforcement, so its scope runs uncapped until an operator re-runs the DDL.
pub(in crate::diag) struct QuotaRowNotInstalled<'a> {
    /// Why the row was skipped (`undecodable`, `invalid_record`).
    pub cause: &'static str,
    /// Scope the row caps (`database`, `tenant`).
    pub scope: &'static str,
    pub database_id: u64,
    /// Tenant the row caps; absent on a database-scope row.
    pub tenant_id: Option<u64>,
    /// What the detecting site saw.
    pub detail: &'a str,
}

impl DomainContext for QuotaRowNotInstalled<'_> {
    fn domain_kind(&self) -> &'static str {
        "nodedb.quota_row_not_installed"
    }

    fn grouping_key(&self) -> String {
        // Cause + scope name the bug; the ids are the occurrence, so a boot
        // that skips a thousand rows files one report.
        format!("cause={};scope={}", self.cause, self.scope)
    }

    fn to_json(&self) -> Value {
        json!({
            "cause": self.cause,
            "scope": self.scope,
            "database_id": self.database_id,
            "tenant_id": self.tenant_id,
            "detail": self.detail,
            "why_fatal": "the admission registry, memory governor, and maintenance CPU \
                          budget are rebuilt empty on every start, so a row that never \
                          replays leaves its scope with no connection cap, no memory \
                          ceiling, and no CPU share. SHOW QUOTA keeps reporting the \
                          persisted numbers, so the cap looks armed while nothing \
                          enforces it, and one scope can starve every other",
            "operator_action": "re-run the DDL for the named scope to rewrite and reinstall \
                                 the row — ALTER DATABASE <name> SET QUOTA (...) for a \
                                 database, ALTER TENANT <name> IN DATABASE <db> SET QUOTA \
                                 (...) for a tenant. An undecodable row was written by a \
                                 build with a different record shape; an invalid one holds \
                                 values this build rejects",
        })
    }
}

/// A boot quota replay that could not read the catalog, so no row of that
/// scope reached live enforcement.
pub(in crate::diag) struct QuotaScopeReplayAborted<'a> {
    /// Scope whose listing failed (`database`, `tenant`).
    pub scope: &'static str,
    /// What failed, without the per-occurrence detail.
    pub error_class: &'a str,
}

impl DomainContext for QuotaScopeReplayAborted<'_> {
    fn domain_kind(&self) -> &'static str {
        "nodedb.quota_scope_replay_aborted"
    }

    fn grouping_key(&self) -> String {
        // Scope + error class name the bug; nothing else varies per boot.
        format!("scope={};cause={}", self.scope, self.error_class)
    }

    fn to_json(&self) -> Value {
        json!({
            "scope": self.scope,
            "error_class": self.error_class,
            "why_fatal": "the listing failed before any row was read, so every scope of \
                          this kind starts with no connection cap, no memory ceiling, and \
                          no CPU share on this node. Boot continues and SHOW QUOTA still \
                          reports the persisted numbers, so the node accepts unbounded \
                          load while appearing fully configured",
            "operator_action": "this node's system catalog is unreadable for the named \
                                 quota table — check the data directory for a truncated or \
                                 permission-denied system.redb before serving traffic, then \
                                 restart. Every quota of this scope must be re-run as DDL \
                                 if the table cannot be recovered",
        })
    }
}

/// A quota row write or delete that redb refused while applying a committed
/// catalog entry, so this node's durable rows diverge from consensus.
pub(in crate::diag) struct QuotaRowWriteFailed<'a> {
    /// Catalog operation that failed (`write_database_quota`, ...).
    pub operation: &'static str,
    pub database_id: u64,
    /// Tenant the row caps; absent on a database-scope row.
    pub tenant_id: Option<u64>,
    /// What failed, without the per-occurrence detail.
    pub error_class: &'a str,
}

impl DomainContext for QuotaRowWriteFailed<'_> {
    fn domain_kind(&self) -> &'static str {
        "nodedb.quota_row_write_failed"
    }

    fn grouping_key(&self) -> String {
        // Operation + error class name the bug; the ids are the occurrence.
        format!("op={};cause={}", self.operation, self.error_class)
    }

    fn to_json(&self) -> Value {
        json!({
            "operation": self.operation,
            "database_id": self.database_id,
            "tenant_id": self.tenant_id,
            "error_class": self.error_class,
            "why_fatal": "the entry was already committed by consensus, so every other \
                          replica holds the row this node dropped. The DDL returns success \
                          to the client, and the divergence stays invisible until the next \
                          restart replays the catalog and this node comes up enforcing a \
                          stale cap, or none at all",
            "operator_action": "re-run the DDL for the named scope once the underlying redb \
                                 error is cleared — ALTER DATABASE <name> SET QUOTA (...) or \
                                 ALTER TENANT <name> IN DATABASE <db> SET QUOTA (...). Compare \
                                 SHOW QUOTA on this node against a healthy replica first, \
                                 since the two now disagree",
        })
    }
}

/// A replicated per-scope token quota whose stored enforcement mode this
/// build's `QuotaEnforcement::parse` rejects, so the cap never installs.
pub(in crate::diag) struct ScopeQuotaNotInstalled<'a> {
    /// Scope the rejected quota names.
    pub scope_name: &'a str,
    /// Stored enforcement text `QuotaEnforcement::parse` rejected.
    pub enforcement: &'a str,
    /// What the parser reported.
    pub detail: &'a str,
}

impl DomainContext for ScopeQuotaNotInstalled<'_> {
    fn domain_kind(&self) -> &'static str {
        "nodedb.scope_quota_not_installed"
    }

    fn grouping_key(&self) -> String {
        // The rejected spelling names the bug; the scope is the occurrence.
        format!("enforcement={}", self.enforcement)
    }

    fn to_json(&self) -> Value {
        json!({
            "scope_name": self.scope_name,
            "enforcement": self.enforcement,
            "detail": self.detail,
            "why_fatal": "the row is already committed by consensus and durable on this \
                          node, but the token cap never reaches the live QuotaManager, so \
                          this node enforces no limit for the named scope while SHOW QUOTA \
                          reports it as configured",
            "operator_action": "re-run DEFINE QUOTA ON SCOPE for the named scope with an \
                                 enforcement mode this build recognizes (HARD, SOFT, \
                                 THROTTLE, OVERAGE), or upgrade this node to a build that \
                                 parses the stored value",
        })
    }
}

/// A dropped scope whose tenant quota rows could not be scanned, so some of
/// them survive the drop.
pub(in crate::diag) struct QuotaScopePurgeIncomplete<'a> {
    /// Scope being dropped (`database`, `tenant`).
    pub scope: &'static str,
    /// Database being dropped; absent on a tenant drop.
    pub database_id: Option<u64>,
    /// Tenant being dropped; absent on a database drop.
    pub tenant_id: Option<u64>,
    /// What failed, without the per-occurrence detail.
    pub error_class: &'a str,
}

impl DomainContext for QuotaScopePurgeIncomplete<'_> {
    fn domain_kind(&self) -> &'static str {
        "nodedb.quota_scope_purge_incomplete"
    }

    fn grouping_key(&self) -> String {
        // Scope + error class name the bug; the ids are the occurrence.
        format!("scope={};cause={}", self.scope, self.error_class)
    }

    fn to_json(&self) -> Value {
        json!({
            "scope": self.scope,
            "database_id": self.database_id,
            "tenant_id": self.tenant_id,
            "error_class": self.error_class,
            "why_fatal": "the scan names the tenant quota rows the drop must remove, so a \
                          failed scan leaves rows keyed to an id that no longer exists. A \
                          later id reuse inherits caps nobody set, and boot replay installs \
                          them, so the new scope is throttled with no DDL explaining it",
            "operator_action": "clear the underlying redb error, then re-issue the DROP for \
                                 the named scope to rerun the purge. Until it succeeds, \
                                 treat the dropped id as reserved and do not recreate it",
        })
    }
}

#[cfg(test)]
#[path = "quota_tests.rs"]
mod tests;
