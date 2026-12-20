// SPDX-License-Identifier: BUSL-1.1

//! Forensic payloads for catalog and metadata-applier capture sites.

use faultbox::DomainContext;
use faultbox::serde_json::{Value, json};

/// A durable host-side effect failed while applying a committed metadata
/// entry, so the Raft applier stopped without advancing its watermark.
pub(in crate::diag) struct MetadataApplyWedged<'a> {
    pub raft_index: u64,
    pub last_applied_watermark: u64,
    pub entry_kind: &'a str,
    pub error_class: &'a str,
    /// The catalog objects the entry writes, as `<kind> <name>` labels, such
    /// as the collection whose Register a core did not acknowledge.
    pub catalog_objects: &'a [String],
    /// The applier judged this failure deterministic in the entry and the
    /// local state, so re-delivery cannot clear it and the node withdrew from
    /// readiness. `false` means halt-and-retry is still expected to heal.
    pub permanent: bool,
}

impl DomainContext for MetadataApplyWedged<'_> {
    fn domain_kind(&self) -> &'static str {
        "nodedb.metadata_apply_wedged"
    }

    fn grouping_key(&self) -> String {
        // Entry variant + error class name the bug; raft index/watermark are
        // the occurrence and must collapse to one group.
        format!("entry={};cause={}", self.entry_kind, self.error_class)
    }

    fn to_json(&self) -> Value {
        json!({
            "raft_index": self.raft_index,
            "last_applied_watermark": self.last_applied_watermark,
            "entry_kind": self.entry_kind,
            "error_class": self.error_class,
            "catalog_objects": self.catalog_objects,
            "permanent": self.permanent,
            "why_fatal": "the apply loop never advances the watermark past an entry it \
                          could not durably apply; a deterministic failure re-fails on \
                          every re-delivery, so this node's Raft applier is wedged and \
                          callers only see an unrelated-looking lease timeout, never this. \
                          When 'permanent' is true the node has withdrawn from readiness \
                          instead of pretending a retry will heal it",
            "operator_action": "when 'permanent' is false, look for a clearing condition \
                                 (a full disk, redb contention, a subsystem handle not \
                                 installed yet) — the applier resumes on its own once the \
                                 same entry applies cleanly. When it is true, the entry \
                                 and the local state fully determine the failure: inspect \
                                 this node's catalog against the replicated log for the \
                                 named descriptor, since no retry will change the outcome",
        })
    }
}

/// A `catalog_entry::apply_to` call left redb with a parent-replicated
/// primary row missing its `StoredOwner` row (or vice versa), detected
/// right after the entry that created it was applied.
pub(in crate::diag) struct CatalogApplyOrphanRow<'a> {
    /// The `CatalogEntry` variant whose apply produced the orphan.
    pub entry_kind: &'a str,
    /// Object kind of the first orphan found (`collection`, `function`, ...).
    pub orphan_kind: &'a str,
    /// How many orphan rows this apply call left behind.
    pub orphan_count: usize,
}

impl DomainContext for CatalogApplyOrphanRow<'_> {
    fn domain_kind(&self) -> &'static str {
        "nodedb.catalog_apply_orphan_row"
    }

    fn grouping_key(&self) -> String {
        // Entry variant + orphan kind name the bug; orphan count is the
        // occurrence, collapsing a replayed batch to one report per cause.
        format!("entry={};orphan_kind={}", self.entry_kind, self.orphan_kind)
    }

    fn to_json(&self) -> Value {
        json!({
            "entry_kind": self.entry_kind,
            "orphan_kind": self.orphan_kind,
            "orphan_count": self.orphan_count,
            "why_fatal": "the OWNERS redb table is the persistent backing for the in-memory \
                          PermissionStore.owners map; a primary row written without its \
                          owner row (or the reverse) is invisible until the next restart, \
                          when PermissionStore::load_from rebuilds from redb and silently \
                          drops the object's ownership — degrading permission checks with \
                          no error anywhere",
            "operator_action": "the named CatalogEntry variant's apply/<type>.rs::put is \
                                 missing its owner::put_parent_owner call, or a \
                                 sibling delete path is missing the matching removal; fix the \
                                 applier so the primary and owner rows are written or deleted \
                                 in lockstep",
        })
    }
}

/// Consumer-group offsets that a replicated topic or group deletion could not
/// clear on this node, so a recreated stream resumes from a stale cursor.
pub(in crate::diag) struct ConsumerGroupOffsetsRetained<'a> {
    pub database_id: u64,
    pub tenant_id: u64,
    /// Stream the group consumed.
    pub stream: &'a str,
    /// Group whose cursors survived.
    pub group: &'a str,
    /// Offset-store call that failed (`delete_group`).
    pub operation: &'a str,
    /// What failed, without the per-occurrence detail.
    pub error_class: &'a str,
}

impl DomainContext for ConsumerGroupOffsetsRetained<'_> {
    fn domain_kind(&self) -> &'static str {
        "nodedb.consumer_group_offsets_retained"
    }

    fn grouping_key(&self) -> String {
        // Operation + error class name the bug; the ids are the occurrence.
        format!("op={};cause={}", self.operation, self.error_class)
    }

    fn to_json(&self) -> Value {
        json!({
            "database_id": self.database_id,
            "tenant_id": self.tenant_id,
            "stream": self.stream,
            "group": self.group,
            "operation": self.operation,
            "error_class": self.error_class,
            "why_fatal": "the offset store is node-local durable state that the catalog \
                          entry cannot carry. A cursor left behind on this node alone \
                          survives DROP, so recreating the stream or topic makes this \
                          node resume mid-history and silently skip events every other \
                          node delivers",
            "operator_action": "inspect the offset database on this node for the named \
                                 stream and group, and delete the group again once the \
                                 underlying I/O failure clears. A recreated stream must \
                                 not be consumed from this node until then",
        })
    }
}

/// A committed synonym group whose per-node FTS install failed, so this node
/// expands query terms differently from the catalog every node agreed on.
pub(in crate::diag) struct SynonymGroupNotApplied<'a> {
    /// Stage that failed (`put_serialize`, `put_dispatch`, `delete_dispatch`).
    pub stage: &'static str,
    pub database_id: u64,
    pub tenant_id: u64,
    /// Group the entry names.
    pub group: &'a str,
    /// What failed, without the per-occurrence detail.
    pub error_class: &'a str,
}

impl DomainContext for SynonymGroupNotApplied<'_> {
    fn domain_kind(&self) -> &'static str {
        "nodedb.synonym_group_not_applied"
    }

    fn grouping_key(&self) -> String {
        // Stage + error class name the bug; the group identity is the
        // occurrence, so one broken node files one report.
        format!("stage={};cause={}", self.stage, self.error_class)
    }

    fn to_json(&self) -> Value {
        json!({
            "stage": self.stage,
            "database_id": self.database_id,
            "tenant_id": self.tenant_id,
            "group": self.group,
            "error_class": self.error_class,
            "why_fatal": "the catalog row is already committed by consensus, so this node \
                          lists the group in SHOW SYNONYM GROUPS while its FTS backend \
                          never received it. A create that fails here answers a text \
                          query with fewer rows than every other node returns; a drop \
                          that fails here keeps expanding terms the statement removed. \
                          Both answer with no error",
            "operator_action": "re-run the CREATE or DROP SYNONYM GROUP statement once the \
                                 underlying dispatch failure clears. The FTS backend holds \
                                 its own durable copy and no boot seed rebuilds it from the \
                                 catalog, so a restart does not heal this node",
        })
    }
}

/// The collection-GC sweep could not read the collection purge log, so it
/// proposed no retention prune.
pub(in crate::diag) struct PurgeLogPruneNotProposed<'a> {
    /// What failed, without the per-occurrence detail.
    pub error_class: &'a str,
}

impl DomainContext for PurgeLogPruneNotProposed<'_> {
    fn domain_kind(&self) -> &'static str {
        "nodedb.purge_log_prune_not_proposed"
    }

    fn grouping_key(&self) -> String {
        format!("cause={}", self.error_class)
    }

    fn to_json(&self) -> Value {
        json!({
            "error_class": self.error_class,
            "why_fatal": "the purge log keeps rows past retention, so it grows with every \
                          purge, and offline sync clients keep getting per-collection \
                          replays instead of a resync",
            "operator_action": "check the system catalog on this node; the sweep proposes \
                                 the prune again on its next tick",
        })
    }
}

/// A source collection of a permission tree failed to scan during reload
/// and was isolated so healthy trees and unrelated statements can proceed.
pub(in crate::diag) struct PermissionTreeSourceReloadFailed<'a> {
    pub database_id: u64,
    pub tenant_id: u64,
    pub collection: &'a str,
    pub source_kind: &'static str,
    pub error_class: &'a str,
}

impl DomainContext for PermissionTreeSourceReloadFailed<'_> {
    fn domain_kind(&self) -> &'static str {
        "nodedb.permission_tree_source_reload_failed"
    }

    fn grouping_key(&self) -> String {
        format!("kind={};cause={}", self.source_kind, self.error_class)
    }

    fn to_json(&self) -> Value {
        json!({
            "database_id": self.database_id,
            "tenant_id": self.tenant_id,
            "collection": self.collection,
            "source_kind": self.source_kind,
            "error_class": self.error_class,
            "why_fatal": "the failing permission-tree source was omitted from this reload, so \
                          grants or edges carried only by that source remain empty (fail-closed)",
            "operator_action": "verify the named source collection is an active document \
                                 collection and inspect its Data Plane storage health",
        })
    }
}

/// A registry row this node could not read back after a committed apply, so
/// its in-memory registry stays behind the catalog.
pub(in crate::diag) struct RegistryRowUnread<'a> {
    /// Object kind whose row did not read (`custom_type`, `synonym_group`).
    pub object: &'static str,
    /// Why the registry did not follow (`missing_row`, `read_failed`).
    pub cause: &'static str,
    pub database_id: u64,
    /// What failed, without the per-occurrence detail. `none` for a row that
    /// the read found absent.
    pub error_class: &'a str,
}

impl DomainContext for RegistryRowUnread<'_> {
    fn domain_kind(&self) -> &'static str {
        "nodedb.registry_row_unread"
    }

    fn grouping_key(&self) -> String {
        // Object + cause name the bug; the database is the occurrence.
        format!("object={};cause={}", self.object, self.cause)
    }

    fn to_json(&self) -> Value {
        json!({
            "object": self.object,
            "cause": self.cause,
            "database_id": self.database_id,
            "error_class": self.error_class,
            "why_fatal": "the catalog holds the committed row and this node's registry does \
                          not, so the object does not resolve here while every other node \
                          resolves it",
            "operator_action": "clear the catalog read error and restart this node. Boot \
                                loads every row of the catalog into the registry again",
        })
    }
}

#[cfg(test)]
#[path = "catalog_tests.rs"]
mod tests;
