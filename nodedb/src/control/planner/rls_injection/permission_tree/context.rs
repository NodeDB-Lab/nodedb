// SPDX-License-Identifier: BUSL-1.1

//! The permission-cache and identity inputs every permission-tree arm keys on.
//!
//! Each engine module receives a [`PermCtx`] and resolves one of exactly three
//! outcomes per plan variant: filter the op down to the caller's permitted
//! subtree, refuse the plan because its result cannot carry that filter, or
//! no-op because the op is not a collection-scoped data operation.
//!
//! Two things separate this pass from the row-level-security pass that shares
//! this directory. It is a subtree filter rather than a row policy, so the
//! predicate it injects is always `resource_column IN (<accessible ids>)`
//! computed from the resource hierarchy. And it carries three levels rather
//! than one: a read is filtered down to the readable subtree, while a write or
//! a delete is checked against `write_level` / `delete_level` — which is why
//! write operations are decided here instead of being left to a separate
//! write-path check the way the RLS pass leaves them.

use std::collections::{BTreeSet, HashMap};

use crate::bridge::scan_filter::{FilterOp, ScanFilter};
use crate::control::security::auth_context::AuthContext;
use crate::control::security::permission_tree::resolver::accessible_resources;
use crate::control::security::permission_tree::{
    PermissionCache, PermissionTreeDef, TreeKey, TreeScope,
};
use crate::types::TenantId;

use super::super::filters::merge_filters;

/// Which threshold of the tree definition an operation must clear.
#[derive(Clone, Copy)]
pub(super) enum PermTreeLevel {
    Read,
    Write,
    Delete,
}

impl PermTreeLevel {
    /// The level name this operation is measured against.
    fn required_in(self, def: &PermissionTreeDef) -> &str {
        match self {
            Self::Read => &def.read_level,
            Self::Write => &def.write_level,
            Self::Delete => &def.delete_level,
        }
    }
}

/// Permission cache plus the requester's database, tenant, and authenticated
/// identity.
///
/// A superuser bypasses permission-tree filtering entirely, so [`PermCtx::new`]
/// returns `None` for one and no walk runs at all — no arm has to restate the
/// bypass. The "this collection has no permission tree" early-out lives in the
/// methods below, so no arm restates that either.
pub(super) struct PermCtx<'a> {
    cache: &'a PermissionCache,
    tenant_id: u64,
    auth: &'a AuthContext,
    /// The database the task runs in. Every tree lookup resolves in it, and
    /// bare op-carried collection names (e.g. `AlgoParams.collection`) are
    /// qualified against it.
    pub(super) database_id: nodedb_types::DatabaseId,
}

impl<'a> PermCtx<'a> {
    /// Build the context for one task, or `None` when the caller is a
    /// superuser and the whole pass is bypassed.
    pub(super) fn new(
        cache: &'a PermissionCache,
        tenant_id: u64,
        auth: &'a AuthContext,
        database_id: nodedb_types::DatabaseId,
    ) -> Option<Self> {
        if auth.is_superuser() {
            return None;
        }
        Some(Self {
            cache,
            tenant_id,
            auth,
            database_id,
        })
    }

    /// AND the caller's permitted subtree into a filter slot of the plan.
    ///
    /// `slot` is whichever predicate the handler evaluates against the rows
    /// this operation produces or acts on: a storage-pushdown `filters` field
    /// or a dedicated post-fetch `rls_filters` field. The bytes are merged
    /// rather than replaced because this pass runs after RLS injection, which
    /// can already own the slot.
    ///
    /// An identity with no accessible resource yields `IN ()`, which matches
    /// nothing — the caller sees an empty result rather than an error, exactly
    /// as a row outside their subtree is invisible rather than reported.
    pub(super) fn filter_into(
        &self,
        collection: &nodedb_types::QualifiedCollection,
        level: PermTreeLevel,
        slot: &mut Vec<u8>,
    ) -> crate::Result<()> {
        let Some((scope, def)) = self.tree_def(collection)? else {
            return Ok(());
        };
        let accessible = self.accessible(scope, def, level);
        let (_, filter_bytes) = build_subtree_filter(&def.resource_column, accessible)?;
        merge_filters(slot, &filter_bytes)
    }

    /// Require `level` access and merge `resource_column IN (<accessible>)`
    /// into `slot` so downstream write/delete gates evaluate every target row.
    ///
    /// Rejects upfront when the identity holds no accessible resource at
    /// `level` on `collection`.
    pub(super) fn merge_write_check(
        &self,
        collection: &nodedb_types::QualifiedCollection,
        level: PermTreeLevel,
        slot: &mut nodedb_types::RlsWriteCheck,
    ) -> crate::Result<()> {
        let Some((scope, def)) = self.tree_def(collection)? else {
            return Ok(());
        };
        let accessible = self.non_empty_accessible(collection, scope, def, level)?;
        let (_, filter_bytes) = build_subtree_filter(&def.resource_column, accessible)?;
        merge_bytes_into_write_check(slot, &filter_bytes)
    }

    /// Merge a single tree write predicate across a batch of resolved mutations
    /// that share one `rls_write_check` slot. Refuses when governed mutations
    /// span distinct `(resource_column, accessible)` subtrees.
    pub(super) fn merge_resolved_write_check<'b>(
        &self,
        items: impl IntoIterator<Item = (&'b nodedb_types::QualifiedCollection, PermTreeLevel)>,
        slot: &mut nodedb_types::RlsWriteCheck,
    ) -> crate::Result<()> {
        let mut unified: Option<(String, Vec<String>, Vec<u8>)> = None;
        for (collection, level) in items {
            let Some((scope, def)) = self.tree_def(collection)? else {
                continue;
            };
            let mut accessible = self.non_empty_accessible(collection, scope, def, level)?;
            accessible.sort();
            accessible.dedup();
            match &unified {
                Some((col, ids, _)) if col == &def.resource_column && ids == &accessible => {}
                Some(_) => {
                    return Err(crate::Error::PolicyUnenforceable {
                        detail: format!(
                            "permission tree on '{collection}' cannot combine incompatible \
                             subtree checks into a single resolved write slot"
                        ),
                    });
                }
                None => {
                    let (_, bytes) =
                        build_subtree_filter(&def.resource_column, accessible.clone())?;
                    unified = Some((def.resource_column.clone(), accessible, bytes));
                }
            }
        }
        if let Some((_, _, filter_bytes)) = unified {
            merge_bytes_into_write_check(slot, &filter_bytes)?;
        }
        Ok(())
    }

    /// Admit a MessagePack/JSON row image against `resource_column IN accessible`.
    ///
    /// When `fallback_id` is provided and `def.resource_column` equals
    /// [`nodedb_types::DEFAULT_IDENTITY_COLUMN`] while absent from the decoded
    /// object, `fallback_id` supplies the identity (mirroring KV/Document row
    /// admission). Decoding failures or missing resource columns fail closed.
    pub(super) fn admit_write_msgpack_image(
        &self,
        collection: &nodedb_types::QualifiedCollection,
        level: PermTreeLevel,
        fallback_id: Option<&[u8]>,
        image: &[u8],
    ) -> crate::Result<()> {
        let Some((scope, def)) = self.tree_def(collection)? else {
            return Ok(());
        };
        let accessible = self.non_empty_accessible(collection, scope, def, level)?;
        let (filter, _) = build_subtree_filter(&def.resource_column, accessible)?;
        let Ok(nodedb_types::Value::Object(mut map)) =
            crate::data::executor::response_codec::decode_row_body(image)
        else {
            return Err(self.rejected_write_image(collection, def, level));
        };
        inject_fallback_identity(&mut map, &def.resource_column, fallback_id);
        let doc = nodedb_types::Value::Object(map);
        admit_doc_against_filter(
            &filter,
            &doc,
            &self.rejected_write_image(collection, def, level),
        )
    }

    /// Admit a vector-primary `zerompk`-encoded `HashMap<String, Value>` payload
    /// against `resource_column IN accessible`, matching both exact and
    /// ASCII-lowercased sidecar keys.
    pub(super) fn admit_write_value_map_image(
        &self,
        collection: &nodedb_types::QualifiedCollection,
        level: PermTreeLevel,
        fallback_pk: Option<&[u8]>,
        payload: &[u8],
    ) -> crate::Result<()> {
        let Some((scope, def)) = self.tree_def(collection)? else {
            return Ok(());
        };
        let accessible = self.non_empty_accessible(collection, scope, def, level)?;
        let (filter, _) = build_subtree_filter(&def.resource_column, accessible)?;
        let Ok(fields) = zerompk::from_msgpack::<HashMap<String, nodedb_types::Value>>(payload)
        else {
            return Err(self.rejected_write_image(collection, def, level));
        };
        let mut normalized: HashMap<String, nodedb_types::Value> = fields
            .into_iter()
            .map(|(k, v)| (k.to_ascii_lowercase(), v))
            .collect();
        let lower_col = def.resource_column.to_ascii_lowercase();
        if !normalized.contains_key(&lower_col)
            && def.resource_column == nodedb_types::DEFAULT_IDENTITY_COLUMN
            && let Some(pk) = fallback_pk
            && !pk.is_empty()
            && let Ok(pk_str) = std::str::from_utf8(pk)
        {
            normalized.insert(
                lower_col.clone(),
                nodedb_types::Value::String(pk_str.to_owned()),
            );
        }
        let mut check_map = HashMap::with_capacity(1);
        if let Some(val) = normalized.remove(&lower_col) {
            check_map.insert(def.resource_column.clone(), val);
        }
        let doc = nodedb_types::Value::Object(check_map);
        admit_doc_against_filter(
            &filter,
            &doc,
            &self.rejected_write_image(collection, def, level),
        )
    }

    /// Require the identity to hold `level` on at least one resource of the
    /// collection's tree (for index overlays that carry no resource column).
    pub(super) fn authorize(
        &self,
        collection: &nodedb_types::QualifiedCollection,
        level: PermTreeLevel,
    ) -> crate::Result<()> {
        let Some((scope, def)) = self.tree_def(collection)? else {
            return Ok(());
        };
        let _ = self.non_empty_accessible(collection, scope, def, level)?;
        Ok(())
    }

    /// Accessible sorted resource ids for `(collection, level)` when governed.
    pub(super) fn accessible_set(
        &self,
        collection: &nodedb_types::QualifiedCollection,
        level: PermTreeLevel,
    ) -> crate::Result<Option<BTreeSet<String>>> {
        let Some((scope, def)) = self.tree_def(collection)? else {
            return Ok(None);
        };
        Ok(Some(
            self.accessible(scope, def, level).into_iter().collect(),
        ))
    }

    fn non_empty_accessible(
        &self,
        collection: &nodedb_types::QualifiedCollection,
        scope: TreeScope,
        def: &PermissionTreeDef,
        level: PermTreeLevel,
    ) -> crate::Result<Vec<String>> {
        let accessible = self.accessible(scope, def, level);
        if accessible.is_empty() {
            let required = level.required_in(def);
            return Err(crate::Error::RejectedAuthz {
                tenant_id: TenantId::new(self.tenant_id),
                resource: format!(
                    "permission tree on '{collection}': user has no '{required}' access"
                ),
            });
        }
        Ok(accessible)
    }

    fn rejected_write_image(
        &self,
        collection: &nodedb_types::QualifiedCollection,
        def: &PermissionTreeDef,
        level: PermTreeLevel,
    ) -> crate::Error {
        let required = level.required_in(def);
        crate::Error::RejectedAuthz {
            tenant_id: TenantId::new(self.tenant_id),
            resource: format!(
                "permission tree on '{collection}': resource outside '{required}' subtree"
            ),
        }
    }

    /// Refuse the plan while a permission tree governs `collection`.
    ///
    /// `why` completes the sentence "…is not supported with this operation:
    /// {why}", so it must state what the result carries instead of filterable
    /// rows and why the subtree filter cannot be evaluated against it.
    pub(super) fn refuse_if_tree(
        &self,
        collection: &nodedb_types::QualifiedCollection,
        why: &str,
    ) -> crate::Result<()> {
        if collection.as_str().is_empty() || self.tree_def(collection)?.is_none() {
            return Ok(());
        }
        Err(crate::Error::PolicyUnenforceable {
            detail: format!(
                "permission tree on '{collection}' is not supported with this operation: {why}"
            ),
        })
    }

    /// Refuse when any collection of the tenant, in any database, carries a
    /// permission tree.
    ///
    /// Used only where the plan does not name the collection it reads, so the
    /// narrow per-collection question cannot be asked and the plan cannot be
    /// shown to avoid a governed collection. A plan without a collection is
    /// not shown to stay inside its database either, so the question spans
    /// every database. Mirrors the RLS pass's tenant-wide fallback for the
    /// same shapes.
    pub(super) fn refuse_if_any_tree(&self, why: &str) -> crate::Result<()> {
        if !self.cache.has_tree_defs_for_tenant(self.tenant_id) {
            return Ok(());
        }
        Err(crate::Error::PolicyUnenforceable {
            detail: format!(
                "a permission tree applies to this tenant and the plan names no collection, so \
                 this operation is not supported: {why}"
            ),
        })
    }

    /// The tree governing `collection`, a name qualified for the task's
    /// database, and the scope its hierarchy and grants live in.
    ///
    /// A name not qualified for that database cannot be resolved. While the
    /// tenant has a tree that is an error, since the name can be governed.
    fn tree_def(
        &self,
        collection: &nodedb_types::QualifiedCollection,
    ) -> crate::Result<Option<(TreeScope, &'a PermissionTreeDef)>> {
        let key =
            match TreeKey::from_qualified(self.database_id, self.tenant_id, collection.as_str()) {
                Ok(key) => key,
                Err(_) if !self.cache.has_tree_defs_for_tenant(self.tenant_id) => return Ok(None),
                Err(e) => return Err(e),
            };
        Ok(self.cache.get_tree_def(&key).map(|def| (key.scope, def)))
    }

    /// Resource ids this identity holds at least `level` on.
    fn accessible(
        &self,
        scope: TreeScope,
        def: &PermissionTreeDef,
        level: PermTreeLevel,
    ) -> Vec<String> {
        accessible_resources(
            self.cache,
            def,
            scope,
            &self.auth.id,
            &self.auth.roles,
            level.required_in(def),
        )
    }
}

fn build_subtree_filter(
    resource_column: &str,
    accessible: Vec<String>,
) -> crate::Result<(ScanFilter, Vec<u8>)> {
    let filter = ScanFilter {
        field: resource_column.to_owned(),
        op: FilterOp::In,
        value: nodedb_types::Value::Array(
            accessible
                .into_iter()
                .map(nodedb_types::Value::String)
                .collect(),
        ),
        clauses: Vec::new(),
        expr: None,
    };
    let bytes =
        zerompk::to_msgpack_vec(&vec![filter.clone()]).map_err(|e| crate::Error::PlanError {
            detail: format!("permission tree filter serialization: {e}"),
        })?;
    Ok((filter, bytes))
}

fn merge_bytes_into_write_check(
    slot: &mut nodedb_types::RlsWriteCheck,
    filter_bytes: &[u8],
) -> crate::Result<()> {
    match slot {
        nodedb_types::RlsWriteCheck::Predicate(existing) => merge_filters(existing, filter_bytes),
        nodedb_types::RlsWriteCheck::NoPolicyApplies
        | nodedb_types::RlsWriteCheck::AlreadyDecidedElsewhere
        | nodedb_types::RlsWriteCheck::DecidedEarlierInRequest
        | nodedb_types::RlsWriteCheck::SystemInternalCollection
        | nodedb_types::RlsWriteCheck::PendingInjection => {
            *slot = nodedb_types::RlsWriteCheck::Predicate(filter_bytes.to_vec());
            Ok(())
        }
    }
}

fn inject_fallback_identity(
    map: &mut HashMap<String, nodedb_types::Value>,
    resource_column: &str,
    fallback_id: Option<&[u8]>,
) {
    if !map.contains_key(resource_column)
        && resource_column == nodedb_types::DEFAULT_IDENTITY_COLUMN
        && let Some(raw) = fallback_id
        && !raw.is_empty()
    {
        let id = String::from_utf8_lossy(raw).into_owned();
        map.insert(resource_column.to_owned(), nodedb_types::Value::String(id));
    }
}

fn admit_doc_against_filter(
    filter: &ScanFilter,
    doc: &nodedb_types::Value,
    err: &crate::Error,
) -> crate::Result<()> {
    let crs = nodedb_crs::CrsContext::builtin_only();
    let passed = ScanFilter::all_truth(std::slice::from_ref(filter), doc, &crs)
        .is_ok_and(|truth| nodedb_query::Edge::Policy.admits(truth));
    if passed {
        Ok(())
    } else {
        Err(match err {
            crate::Error::RejectedAuthz {
                tenant_id,
                resource,
            } => crate::Error::RejectedAuthz {
                tenant_id: *tenant_id,
                resource: resource.clone(),
            },
            other => crate::Error::Internal {
                detail: other.to_string(),
            },
        })
    }
}
