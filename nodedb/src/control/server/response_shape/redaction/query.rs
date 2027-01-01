// SPDX-License-Identifier: BUSL-1.1

//! Column-level redaction inputs for SELECT response shaping.
//!
//! Redaction is Control-Plane-only work: it needs the requester's roles, which
//! never cross the SPSC bridge, so it is applied to the decoded result rows
//! rather than inside an engine.
//!
//! [`QueryRedaction`] resolves the two per-query inputs — the requester's
//! roles and the plan's source collections — exactly ONCE. [`RedactionCtx`] is
//! the borrowed view handed to the shaper, and a streaming statement builds one
//! from the same `QueryRedaction` for every batch it shapes, so an early batch
//! can never ship rows a later batch would have redacted.
//!
//! The hooks that consume these inputs live in [`super::shapes`], one per wire
//! shape a client-facing path can deliver.

use nodedb_physical::physical_plan::{GatheredSource, QueryOp, RenamedColumn};

use crate::bridge::envelope::PhysicalPlan;
use crate::control::planner::redaction_refusal::renamed_columns;
use crate::control::security::auth_context::AuthContext;
use crate::control::security::redaction::RedactionStore;
use crate::control::server::response_shape::types::ShapedRow;
use crate::control::server::shared::plan_util::extract_collection;
use nodedb_types::{DatabaseId, QualifiedCollection, TenantId};

/// Everything the redaction hook needs to rewrite one query's result rows.
pub struct RedactionCtx<'a> {
    pub store: &'a RedactionStore,
    pub tenant_id: u64,
    pub roles: &'a [String],
    /// One entry per source collection the plan reads, as
    /// `(qualifier, collection)`. `qualifier` is the prefix that appears on
    /// this collection's keys in a row map — empty for a single-collection
    /// plan, and the join alias (or the collection name when there is no
    /// alias) for each side of a join.
    pub collections: &'a [(String, String)],
    /// The stored columns the rows carry under another name.
    pub renames: &'a [RenamedColumn],
}

impl RedactionCtx<'_> {
    /// Mask one result row of typed cells, under stored and renamed names.
    ///
    /// The renamed cells go first: a rule on the stored name can also match
    /// an alias, and a mask of an already masked cell reveals nothing.
    pub fn mask_row(&self, row: &mut ShapedRow) {
        self.store.apply_query_row_typed(
            self.tenant_id,
            self.roles,
            self.collections,
            self.renames,
            row,
        );
    }

    /// [`Self::mask_row`] for a row of JSON cells.
    pub fn mask_json_row(&self, row: &mut serde_json::Map<String, serde_json::Value>) {
        self.store.apply_query_row(
            self.tenant_id,
            self.roles,
            self.collections,
            self.renames,
            row,
        );
    }
}

/// The per-query redaction inputs, resolved once and owned.
///
/// Owned rather than borrowed because a lazy streaming response outlives the
/// handler frame that resolved it: the row generator moves this in and hands
/// out a [`RedactionCtx`] per batch.
#[derive(Clone, Debug)]
pub struct QueryRedaction {
    tenant_id: u64,
    roles: Vec<String>,
    collections: Vec<(String, String)>,
    renames: Vec<RenamedColumn>,
}

impl QueryRedaction {
    /// Resolve the redaction inputs for a statement reading `plan`. Its
    /// sources are [`mask_source_collections`].
    ///
    /// `database_id` is the statement's database: a provider relation (a
    /// continuous aggregate or catalog table) is named bare on the plan, and
    /// its rules are keyed on the name qualified for that database.
    pub fn for_plan(
        tenant_id: TenantId,
        database_id: DatabaseId,
        auth: &AuthContext,
        plan: &PhysicalPlan,
    ) -> Self {
        Self::for_plans(tenant_id, auth, [(plan, database_id)])
    }

    /// Resolve the redaction inputs for a statement whose rows come from
    /// several plans (clone/gateway merges, Calvin batches).
    ///
    /// The union of every plan's mask sources is used, so a column is redacted
    /// whichever plan produced the row it sits in. A set operation inside a
    /// plan masks its own rows, so it adds no source.
    ///
    /// Each plan comes with the database its task runs in, which qualifies the
    /// provider relations it reads.
    pub fn for_plans<'p, I>(tenant_id: TenantId, auth: &AuthContext, plans: I) -> Self
    where
        I: IntoIterator<Item = (&'p PhysicalPlan, DatabaseId)>,
    {
        let mut collections: Vec<(String, String)> = Vec::new();
        let mut renames: Vec<RenamedColumn> = Vec::new();
        for (plan, database_id) in plans {
            if !auth.roles.is_empty() {
                renames.extend(plan_renames(plan, database_id));
            }
            for source in mask_source_collections(plan, database_id) {
                if !collections.contains(&source) {
                    collections.push(source);
                }
            }
        }
        Self {
            renames,
            ..Self::for_collections(tenant_id, auth, collections)
        }
    }

    /// Resolve the redaction inputs from an already-known source list.
    ///
    /// Used by producers with no `PhysicalPlan` in scope (the ClusterArray
    /// coordinator path, and the RESP surface, whose selected collection is the
    /// one every command in the session reads), which know their collection
    /// directly.
    pub fn for_collections(
        tenant_id: TenantId,
        auth: &AuthContext,
        collections: Vec<(String, String)>,
    ) -> Self {
        Self::new(tenant_id, auth.roles.clone(), collections)
    }

    /// Assemble from already-extracted roles and sources.
    pub fn new(
        tenant_id: TenantId,
        roles: Vec<String>,
        collections: Vec<(String, String)>,
    ) -> Self {
        Self {
            tenant_id: tenant_id.as_u64(),
            roles,
            collections,
            renames: Vec::new(),
        }
    }

    /// True when this statement can never redact anything — no roles to match
    /// a policy against, or no source collection to key one on.
    pub fn is_inert(&self) -> bool {
        self.roles.is_empty() || self.collections.is_empty()
    }

    /// True when at least one source collection carries a rule for the
    /// requester's roles.
    ///
    /// Answers "could this statement's rows be rewritten at all?" without
    /// touching a row. Callers that must rewrite an encoded value in place
    /// (rather than a decoded row map) use this to leave the encoded bytes
    /// strictly untouched when no policy exists — see
    /// [`super::shapes::redact_stored_value_bytes`].
    pub fn has_any_rule(&self, store: &RedactionStore) -> bool {
        !self.is_inert()
            && self.collections.iter().any(|(_, collection)| {
                store.has_any_rule_for_collection(self.tenant_id, collection, &self.roles)
            })
    }

    /// True when a rule covers `field` on any of this statement's sources.
    ///
    /// Used by delivery paths that return a single named value computed from a
    /// stored field, where masking the result would report a value the row does
    /// not hold: they refuse instead of rewriting.
    pub fn field_has_rule(&self, store: &RedactionStore, field: &str) -> bool {
        !self.roles.is_empty()
            && self.collections.iter().any(|(_, collection)| {
                store.has_rule_for_field(self.tenant_id, collection, &self.roles, field)
            })
    }

    /// Borrow these inputs together with `store` as the shaper's hook input.
    pub fn ctx<'a>(&'a self, store: &'a RedactionStore) -> RedactionCtx<'a> {
        RedactionCtx {
            store,
            tenant_id: self.tenant_id,
            roles: &self.roles,
            collections: &self.collections,
            renames: &self.renames,
        }
    }
}

/// The stored columns `plan` emits under another name.
///
/// The names come from the plan's serialized expressions. The refusal check
/// decodes the same bytes before dispatch and fails the statement when they
/// do not decode, so no rows exist for a plan that fails here.
fn plan_renames(plan: &PhysicalPlan, database_id: DatabaseId) -> Vec<RenamedColumn> {
    renamed_columns(plan, database_id).unwrap_or_else(|error| {
        tracing::error!(%error, "a dispatched plan holds expressions that do not decode");
        Vec::new()
    })
}

/// The source collections a plan reads, as `(qualifier, collection)`.
///
/// `qualifier` is the prefix the executor puts on that source's columns in a
/// result row: empty for a single-collection plan, the alias (or collection
/// name) per side for a join or LATERAL.
///
/// This deliberately does NOT use `extract_collection` alone: that helper
/// reports only the LEFT side of a join, which would leave every right-side
/// column unredacted.
///
/// A named provider relation is a source too: its rows reach the result like
/// a collection's, and its rules are keyed on its name qualified for
/// `database_id`.
pub fn plan_source_collections(
    plan: &PhysicalPlan,
    database_id: DatabaseId,
) -> Vec<(String, String)> {
    let mut out = Vec::new();
    collect_sources(plan, database_id, "", SetOpSources::Include, &mut out);
    out
}

/// The source collections whose rules mask the result rows of `plan`, as
/// `(qualifier, collection)`.
///
/// A set operation masks its branch rows itself when it resolves, before
/// their computed columns evaluate, as a plain SELECT masks before it
/// stamps. So its subtree adds no source here, and no cell of its rows is
/// masked twice. Every other node adds the sources
/// [`plan_source_collections`] reports.
pub fn mask_source_collections(
    plan: &PhysicalPlan,
    database_id: DatabaseId,
) -> Vec<(String, String)> {
    let mut out = Vec::new();
    collect_sources(plan, database_id, "", SetOpSources::Skip, &mut out);
    out
}

/// Whether a source walk descends into set-operation branches.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SetOpSources {
    /// Report every branch's sources: the reads a refusal check judges.
    Include,
    /// Report none: the set operation masked its own rows.
    Skip,
}

/// Walk `plan`, attributing each source it reads to `qualifier`.
///
/// Only the relational [`QueryOp`]s can introduce a second source or rename a
/// qualifier; every other plan reads at most one collection, and resolving
/// that is delegated to `extract_collection`, whose match over `PhysicalPlan`
/// is exhaustive — so a new plan variant still forces a decision there.
fn collect_sources(
    plan: &PhysicalPlan,
    db: DatabaseId,
    qualifier: &str,
    set_ops: SetOpSources,
    out: &mut Vec<(String, String)>,
) {
    if let PhysicalPlan::Query(op) = plan {
        match op {
            QueryOp::ProviderScan {
                provider: Some(name),
                ..
            } => {
                push_source(out, qualifier, QualifiedCollection::new(db, name).as_str());
                return;
            }
            // Rows the coordinator gathered from a child plan come from the
            // collections that child read, named qualified for the read's
            // database. They are attributed to this scan's qualifier: under
            // a join side that is the side's, and at the root the rows keep
            // whatever keys the child gave them, which the masking pass
            // matches by bare name when it cannot attribute them.
            QueryOp::ProviderScan {
                provider: None,
                sources,
                ..
            } => {
                for source in sources {
                    match source {
                        GatheredSource::Collection(collection) => {
                            push_source(out, qualifier, collection)
                        }
                        // Constant rows carry no stored column to mask. A
                        // renamed column is masked by `RenamedColumn`.
                        GatheredSource::Tenant
                        | GatheredSource::Renamed(_)
                        | GatheredSource::MergedJoin(_) => {}
                    }
                }
                return;
            }
            // A join side's rows may come from a resolved child plan
            // (`*_input`) or from a local scan of `*_collection`. The side's
            // qualifier prefixes its columns either way.
            QueryOp::HashJoin {
                left_collection,
                right_collection,
                left_alias,
                right_alias,
                left_input,
                right_input,
                ..
            } => {
                let left = left_alias.as_deref().unwrap_or(left_collection.as_str());
                collect_side(
                    left_collection,
                    left_input.as_deref(),
                    db,
                    left,
                    set_ops,
                    out,
                );
                let right = right_alias.as_deref().unwrap_or(right_collection.as_str());
                collect_side(
                    right_collection,
                    right_input.as_deref(),
                    db,
                    right,
                    set_ops,
                    out,
                );
                return;
            }
            // Neither variant carries an alias, so the collection name is the
            // qualifier. A side that only embeds a child plan has none, and
            // the child's collections are its sources.
            QueryOp::NestedLoopJoin {
                left_collection,
                right_collection,
                left_input,
                right_input,
                ..
            }
            | QueryOp::SortMergeJoin {
                left_collection,
                right_collection,
                left_input,
                right_input,
                ..
            } => {
                let (left, right) = (left_collection.as_str(), right_collection.as_str());
                collect_side(
                    left_collection,
                    left_input.as_deref(),
                    db,
                    left,
                    set_ops,
                    out,
                );
                collect_side(
                    right_collection,
                    right_input.as_deref(),
                    db,
                    right,
                    set_ops,
                    out,
                );
                return;
            }
            QueryOp::LateralTopK {
                outer_plan,
                outer_alias,
                inner_collection,
                lateral_alias,
                ..
            }
            | QueryOp::LateralLoop {
                outer_plan,
                outer_alias,
                inner_collection,
                lateral_alias,
                ..
            } => {
                collect_child(outer_plan, db, outer_alias, set_ops, out);
                push_source(out, lateral_alias, inner_collection.as_str());
                return;
            }
            QueryOp::Exchange(exchange) => {
                collect_sources(&exchange.child, db, qualifier, set_ops, out);
                return;
            }
            QueryOp::UnbudgetedScan(inner) => {
                collect_sources(inner, db, qualifier, set_ops, out);
                return;
            }
            QueryOp::PostProcess { input, .. } => {
                collect_sources(input, db, qualifier, set_ops, out);
                return;
            }
            // Every set-operation branch contributes rows under the same
            // derived-table qualifier. A mask walk skips them: the set
            // operation masks its own rows when it resolves.
            QueryOp::SetOp { inputs, .. } => {
                if set_ops == SetOpSources::Include {
                    for input in inputs {
                        collect_sources(input, db, qualifier, set_ops, out);
                    }
                }
                return;
            }
            QueryOp::Aggregate {
                collection, input, ..
            }
            | QueryOp::PartialAggregateState {
                collection, input, ..
            } => {
                push_source(out, qualifier, collection.as_str());
                if let Some(child) = input {
                    collect_sources(child, db, qualifier, set_ops, out);
                }
                return;
            }
            // Each reads at most the single collection `extract_collection`
            // reports, resolved below.
            QueryOp::PartialAggregate { .. }
            | QueryOp::ShuffleJoinConsume { .. }
            | QueryOp::ShuffleAggregateConsume { .. }
            | QueryOp::FacetCounts { .. }
            | QueryOp::RecursiveScan { .. }
            | QueryOp::RecursiveValue { .. } => {}
        }
    }

    if let Some(collection) = extract_collection(plan) {
        push_source(out, qualifier, collection);
    }
}

/// Record the sources of the join side that `qualifier` names.
///
/// A side that only embeds a child plan has an empty `collection`. That is no
/// source: recorded, it owns the side's columns and has no rule, and every
/// rule of the collections behind the child is lost.
fn collect_side(
    collection: &QualifiedCollection,
    child: Option<&PhysicalPlan>,
    db: DatabaseId,
    qualifier: &str,
    set_ops: SetOpSources,
    out: &mut Vec<(String, String)>,
) {
    if !collection.as_str().is_empty() {
        push_source(out, qualifier, collection.as_str());
    }
    if let Some(child) = child {
        collect_child(child, db, qualifier, set_ops, out);
    }
}

/// Record the sources of `child`, whose rows a join qualifies by `qualifier`.
///
/// A child that joins relations of its own names each by its own qualifier,
/// while the outer join keys the same columns by `qualifier`. So each of its
/// collections is recorded under both. Two collections under one qualifier
/// leave a column unattributed, and the masking pass then applies any rule
/// that names it.
fn collect_child(
    child: &PhysicalPlan,
    db: DatabaseId,
    qualifier: &str,
    set_ops: SetOpSources,
    out: &mut Vec<(String, String)>,
) {
    let mut inner = Vec::new();
    collect_sources(child, db, qualifier, set_ops, &mut inner);
    for (own, collection) in &inner {
        push_source(out, own, collection);
        if !qualifier.is_empty() {
            push_source(out, qualifier, collection);
        }
    }
}

fn push_source(out: &mut Vec<(String, String)>, qualifier: &str, collection: &str) {
    if out
        .iter()
        .any(|(q, c)| q.as_str() == qualifier && c.as_str() == collection)
    {
        return;
    }
    out.push((qualifier.to_string(), collection.to_string()));
}

#[cfg(test)]
#[path = "query_tests.rs"]
mod tests;
