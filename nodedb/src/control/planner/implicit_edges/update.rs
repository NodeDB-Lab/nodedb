// SPDX-License-Identifier: BUSL-1.1

//! Implicit-edge UPDATE lifecycle: diff the implicit edges surfaced by the OLLP
//! pre-execution scan against the SET-clause overrides and append the minimal
//! `GraphOp::EdgeDelete` / `GraphOp::EdgePut` tasks to keep the mirrored graph
//! edges transactionally consistent with the document write.
//!
//! The edge identity for the diff is `(from, to, label, edge id)` — the same
//! identity the INSERT (`append_implicit_edge_tasks`) and DELETE
//! (`append_implicit_edge_delete_tasks`) paths key on. The edge id derives from
//! the owning document's surrogate, so an UPDATE touches only that document's
//! edge. Edge `weight` is NOT part
//! of that identity, but it IS carried through the recon→diff→EdgePut ripple so a
//! moved or relabeled edge is re-created with the doc's (unchanged) weight rather
//! than silently reverting to the default unit weight — the locked invariant is
//! that an implicit edge must be IDENTICAL to the edge the matching INSERT
//! created.
//!
//! # Weight refresh for a weight-only change
//!
//! A SET that touches `weight` but leaves `_from`/`_to`/`_type` unchanged is
//! identity-equal, so the diff would otherwise be a no-op and leave the stored
//! edge weight stale. The CSR `add_edge_internal` DEDUPS on `(src,label,dst)`
//! and returns early WITHOUT updating the weight, so a bare re-`EdgePut` of the
//! same identity does NOT refresh the CSR weight. We therefore emit an explicit
//! `EdgeDelete(old) + EdgePut(new_weight)` pair for the weight-only case.

use std::collections::{HashMap, HashSet};

use nodedb_physical::physical_task::PhysicalTask;

use super::extract::{implicit_edge_id, resolve_edge_label};
use super::overrides::{EdgeFieldOverrides, FieldUpdate, WeightUpdate};
use super::routed::{EdgeRouteCtx, push_edge_delete, push_edge_put};
use crate::control::planner::calvin::preexec::ScannedEdge;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId, TraceId};

/// The canonical edge identity used for the diff:
/// `(from, to, resolved-label, edge id)`.
type EdgeIdentity = (String, String, String, String);

/// Append the minimal `EdgeDelete` / `EdgePut` tasks to reconcile the mirrored
/// graph edges with an UPDATE's SET clause.
///
/// `edges` are the implicit edges of the matched edge documents (surfaced by
/// the OLLP recon scan); `all_surrogates` is the full matched-document surrogate
/// set (a superset of the edge docs — it also contains non-edge docs that an
/// endpoint-setting UPDATE may turn INTO edges); `overrides` is the parsed SET
/// clause. Emitted ops are deduped so identical `EdgePut` / `EdgeDelete` are not
/// repeated when several rows map to the same edge identity.
///
/// Tenancy/collection identity shared by every task
/// [`append_implicit_edge_update_tasks`] appends.
pub struct EdgeUpdateCtx<'a> {
    pub state: &'a SharedState,
    pub tenant_id: TenantId,
    pub database_id: DatabaseId,
    pub trace_id: TraceId,
    pub collection: &'a str,
}

pub async fn append_implicit_edge_update_tasks(
    ctx: EdgeUpdateCtx<'_>,
    out: &mut Vec<PhysicalTask>,
    edges: &[ScannedEdge],
    all_surrogates: &[u32],
    overrides: &EdgeFieldOverrides,
) -> crate::Result<()> {
    let EdgeUpdateCtx {
        state,
        tenant_id,
        database_id,
        trace_id,
        collection,
    } = ctx;
    let old_by_surrogate: HashMap<u32, &ScannedEdge> =
        edges.iter().map(|e| (e.surrogate, e)).collect();

    // Dedup ledgers so identical ops are emitted at most once.
    let mut deleted: HashSet<EdgeIdentity> = HashSet::new();
    let mut put: HashSet<EdgeIdentity> = HashSet::new();

    // 1. Existing edges: apply overrides, diff old-vs-new identity.
    for old in edges {
        // An unbound surrogate owns no implicit edge, as in `extract_edge`.
        if old.surrogate == 0 {
            continue;
        }
        let new_from = apply_override(&overrides.from, Some(old.from.as_str()));
        let new_to = apply_override(&overrides.to, Some(old.to.as_str()));
        // Label: Unchanged preserves the doc's raw `_type` (which may be absent
        // → default "edge"); Set overrides it; Cleared falls back to default.
        let new_label_raw = match &overrides.label {
            FieldUpdate::Unchanged => old.label.clone(),
            FieldUpdate::Set(s) => Some(s.clone()),
            FieldUpdate::Cleared => None,
        };
        // Weight is NOT part of the identity, but the re-created edge must carry
        // it: Unchanged keeps the doc's (scanned) weight; Set overrides it;
        // Cleared reverts to default unit weight (`None`).
        let new_weight: Option<f64> = match &overrides.weight {
            WeightUpdate::Unchanged => old.weight,
            WeightUpdate::Set(w) => Some(*w),
            WeightUpdate::Cleared => None,
        };

        let old_identity = scanned_identity(old);

        // The new edge exists only when BOTH endpoints survive.
        let new_identity: Option<EdgeIdentity> = match (new_from, new_to) {
            (Some(f), Some(t)) => Some((
                f,
                t,
                resolve_edge_label(new_label_raw.as_deref()),
                old_identity.3.clone(),
            )),
            _ => None,
        };

        if new_identity.as_ref() == Some(&old_identity) {
            // Identity unchanged. If `weight` changed (Set/Cleared), the stored
            // edge weight is now stale and a bare re-EdgePut would NOT refresh it
            // (the CSR dedups on identity and ignores the second put's
            // properties), so emit an explicit EdgeDelete(old)+EdgePut(new) pair
            // to force the weight through. A truly unchanged weight is a no-op.
            let weight_changed = !matches!(overrides.weight, WeightUpdate::Unchanged);
            if weight_changed && deleted.insert(old_identity.clone()) {
                push_edge_delete(
                    EdgeRouteCtx {
                        state,
                        tenant_id,
                        database_id,
                        trace_id,
                        collection,
                        src: &old_identity.0,
                        dst: &old_identity.1,
                        edge_id: &old_identity.3,
                    },
                    out,
                    old_identity.2.clone(),
                )
                .await?;
                put.insert(old_identity.clone());
                push_edge_put(
                    EdgeRouteCtx {
                        state,
                        tenant_id,
                        database_id,
                        trace_id,
                        collection,
                        src: &old_identity.0,
                        dst: &old_identity.1,
                        edge_id: &old_identity.3,
                    },
                    out,
                    old_identity.2.clone(),
                    new_weight,
                )
                .await?;
            }
            continue;
        }

        // Identity changed (or the edge disappeared): retract the old edge.
        if deleted.insert(old_identity.clone()) {
            push_edge_delete(
                EdgeRouteCtx {
                    state,
                    tenant_id,
                    database_id,
                    trace_id,
                    collection,
                    src: &old_identity.0,
                    dst: &old_identity.1,
                    edge_id: &old_identity.3,
                },
                out,
                old_identity.2.clone(),
            )
            .await?;
        }

        // Install the new edge when it still exists, carrying the doc's weight.
        if let Some(new_identity) = new_identity
            && put.insert(new_identity.clone())
        {
            push_edge_put(
                EdgeRouteCtx {
                    state,
                    tenant_id,
                    database_id,
                    trace_id,
                    collection,
                    src: &new_identity.0,
                    dst: &new_identity.1,
                    edge_id: &new_identity.3,
                },
                out,
                new_identity.2.clone(),
                new_weight,
            )
            .await?;
        }
    }

    // 2. Non-edge docs becoming edges: only when BOTH endpoints are SET to a
    //    literal string (a clean base doc carries neither `_from` nor `_to`, so
    //    `Unchanged`/`Cleared` cannot synthesize an endpoint). The base doc had
    //    no `_type`, so the label is the SET value or the default.
    if let (FieldUpdate::Set(f), FieldUpdate::Set(t)) = (&overrides.from, &overrides.to) {
        let new_label_raw = match &overrides.label {
            FieldUpdate::Set(s) => Some(s.as_str()),
            // Cleared / Unchanged on a clean base doc → default "edge".
            FieldUpdate::Cleared | FieldUpdate::Unchanged => None,
        };
        // The prior weight cannot be recovered here: the base doc was not
        // projected as an edge by the recon scan (it had no `_from`/`_to`), so
        // no `ScannedEdge.weight` exists. Use the SET `weight` value when
        // present, otherwise unit weight.
        let new_weight: Option<f64> = match &overrides.weight {
            WeightUpdate::Set(w) => Some(*w),
            WeightUpdate::Unchanged | WeightUpdate::Cleared => None,
        };
        let label = resolve_edge_label(new_label_raw);

        // Each matched non-edge document owns its own new edge.
        for &surrogate in all_surrogates
            .iter()
            .filter(|s| **s != 0 && !old_by_surrogate.contains_key(*s))
        {
            let identity: EdgeIdentity = (
                f.clone(),
                t.clone(),
                label.clone(),
                implicit_edge_id(surrogate),
            );
            if put.insert(identity.clone()) {
                push_edge_put(
                    EdgeRouteCtx {
                        state,
                        tenant_id,
                        database_id,
                        trace_id,
                        collection,
                        src: &identity.0,
                        dst: &identity.1,
                        edge_id: &identity.3,
                    },
                    out,
                    identity.2.clone(),
                    new_weight,
                )
                .await?;
            }
        }
    }

    Ok(())
}

/// The identity of the implicit edge a scanned document owns.
fn scanned_identity(edge: &ScannedEdge) -> EdgeIdentity {
    (
        edge.from.clone(),
        edge.to.clone(),
        resolve_edge_label(edge.label.as_deref()),
        implicit_edge_id(edge.surrogate),
    )
}

/// Resolve a single endpoint field under its override: `Unchanged` keeps the
/// current value, `Set` replaces it, `Cleared` removes it (`None`).
fn apply_override(update: &FieldUpdate, current: Option<&str>) -> Option<String> {
    match update {
        FieldUpdate::Unchanged => current.map(str::to_string),
        FieldUpdate::Set(s) => Some(s.clone()),
        FieldUpdate::Cleared => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scanned(surrogate: u32, label: Option<&str>) -> ScannedEdge {
        ScannedEdge {
            surrogate,
            from: "a".to_string(),
            to: "b".to_string(),
            label: label.map(str::to_string),
            weight: None,
        }
    }

    #[test]
    fn documents_with_one_triple_own_distinct_edges() {
        let first = scanned_identity(&scanned(1, None));
        let second = scanned_identity(&scanned(2, None));
        assert_eq!(first.0, second.0);
        assert_eq!(first.1, second.1);
        assert_eq!(first.2, second.2);
        assert_ne!(first, second);
        assert_eq!(first, scanned_identity(&scanned(1, Some("edge"))));
    }

    #[test]
    fn apply_override_semantics() {
        assert_eq!(
            apply_override(&FieldUpdate::Unchanged, Some("a")),
            Some("a".to_string())
        );
        assert_eq!(
            apply_override(&FieldUpdate::Set("b".to_string()), Some("a")),
            Some("b".to_string())
        );
        assert_eq!(apply_override(&FieldUpdate::Cleared, Some("a")), None);
    }
}
