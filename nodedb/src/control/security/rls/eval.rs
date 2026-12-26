// SPDX-License-Identifier: BUSL-1.1

//! RLS predicate evaluation and `$auth.*` substitution.
//!
//! **Read path**: `combined_read_predicate_with_auth` merges all
//! enabled read policies into a single `ScanFilter` list injected
//! into `DocumentScan`.
//!
//! **Write path**: `combined_write_predicate_with_auth` compiles the same
//! policies into filter bytes for the planner's write gate, which evaluates
//! them against the row image a statement is about to persist.
//! `check_write_with_auth` is the ready-made-document form of the same check,
//! used where the post-image is already materialized (CRDT admission).
//! Both deny with `Error::RejectedAuthz`.

use tracing::info;

use crate::control::security::audit::{AuditEmitContext, AuditEmitter, AuditEvent};
use crate::control::security::auth_context::AuthContext;
use crate::control::security::predicate::{PolicyMode, RlsPredicate};
use crate::control::security::predicate_eval::{combine_policies, substitute_to_scan_filters};

use super::store::RlsPolicyStore;
use super::types::RlsPolicy;

impl RlsPolicyStore {
    /// Primary read-path RLS method: substitutes `$auth.*` variables
    /// and returns the combined `ScanFilter` bytes.
    ///
    /// `Ok(Some(bytes))` is the filter set, empty when no read policy
    /// restricts this identity here. `Ok(None)` means deny: a required
    /// `$auth` field is missing. `Err` means the filter set could not be
    /// encoded; the caller must refuse the statement, never treat it as
    /// unrestricted.
    pub fn combined_read_predicate_with_auth(
        &self,
        tenant_id: u64,
        collection: &str,
        auth: &AuthContext,
    ) -> crate::Result<Option<Vec<u8>>> {
        if auth.is_superuser() {
            return Ok(Some(Vec::new()));
        }
        compile_policy_bytes(&self.read_policies(tenant_id, collection), auth)
    }

    /// Compile the collection's write policies into the `ScanFilter` bytes a
    /// write gate evaluates against a row image.
    ///
    /// The write-path twin of [`Self::combined_read_predicate_with_auth`] and
    /// resolved identically — superuser bypass, vacuous policies, the
    /// fail-closed `None` on an unresolvable `$auth.*` reference, and the
    /// `Err` on an unencodable filter set all behave the same — so a
    /// `FOR ALL` policy cannot compile to one predicate for reads and a
    /// different one for writes.
    pub fn combined_write_predicate_with_auth(
        &self,
        tenant_id: u64,
        collection: &str,
        auth: &AuthContext,
    ) -> crate::Result<Option<Vec<u8>>> {
        if auth.is_superuser() {
            return Ok(Some(Vec::new()));
        }
        compile_policy_bytes(&self.write_policies(tenant_id, collection), auth)
    }

    /// Whether any enabled, non-vacuous write policy exists in this tenant.
    ///
    /// For a write plan that names no collection, so the narrow per-collection
    /// question cannot be asked and the write cannot be shown to avoid a
    /// protected collection. A policy with no compiled predicate restricts
    /// nothing, so it is ignored here exactly as the compilers above ignore it.
    pub fn tenant_has_write_policy(&self, tenant_id: u64) -> bool {
        self.all_policies_for_tenant(tenant_id)
            .iter()
            .any(|policy| {
                policy.enabled
                    && policy.compiled_predicate.is_some()
                    && matches!(
                        policy.policy_type,
                        super::types::PolicyType::Write | super::types::PolicyType::All
                    )
            })
    }

    /// Write-path RLS check with `$auth.*` support. Evaluates compiled
    /// write policies respecting `PolicyMode`: all `Restrictive` policies
    /// must pass and (if any `Permissive` policies exist) at least one
    /// `Permissive` policy must pass. Fail-closed on unresolved auth
    /// references.
    ///
    /// Emits `AuditEvent::RlsRejected` via `emitter` on final denial.
    pub fn check_write_with_auth(
        &self,
        tenant_id: u64,
        collection: &str,
        document: &serde_json::Value,
        auth: &AuthContext,
        emitter: &dyn AuditEmitter,
        crs: &nodedb_crs::CrsContext<'_>,
    ) -> crate::Result<()> {
        if auth.is_superuser() {
            return Ok(());
        }

        let policies = self.write_policies(tenant_id, collection);
        let mut restrictive: Vec<(&RlsPolicy, &RlsPredicate)> = Vec::new();
        let mut permissive: Vec<(&RlsPolicy, &RlsPredicate)> = Vec::new();
        for policy in &policies {
            if let Some(ref compiled) = policy.compiled_predicate {
                match policy.mode {
                    PolicyMode::Restrictive => restrictive.push((policy, compiled)),
                    PolicyMode::Permissive => permissive.push((policy, compiled)),
                }
            }
        }
        if restrictive.is_empty() && permissive.is_empty() {
            return Ok(());
        }

        let doc_mp = nodedb_types::json_to_msgpack_or_empty(document);

        // Every restrictive policy must pass.
        for (policy, compiled) in restrictive {
            if let Some(denial) = evaluate_compiled_write(policy, compiled, &doc_mp, auth, crs)? {
                return Err(emit_write_denial(
                    denial, auth, tenant_id, collection, emitter,
                ));
            }
        }

        // If any permissive policies exist, at least one must pass.
        if !permissive.is_empty() {
            let mut first_denial: Option<WriteDenial<'_>> = None;
            for (policy, compiled) in permissive {
                match evaluate_compiled_write(policy, compiled, &doc_mp, auth, crs)? {
                    None => return Ok(()),
                    Some(denial) => {
                        if first_denial.is_none() {
                            first_denial = Some(denial);
                        }
                    }
                }
            }
            if let Some(denial) = first_denial {
                return Err(emit_write_denial(
                    denial, auth, tenant_id, collection, emitter,
                ));
            }
        }

        Ok(())
    }
}

/// Combine `policies` for `auth` and encode the result.
///
/// Empty bytes when no policy carries a predicate or the combination is
/// vacuous. `None` when an `$auth.*` reference cannot be resolved. `Err`
/// when the filter set does not encode: an unencodable policy is an error
/// the caller surfaces, never an empty (admit-all) filter set.
fn compile_policy_bytes(
    policies: &[RlsPolicy],
    auth: &AuthContext,
) -> crate::Result<Option<Vec<u8>>> {
    let compiled_policies: Vec<(RlsPredicate, PolicyMode)> = policies
        .iter()
        .filter_map(|p| p.compiled_predicate.as_ref().map(|c| (c.clone(), p.mode)))
        .collect();
    if compiled_policies.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let Some(all_filters) = combine_policies(&compiled_policies, auth) else {
        return Ok(None);
    };
    if all_filters.is_empty() {
        return Ok(Some(Vec::new()));
    }
    encode_scan_filters(&all_filters).map(Some)
}

/// Encode a filter set for the bridge.
fn encode_scan_filters(
    filters: &[crate::bridge::scan_filter::ScanFilter],
) -> crate::Result<Vec<u8>> {
    zerompk::to_msgpack_vec(&filters).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("RLS filter serialization failed: {e}"),
    })
}

/// Decide one row image against ALREADY-COMPILED write-policy filter bytes.
///
/// For Control-Plane paths that hold a post-image but not the policy store: the
/// planner's plan-time write admission, and the COMMIT-time expanders that
/// rewrite a staged MERGE / `UPDATE ... FROM` into concrete point ops. Those
/// expansions run after the injection pass, so the statement's compiled
/// predicate is the only thing left that can gate their rows — without this the
/// rewrite would launder a governed write into an ungoverned one.
///
/// `image` is the MessagePack row body. Empty `compiled` means no write policy
/// restricts this identity here. Fails closed on an undecodable payload or an
/// evaluation error, so an adversarial predicate cannot become an admitted
/// write by erroring out of the check; the evaluation error is named in the
/// denial.
pub fn admit_compiled_write_image(
    compiled: &[u8],
    image: &[u8],
    tenant_id: u64,
    collection: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    if compiled.is_empty() {
        return Ok(());
    }
    let filters: Vec<crate::bridge::scan_filter::ScanFilter> = zerompk::from_msgpack(compiled)
        .map_err(|error| crate::Error::PlanError {
            detail: format!("RLS write filter deserialization failed: {error}"),
        })?;
    let deny = |detail: String| crate::Error::RejectedAuthz {
        tenant_id: crate::types::TenantId::new(tenant_id),
        resource: format!("RLS write policy on '{collection}' {detail}"),
    };
    match crate::bridge::scan_filter::ScanFilter::all_match_binary(&filters, image, crs) {
        Ok(true) => Ok(()),
        Ok(false) => Err(deny("rejected the row".into())),
        Err(error) => Err(deny(format!("could not be evaluated: {error}"))),
    }
}

/// Evaluate compiled write RLS filters directly against a decoded
/// [`nodedb_types::Value`] image without re-encoding to MessagePack.
/// Fails closed on `False`, `Unknown`, or evaluation errors.
pub fn admit_compiled_write_value(
    compiled: &[u8],
    image: &nodedb_types::Value,
    tenant_id: u64,
    collection: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    if compiled.is_empty() {
        return Ok(());
    }
    let filters: Vec<crate::bridge::scan_filter::ScanFilter> = zerompk::from_msgpack(compiled)
        .map_err(|error| crate::Error::PlanError {
            detail: format!("RLS write filter deserialization failed: {error}"),
        })?;
    let deny = |detail: String| crate::Error::RejectedAuthz {
        tenant_id: crate::types::TenantId::new(tenant_id),
        resource: format!("RLS write policy on '{collection}' {detail}"),
    };
    match crate::bridge::scan_filter::ScanFilter::all_truth(&filters, image, crs) {
        Ok(truth) if nodedb_query::Edge::Policy.admits(truth) => Ok(()),
        Ok(_) => Err(deny("rejected the row".into())),
        Err(error) => Err(deny(format!("could not be evaluated: {error}"))),
    }
}

/// Enforce `rls_write_check` against a sequence of MessagePack row images.
///
/// Exhaustive over [`nodedb_types::WriteGateDecision`]: fails closed on
/// [`nodedb_types::WriteGateDecision::DenyNotInjected`] (`PendingInjection`)
/// even when `images` is empty, evaluates
/// [`nodedb_types::WriteGateDecision::Evaluate`] against every image, and
/// admits [`nodedb_types::WriteGateDecision::AdmitAll`].
pub fn admit_write_gate_images<'a>(
    rls_write_check: &nodedb_types::RlsWriteCheck,
    images: impl IntoIterator<Item = &'a [u8]>,
    tenant_id: u64,
    collection: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    match rls_write_check.decision() {
        nodedb_types::WriteGateDecision::AdmitAll => Ok(()),
        nodedb_types::WriteGateDecision::DenyNotInjected => Err(crate::Error::Internal {
            detail: format!(
                "write plan for '{collection}' reached staged expansion before RLS injection \
                 ran; this is an internal invariant break, not a policy rejection"
            ),
        }),
        nodedb_types::WriteGateDecision::Evaluate(predicate) => {
            for image in images {
                admit_compiled_write_image(predicate, image, tenant_id, collection, crs)?;
            }
            Ok(())
        }
    }
}

/// Reason a single compiled write policy rejected a document.
struct WriteDenial<'a> {
    policy_name: &'a str,
    unresolved: bool,
}

fn evaluate_compiled_write<'a>(
    policy: &'a RlsPolicy,
    compiled: &RlsPredicate,
    doc_mp: &[u8],
    auth: &AuthContext,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Option<WriteDenial<'a>>> {
    let Some(filters) = substitute_to_scan_filters(compiled, auth) else {
        return Ok(Some(WriteDenial {
            policy_name: &policy.name,
            unresolved: true,
        }));
    };
    if !crate::bridge::scan_filter::ScanFilter::all_match_binary(&filters, doc_mp, crs)? {
        return Ok(Some(WriteDenial {
            policy_name: &policy.name,
            unresolved: false,
        }));
    }
    Ok(None)
}

fn emit_write_denial(
    denial: WriteDenial<'_>,
    auth: &AuthContext,
    tenant_id: u64,
    collection: &str,
    emitter: &dyn AuditEmitter,
) -> crate::Error {
    let (log_msg, audit_msg, resource) = if denial.unresolved {
        (
            "RLS write policy: unresolved $auth reference → denied",
            format!(
                "RLS policy '{}' on '{}': unresolved session variable",
                denial.policy_name, collection
            ),
            format!(
                "RLS policy '{}' on '{}': unresolved session variable",
                denial.policy_name, collection
            ),
        )
    } else {
        (
            "RLS write policy rejected (compiled)",
            format!(
                "RLS policy '{}' on collection '{}' rejected write",
                denial.policy_name, collection
            ),
            format!(
                "RLS policy '{}' on collection '{}'",
                denial.policy_name, collection
            ),
        )
    };
    info!(
        policy = %denial.policy_name,
        username = %auth.username,
        %collection,
        "{log_msg}"
    );
    emitter.emit(
        AuditEvent::RlsRejected,
        &auth.username,
        &audit_msg,
        AuditEmitContext::new(
            Some(crate::types::TenantId::new(tenant_id)),
            &auth.id,
            &auth.username,
        ),
    );
    crate::Error::RejectedAuthz {
        tenant_id: crate::types::TenantId::new(tenant_id),
        resource,
    }
}

#[cfg(test)]
#[path = "eval_tests.rs"]
mod tests;
