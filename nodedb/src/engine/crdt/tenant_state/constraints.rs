// SPDX-License-Identifier: BUSL-1.1

//! Constraint-set installation, version fencing, and bitemporal registration.

use nodedb_crdt::ConstraintKind;
use nodedb_types::QualifiedCollection;

use crate::error::ConstraintScopeRefusal;

use super::core::TenantCrdtEngine;

/// Refuse `constraint` unless it names `install_key` as its collection and
/// any foreign-key referent is a stored name of the same database.
///
/// The validator, the UNIQUE probe and the foreign-key row lookup all key by
/// stored name. A constraint in another form never meets them.
fn check_constraint_scope(
    install_key: &str,
    constraint: &nodedb_crdt::Constraint,
) -> crate::Result<()> {
    let refuse = |refusal| crate::Error::ConstraintScope {
        install_key: install_key.to_owned(),
        refusal,
    };
    if constraint.collection != install_key {
        return Err(refuse(ConstraintScopeRefusal::CollectionMismatch {
            constraint: constraint.name.clone(),
            collection: constraint.collection.clone(),
        }));
    }
    match &constraint.kind {
        ConstraintKind::ForeignKey { ref_collection, .. }
        | ConstraintKind::BiTemporalFK { ref_collection, .. } => {
            let referent_db = QualifiedCollection::database_of_stored(ref_collection).ok();
            let own_db = QualifiedCollection::database_of_stored(install_key).ok();
            if referent_db.is_none() || referent_db != own_db {
                return Err(refuse(ConstraintScopeRefusal::ForeignReferent {
                    constraint: constraint.name.clone(),
                    ref_collection: ref_collection.clone(),
                }));
            }
            Ok(())
        }
        ConstraintKind::Unique
        | ConstraintKind::NotNull
        | ConstraintKind::NotNullIfPresent
        | ConstraintKind::Check { .. } => Ok(()),
    }
}

impl TenantCrdtEngine {
    /// Set the conflict-resolution policy for a collection from a typed
    /// `CollectionPolicy`. The JSON-accepting variant in `policy.rs` is the
    /// DDL-facing path; this one is for in-process callers (tests, engine
    /// setup).
    pub fn set_collection_policy_typed(
        &mut self,
        collection: &str,
        policy: nodedb_crdt::policy::CollectionPolicy,
    ) {
        self.validator.policies_mut().set(collection, policy);
    }

    /// Checks whether `constraint_version >= installed` for `collection` and,
    /// if so, advances the stored version to `constraint_version`. Returns
    /// `true` when the caller should proceed with the constraint mutation,
    /// `false` when the incoming version is stale and the call should be
    /// ignored.
    fn advance_constraint_version(&mut self, collection: &str, constraint_version: u64) -> bool {
        let installed = self
            .constraint_versions
            .get(collection)
            .copied()
            .unwrap_or(0);
        if constraint_version >= installed {
            self.constraint_versions
                .insert(collection.to_owned(), constraint_version);
            true
        } else {
            false
        }
    }

    /// The constraint-set version this replica has installed for `collection`
    /// (via `SetConstraints`/`DropConstraints` on the per-vshard data Raft
    /// log). `0` means no constraints are installed. The apply-time write-gate
    /// compares a delta's admitted `constraint_version_required` against this
    /// to fence a delta that outran its constraint install.
    pub fn installed_constraint_version(&self, collection: &str) -> u64 {
        self.constraint_versions
            .get(collection)
            .copied()
            .unwrap_or(0)
    }

    /// Install the constraint set for `collection` into this tenant's
    /// validator, replacing any constraints previously scoped to it. Mutates
    /// only the validator — no per-collection CRDT state is created, since
    /// constraints govern future writes rather than existing rows.
    ///
    /// Fenced by `constraint_version`: the install proceeds only when the
    /// incoming version is `>=` the version last installed for `collection`.
    /// An older version is rejected as stale and the existing constraints are
    /// left untouched. The `>=` (rather than `>`) lets an idempotent
    /// re-delivery of the same version harmlessly re-apply. Returns `true`
    /// when the change was applied, `false` when rejected as stale.
    ///
    /// `collection` is the stored name. Each constraint names it as its
    /// `collection`. A foreign key references a stored name of the same
    /// database. Any other form is [`crate::Error::ConstraintScope`]. A
    /// refused set leaves the installed set and its version untouched.
    pub fn set_collection_constraints(
        &mut self,
        collection: &str,
        constraint_version: u64,
        constraints: Vec<nodedb_crdt::Constraint>,
    ) -> crate::Result<bool> {
        for constraint in &constraints {
            check_constraint_scope(collection, constraint)?;
        }
        if !self.advance_constraint_version(collection, constraint_version) {
            return Ok(false);
        }
        self.validator
            .set_collection_constraints(collection, constraints);
        Ok(true)
    }

    /// Remove every constraint scoped to `collection` from this tenant's
    /// validator. Fenced identically to [`TenantCrdtEngine::set_collection_constraints`]:
    /// applies only when `constraint_version` is `>=` the version last
    /// installed for `collection`. Returns `true` when applied, `false` when
    /// rejected as stale.
    pub fn drop_collection_constraints(
        &mut self,
        collection: &str,
        constraint_version: u64,
    ) -> bool {
        if !self.advance_constraint_version(collection, constraint_version) {
            return false;
        }
        self.validator.clear_collection_constraints(collection);
        true
    }

    /// Names of collections that currently have an installed constraint set
    /// (constraint_version > 0). Used by the snapshot builder to capture
    /// constraint state so a snapshot-installed follower reconstructs its
    /// validator instead of coming up empty.
    pub fn collections_with_constraints(&self) -> Vec<String> {
        self.constraint_versions
            .iter()
            .filter(|&(_, &v)| v > 0)
            .map(|(c, _)| c.clone())
            .collect()
    }

    /// Clone the constraints currently scoped to `collection` from this
    /// tenant's validator. Empty when the collection has no constraints.
    pub fn constraints_for_collection(&self, collection: &str) -> Vec<nodedb_crdt::Constraint> {
        self.validator
            .constraints_for(collection)
            .into_iter()
            .cloned()
            .collect()
    }

    /// Install the tenant's registered user/device signing keys.
    pub fn set_delta_verifier(&mut self, verifier: nodedb_crdt::DeltaSigner) {
        self.validator.set_delta_verifier(verifier);
    }
}

#[cfg(test)]
#[path = "constraints_tests.rs"]
mod tests;
