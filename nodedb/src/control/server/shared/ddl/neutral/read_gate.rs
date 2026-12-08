// SPDX-License-Identifier: BUSL-1.1

//! The authorization step for hand-built physical plans in this tree.
//!
//! The SQL-function handlers here bypass the planner: they take a collection
//! name out of the caller's own arguments, construct a [`PhysicalPlan`] by
//! hand, and hand it to `dispatch_utils::dispatch_to_data_plane`, which accepts
//! a trusted internal plan and therefore runs neither the RBAC check nor RLS
//! injection. Everything the planner-driven read path applies between planning
//! and dispatch has to be applied here too, and applied identically, or the
//! function reads arbitrary rows under the caller's own SQL.
//!
//! [`CollectionReadGate`] is that step in one place: the RBAC check, the RLS
//! predicate merged into the hand-built plan, and the redaction inputs for
//! whatever the handler returns. A handler resolves its collection, opens a
//! gate on it, injects into every plan it builds, and redacts (or refuses) on
//! the way out.
//!
//! # Inject, do not refuse
//!
//! A plan that carries a `filters` / `rls_filters` slot can express the policy,
//! so [`CollectionReadGate::inject_rls`] puts it there and the query keeps
//! working with fewer rows. [`CollectionReadGate::refuse_if_read_policy`] is
//! for the plans that carry no such slot at all (`EstimateCount`): those cannot
//! express a row filter, so a policy on the collection makes the answer
//! unrepresentable rather than smaller, and they fail closed.
//!
//! A hand-built WRITE has no separate gate here at all. Its verdict — admit the
//! image, ship the compiled predicate for the Data Plane to decide, or refuse —
//! belongs to the injection pass alone, so a handler that builds the same plan
//! variant a planned statement builds cannot reach a different one.

use nodedb_types::DatabaseId;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::planner::rls_injection::inject_rls_for_single_plan;
use crate::control::security::auth_context::AuthContext;
use crate::control::security::identity::{AuthenticatedIdentity, Permission};
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::response_shape::redaction::{QueryRedaction, redact_decoded_value};
use crate::control::state::SharedState;
use crate::types::TenantId;

use super::super::result::DdlError;

/// SQLSTATE for a denied RBAC check.
const INSUFFICIENT_PRIVILEGE: &str = "42501";
/// SQLSTATE for a policy this delivery shape cannot express, or a feature
/// the collection's engine does not carry.
const FEATURE_NOT_SUPPORTED: &str = "0A000";
/// SQLSTATE for a collection the catalog does not hold.
const UNDEFINED_TABLE: &str = "42P01";

fn gate_err(sqlstate: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// The per-request authorization context a hand-built read runs under.
///
/// Holds the same [`RequestAuthScope`] the planner-driven path resolves, so a
/// row is redacted for exactly the roles it was authorized and RLS-filtered
/// for — the three cannot drift to different principals.
pub struct CollectionReadGate<'a> {
    state: &'a SharedState,
    scope: RequestAuthScope<'a>,
}

impl<'a> CollectionReadGate<'a> {
    /// Open a gate and authorize `collection` for reading in one step — the
    /// shape every single-collection handler needs.
    pub fn open(
        state: &'a SharedState,
        identity: &'a AuthenticatedIdentity,
        database_id: DatabaseId,
        collection: &str,
    ) -> Result<Self, DdlError> {
        let gate = Self::for_request(state, identity, database_id)?;
        gate.authorize(collection)?;
        Ok(gate)
    }

    /// Open a gate that has authorized nothing yet.
    ///
    /// For handlers whose collection set is only known after a catalog lookup
    /// (a materialized sum's source collection) or spans several collections
    /// (`TREE_SUM` without an explicit collection). Every one of those
    /// collections still has to pass [`Self::authorize`] before it is read.
    pub fn for_request(
        state: &'a SharedState,
        identity: &'a AuthenticatedIdentity,
        database_id: DatabaseId,
    ) -> Result<Self, DdlError> {
        Ok(Self {
            state,
            scope: RequestAuthScope::for_database(identity, state.auth_stores(), database_id)?,
        })
    }

    /// The tenant this gate is scoped to.
    pub fn tenant_id(&self) -> TenantId {
        self.scope.tenant_id()
    }

    /// The identity this gate authorizes for.
    pub fn identity(&self) -> &AuthenticatedIdentity {
        self.scope.identity()
    }

    /// The resolved `AuthContext` this gate authorizes, filters, and redacts
    /// for — handed out so a handler's own refusal (a graph read's redaction
    /// refusal, say) runs against the same principal rather than resolving a
    /// second scope that could describe a different one.
    pub fn auth(&self) -> &AuthContext {
        self.scope.auth()
    }

    /// Fail closed unless the caller holds `Read` on `collection`.
    pub fn authorize(&self, collection: &str) -> Result<(), DdlError> {
        self.authorize_permission(collection, Permission::Read)
    }

    /// Fail closed unless the caller holds `permission` on `collection`.
    ///
    /// A read-modify-write function (`KV_INCR`, `KV_CAS`, `KV_GETSET`) needs
    /// both halves and calls this twice rather than settling for the read
    /// grant alone.
    pub fn authorize_permission(
        &self,
        collection: &str,
        permission: Permission,
    ) -> Result<(), DdlError> {
        let audit = crate::control::security::audit::ArcAuditEmitter(std::sync::Arc::clone(
            &self.state.audit,
        ));
        crate::control::server::shared::authorization::authorize_collection(
            self.scope.identity(),
            self.scope.database_id(),
            collection,
            permission,
            &self.state.permissions,
            &self.state.roles,
            &audit,
        )
        .map_err(|error| {
            gate_err(
                INSUFFICIENT_PRIVILEGE,
                format!("permission denied: {}", error.resource()),
            )
        })
    }

    /// Merge the caller's RLS read predicate into a hand-built plan.
    ///
    /// Delegates to the same [`inject_rls_for_single_plan`] the planner-driven
    /// read path uses, so a hand-built `Scan` / `PointGet` receives byte-identical
    /// filters to the ones a `SELECT` against the same collection would get.
    ///
    /// A read of a redacted column outside the projection is refused first,
    /// before the read policy's own predicates join the plan.
    pub fn inject_rls(&self, plan: &mut PhysicalPlan) -> Result<(), DdlError> {
        crate::control::planner::redaction_refusal::refuse_redacted_expression_reads(
            plan,
            self.tenant_id(),
            self.scope.database_id(),
            &crate::control::planner::redaction_refusal::RedactionReadCheck {
                auth: self.scope.auth(),
                store: &self.state.redaction,
                catalog: self.state.credentials.catalog(),
            },
        )
        .map_err(|error| match &error {
            crate::Error::RejectedAuthz { .. } => {
                gate_err(INSUFFICIENT_PRIVILEGE, error.to_string())
            }
            other => DdlError::from_error(other),
        })?;
        inject_rls_for_single_plan(
            self.tenant_id().as_u64(),
            self.scope.database_id(),
            plan,
            &self.state.rls,
            self.state.credentials.catalog(),
            self.scope.auth(),
        )
        .map_err(|error| match &error {
            crate::Error::RejectedAuthz { .. } => {
                gate_err(INSUFFICIENT_PRIVILEGE, error.to_string())
            }
            // The injection pass refuses a plan shape it cannot cover. A
            // hand-built read of that shape is a feature this door lacks.
            crate::Error::PlanError { .. } | crate::Error::PolicyUnenforceable { .. } => {
                gate_err(FEATURE_NOT_SUPPORTED, error.to_string())
            }
            // Any other error keeps the class the SQLSTATE table gives it.
            other => DdlError::from_error(other),
        })
    }

    /// Enforce hierarchical permission-tree filtering or refusal on a hand-built
    /// plan through the fenced [`auth_fence::permission_view`].
    pub async fn inject_permission_tree(&self, plan: &mut PhysicalPlan) -> Result<(), DdlError> {
        let cache =
            crate::control::security::auth_fence::permission_view(self.state, self.tenant_id())
                .await
                .map_err(|error| DdlError::from_error(&error))?;
        let res = crate::control::planner::rls_injection::inject_permission_tree_for_single_plan(
            self.tenant_id().as_u64(),
            self.scope.database_id(),
            plan,
            &cache,
            self.scope.auth(),
        );
        drop(cache);
        res.map_err(|error| match &error {
            crate::Error::RejectedAuthz { .. } => {
                gate_err(INSUFFICIENT_PRIVILEGE, error.to_string())
            }
            crate::Error::PlanError { .. } | crate::Error::PolicyUnenforceable { .. } => {
                gate_err(FEATURE_NOT_SUPPORTED, error.to_string())
            }
            other => DdlError::from_error(other),
        })
    }

    /// Fail closed unless `collection` is a document collection.
    ///
    /// For handlers that hand-build a `DocumentOp::Scan` over a caller-named
    /// collection: the document scan reads the sparse store only, so a KV or
    /// columnar-family collection answers with no rows. `what` names the
    /// feature in the refusal.
    pub fn require_document_engine(&self, collection: &str, what: &str) -> Result<(), DdlError> {
        self.require_engine(collection, what, "document", |ty| ty.is_document())
    }

    /// Fail closed unless `collection` is a key-value collection.
    pub fn require_kv_engine(&self, collection: &str, what: &str) -> Result<(), DdlError> {
        self.require_engine(collection, what, "kv", |ty| ty.is_kv())
    }

    fn require_engine(
        &self,
        collection: &str,
        what: &str,
        expected: &str,
        matches: impl FnOnce(&nodedb_types::CollectionType) -> bool,
    ) -> Result<(), DdlError> {
        let bare = self.bare_name(collection)?;
        let stored = self
            .state
            .credentials
            .catalog()
            .get_collection(self.scope.database_id(), self.tenant_id().as_u64(), &bare)
            .map_err(|e| DdlError::from_error(&e))?;
        match stored {
            None => Err(gate_err(
                UNDEFINED_TABLE,
                format!("{what}: collection '{bare}' does not exist"),
            )),
            Some(stored) if matches(&stored.collection_type) => Ok(()),
            Some(stored) => Err(gate_err(
                FEATURE_NOT_SUPPORTED,
                format!(
                    "{what} reads {expected} collections; '{bare}' is a {} collection",
                    stored.collection_type.as_str()
                ),
            )),
        }
    }

    /// Resolve `collection` (bare or database-qualified) to the bare catalog name.
    fn bare_name(&self, collection: &str) -> Result<String, DdlError> {
        nodedb_types::CollectionKey::from_relation_name(self.scope.database_id(), collection)
            .map(|key| key.name().to_string())
            .map_err(|e| gate_err(FEATURE_NOT_SUPPORTED, e.to_string()))
    }

    /// Resolve `collection` (bare or database-qualified) to the database-qualified
    /// name used as the key in RLS and redaction policy stores.
    fn qualified_name(&self, collection: &str) -> Result<String, DdlError> {
        if collection.is_empty() {
            return Ok(String::new());
        }
        nodedb_types::QualifiedCollection::from_request(self.scope.database_id(), collection)
            .map(|qualified| qualified.as_str().to_string())
            .map_err(|e| gate_err(FEATURE_NOT_SUPPORTED, e.to_string()))
    }

    /// Fail closed when a read policy exists on `collection`.
    ///
    /// For plans with no filter slot to inject into, where a policy cannot be
    /// honored and returning the unfiltered answer would leak it.
    pub fn refuse_if_read_policy(&self, collection: &str, what: &str) -> Result<(), DdlError> {
        let qualified = self.qualified_name(collection)?;
        let unrestricted = self
            .state
            .rls
            .combined_read_predicate_with_auth(
                self.tenant_id().as_u64(),
                &qualified,
                self.scope.auth(),
            )
            .map_err(|e| DdlError::from_error_in_context("rls compile", &e))?
            .is_some_and(|filters| filters.is_empty());
        if unrestricted {
            return Ok(());
        }
        Err(gate_err(
            FEATURE_NOT_SUPPORTED,
            format!(
                "RLS policies on '{collection}' are not supported with {what}: it has no row \
                 filter the policy could be applied through"
            ),
        ))
    }

    /// Fail closed when a permission tree governs `collection` for a non-superuser caller.
    ///
    /// Runs the fenced permission-cache admission check before probing `tree_defs_using_graph`
    /// so recent `SET PERMISSION_TREE` commits are observed even under concurrent replication.
    pub async fn refuse_if_permission_tree(
        &self,
        collection: &str,
        what: &str,
    ) -> Result<(), DdlError> {
        if self.scope.auth().is_superuser() {
            return Ok(());
        }
        let bare = self.bare_name(collection)?;
        if bare.is_empty() {
            return Ok(());
        }
        let cache =
            crate::control::security::auth_fence::permission_view(self.state, self.tenant_id())
                .await
                .map_err(|e| DdlError::from_error(&e))?;
        let key = crate::control::security::permission_tree::TreeKey::new(
            self.scope.database_id(),
            self.tenant_id().as_u64(),
            bare,
        );
        if cache.tree_defs_using_graph(&key) {
            return Err(gate_err(
                FEATURE_NOT_SUPPORTED,
                format!(
                    "permission tree on '{collection}' is not supported with {what}: it cannot be \
                     filtered by the caller's resource subtree"
                ),
            ));
        }
        Ok(())
    }

    /// The redaction inputs for rows delivered from `collections`.
    pub fn redaction_for<'c, I>(&self, collections: I) -> QueryRedaction
    where
        I: IntoIterator<Item = &'c str>,
    {
        let database_id = self.scope.database_id();
        QueryRedaction::for_collections(
            self.tenant_id(),
            self.scope.auth(),
            collections
                .into_iter()
                .map(|collection| {
                    let qualified = if collection.is_empty() {
                        String::new()
                    } else {
                        nodedb_types::QualifiedCollection::from_request(database_id, collection)
                            .map(|q| q.as_str().to_string())
                            .unwrap_or_else(|_| collection.to_string())
                    };
                    (String::new(), qualified)
                })
                .collect(),
        )
    }

    /// Apply column redaction to a decoded result value in place. `context`
    /// is the row shape of the payload `value` decoded from.
    pub fn redact(
        &self,
        redaction: &QueryRedaction,
        context: crate::data::executor::response_codec::RowContext,
        value: &mut serde_json::Value,
    ) {
        redact_decoded_value(Some(redaction), &self.state.redaction, context, value);
    }

    /// Fail closed when a redaction rule covers `field` on `collection`.
    ///
    /// For handlers that return a value *computed* from a stored column rather
    /// than the column itself: masking the computed value would report a number
    /// no row holds, and returning it unmasked would disclose the very column
    /// the rule hides. Neither is an answer, so the function refuses.
    pub fn refuse_if_field_redacted(
        &self,
        collection: &str,
        field: &str,
        what: &str,
    ) -> Result<(), DdlError> {
        if self
            .redaction_for([collection])
            .field_has_rule(&self.state.redaction, field)
        {
            return Err(gate_err(
                FEATURE_NOT_SUPPORTED,
                format!(
                    "column '{field}' on '{collection}' carries a redaction rule for this role, \
                     and {what} is computed from it"
                ),
            ));
        }
        Ok(())
    }

    /// Fail closed when any redaction rule covers `collection`.
    ///
    /// For handlers that derive their answer from whole row bodies (a hash
    /// chain over the document, a sum over an arbitrary expression), where the
    /// covered columns cannot be narrowed to one field.
    pub fn refuse_if_any_redaction(&self, collection: &str, what: &str) -> Result<(), DdlError> {
        if self
            .redaction_for([collection])
            .has_any_rule(&self.state.redaction)
        {
            return Err(gate_err(
                FEATURE_NOT_SUPPORTED,
                format!(
                    "'{collection}' carries a redaction rule for this role, and {what} is \
                     computed from the columns it hides"
                ),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::control::security::predicate::{CompareOp, PredicateValue, RlsPredicate};
    use crate::control::security::redaction::{RedactionMode, RedactionPolicy, RedactionRule};
    use crate::control::security::rls::{PolicyType, RlsPolicy};
    use crate::wal::WalManager;

    #[test]
    fn non_default_database_qualifies_rls_and_redaction_lookups() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("read-gate-db.wal")).expect("wal"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("state");

        let db = DatabaseId::new(2);
        let tenant = TenantId::new(1);
        let qualified = nodedb_types::QualifiedCollection::new(db, "orders")
            .as_str()
            .to_string();

        state
            .rls
            .create_policy(RlsPolicy {
                name: "owner_only".to_string(),
                collection: qualified.clone(),
                display_collection: "orders".to_string(),
                tenant_id: tenant.as_u64(),
                policy_type: PolicyType::Read,
                compiled_predicate: Some(RlsPredicate::Compare {
                    field: "owner_id".into(),
                    op: CompareOp::Eq,
                    value: PredicateValue::AuthRef("id".into()),
                }),
                mode: Default::default(),
                on_deny: Default::default(),
                enabled: true,
                created_by: "admin".into(),
                created_at: 0,
            })
            .expect("create rls policy");
        state.redaction.create_policy(RedactionPolicy {
            name: "mask_ssn".to_string(),
            tenant_id: tenant.as_u64(),
            collection: qualified,
            display_collection: "orders".to_string(),
            for_role: "readwrite".to_string(),
            rules: vec![RedactionRule {
                field: "ssn".to_string(),
                mode: RedactionMode::Mask("***".to_string()),
            }],
        });

        let caller = AuthenticatedIdentity::new_regular(
            5,
            "reader",
            tenant,
            AuthMethod::Trust,
            vec![Role::ReadWrite],
            None,
            DatabaseSet::Some(smallvec::smallvec![db]),
        );

        let gate = CollectionReadGate::for_request(&state, &caller, db).expect("gate");
        let rls_err = gate
            .refuse_if_read_policy("orders", "test op")
            .expect_err("non-default DB read policy must refuse bare name");
        assert_eq!(rls_err.sqlstate, FEATURE_NOT_SUPPORTED);

        let redact_err = gate
            .refuse_if_field_redacted("orders", "ssn", "test op")
            .expect_err("non-default DB redaction rule must refuse bare name");
        assert_eq!(redact_err.sqlstate, FEATURE_NOT_SUPPORTED);
    }

    #[test]
    fn require_kv_engine_allows_kv_and_refuses_other_engines_and_missing() {
        use nodedb_types::CollectionType;
        use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("read-gate-kv.wal")).expect("wal"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("state");

        let tenant = TenantId::new(1);
        let mut doc_coll = crate::control::security::catalog::StoredCollection::stamped_for_test(
            tenant.as_u64(),
            "docs",
            "admin",
        );
        doc_coll.collection_type = CollectionType::document();
        state
            .credentials
            .catalog()
            .put_collection(DatabaseId::DEFAULT, &doc_coll)
            .expect("put docs");

        let mut kv_coll = crate::control::security::catalog::StoredCollection::stamped_for_test(
            tenant.as_u64(),
            "kv_items",
            "admin",
        );
        let kv_schema = StrictSchema::new(vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ])
        .expect("kv schema");
        kv_coll.collection_type = CollectionType::kv(kv_schema);
        state
            .credentials
            .catalog()
            .put_collection(DatabaseId::DEFAULT, &kv_coll)
            .expect("put kv");

        let caller = AuthenticatedIdentity::new_regular(
            1,
            "admin",
            tenant,
            AuthMethod::Trust,
            vec![Role::Superuser],
            None,
            DatabaseSet::All,
        );
        let gate =
            CollectionReadGate::for_request(&state, &caller, DatabaseId::DEFAULT).expect("gate");

        assert!(gate.require_kv_engine("kv_items", "WEIGHTED_PICK").is_ok());

        let doc_err = gate
            .require_kv_engine("docs", "WEIGHTED_PICK")
            .expect_err("document collection must be refused by require_kv_engine");
        assert_eq!(doc_err.sqlstate, FEATURE_NOT_SUPPORTED);

        let missing_err = gate
            .require_kv_engine("missing", "WEIGHTED_PICK")
            .expect_err("missing collection must return UNDEFINED_TABLE");
        assert_eq!(missing_err.sqlstate, UNDEFINED_TABLE);
    }
}
