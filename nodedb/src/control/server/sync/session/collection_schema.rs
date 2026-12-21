// SPDX-License-Identifier: BUSL-1.1

//! CollectionSchema receive handler.
//!
//! When a sync peer announces a [`CollectionSchemaSyncMsg`], the receiving
//! cluster materializes the collection into its system catalog. The write is
//! create-only, via `PutCollectionIfAbsent`, so it never clobbers an existing
//! collection. The Data-Plane engine register runs in the shared post-apply
//! path on every node that applies the Raft entry, as for a local
//! `CREATE COLLECTION`. This handler never dispatches the register itself.
//!
//! Every announce gets an answer. A held collection answers a
//! `CollectionSchema` frame with Origin's descriptor and its incarnation.
//! The client states that incarnation on every delta it pushes. Every other
//! outcome answers a typed `CollectionSchemaReject` frame.
//!
//! An active collection needs only read permission on it, as a shape
//! subscribe does. Create permission applies only when the announce creates.

use std::sync::Arc;

use tracing::warn;

use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::audit::{
    ArcAuditEmitter, AuditEmitContext, AuditEmitter, AuditEvent,
};
use crate::control::security::catalog::StoredCollection;
use crate::control::security::identity::Permission;
use crate::control::server::shared::authorization::{
    AuthorizationError, authorize_collection, authorize_database_permission,
};
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::refusal::{is_retryable_dispatch_error, is_unknown_commit_outcome};
use super::super::wire::{
    CollectionDescriptor, CollectionSchemaRefusal, CollectionSchemaRejectMsg,
    CollectionSchemaSyncMsg, SyncFrame, SyncMessageType,
};
use super::state::SyncSession;

/// An announce Origin cannot answer with a held collection.
struct AnnounceRefused {
    refusal: CollectionSchemaRefusal,
    detail: String,
}

impl AnnounceRefused {
    fn new(refusal: CollectionSchemaRefusal, detail: impl Into<String>) -> Self {
        Self {
            refusal,
            detail: detail.into(),
        }
    }

    /// The refusal for a failed propose or catalog read. A create-only
    /// announce is idempotent, so an unknown commit outcome is retryable.
    fn from_error(context: &str, error: &crate::Error) -> Self {
        let refusal = if is_retryable_dispatch_error(error) || is_unknown_commit_outcome(error) {
            CollectionSchemaRefusal::Unavailable
        } else {
            CollectionSchemaRefusal::Failed
        };
        Self::new(refusal, format!("{context}: {error}"))
    }
}

/// The refusal for a `CollectionSchema` frame whose body does not decode.
///
/// The announced name is unknown, so the reject carries an empty name. A
/// re-send of the same bytes fails the same way, so the refusal is `Failed`.
pub(super) fn undecodable_announce_reject() -> Option<SyncFrame> {
    let reject = CollectionSchemaRejectMsg {
        name: String::new(),
        refusal: CollectionSchemaRefusal::Failed,
        detail: "CollectionSchema body did not decode".into(),
    };
    SyncFrame::try_encode(SyncMessageType::CollectionSchemaReject, &reject)
}

impl SyncSession {
    /// Materialize a peer-announced collection descriptor into the local
    /// catalog, then answer with the collection Origin holds.
    ///
    /// The answer is a `CollectionSchema` frame on success. It carries
    /// Origin's descriptor and incarnation, which can differ from the
    /// announce. A refused announce answers a `CollectionSchemaReject` frame.
    pub async fn handle_collection_schema(
        &mut self,
        msg: &CollectionSchemaSyncMsg,
        shared: Option<&Arc<SharedState>>,
    ) -> Option<SyncFrame> {
        match self.materialize_announced(msg, shared).await {
            Ok(held) => SyncFrame::try_encode(SyncMessageType::CollectionSchema, &held),
            Err(refused) => {
                warn!(
                    session = %self.session_id,
                    collection = %msg.descriptor.name,
                    refusal = ?refused.refusal,
                    detail = %refused.detail,
                    "CollectionSchema announce refused"
                );
                let reject = CollectionSchemaRejectMsg {
                    name: msg.descriptor.name.clone(),
                    refusal: refused.refusal,
                    detail: refused.detail,
                };
                SyncFrame::try_encode(SyncMessageType::CollectionSchemaReject, &reject)
            }
        }
    }

    /// Run the announce's checks, then answer the collection the catalog holds.
    ///
    /// An active collection answers to a session with read permission on it.
    /// Any other name needs create permission and a create-only put first.
    async fn materialize_announced(
        &self,
        msg: &CollectionSchemaSyncMsg,
        shared: Option<&Arc<SharedState>>,
    ) -> Result<CollectionSchemaSyncMsg, AnnounceRefused> {
        let Some(shared) = shared else {
            return Err(AnnounceRefused::new(
                CollectionSchemaRefusal::NotFound,
                "this sync listener has no catalog",
            ));
        };

        if !self.authenticated {
            return Err(AnnounceRefused::new(
                CollectionSchemaRefusal::Unauthenticated,
                "announce received before authentication",
            ));
        }

        let Some(identity) = self.identity.as_ref() else {
            return Err(AnnounceRefused::new(
                CollectionSchemaRefusal::Unauthenticated,
                "announce received without an authenticated identity",
            ));
        };

        // The descriptor is untrusted peer input. Bind both namespace axes to
        // the identity rather than the legacy session tenant field.
        let tenant_id = identity.tenant_id.as_u64();
        if msg.descriptor.tenant_id != tenant_id {
            audit_denial(
                shared,
                identity,
                Some(msg.descriptor.database_id),
                "CollectionSchema tenant mismatch",
            );
            return Err(AnnounceRefused::new(
                CollectionSchemaRefusal::NotVisible,
                format!(
                    "descriptor tenant {} is not the session tenant {tenant_id}",
                    msg.descriptor.tenant_id
                ),
            ));
        }

        let database_id = identity.default_database.unwrap_or(DatabaseId::DEFAULT);
        if msg.descriptor.database_id != database_id {
            audit_denial(
                shared,
                identity,
                Some(msg.descriptor.database_id),
                "CollectionSchema database mismatch",
            );
            return Err(AnnounceRefused::new(
                CollectionSchemaRefusal::NotVisible,
                format!(
                    "descriptor database {} is not the session database {}",
                    msg.descriptor.database_id.as_u64(),
                    database_id.as_u64()
                ),
            ));
        }

        let name = msg.descriptor.name.as_str();
        let audit = ArcAuditEmitter(Arc::clone(&shared.audit));
        let existing = shared
            .credentials
            .catalog()
            .get_collection(database_id, tenant_id, name)
            .map_err(|error| AnnounceRefused::from_error("read collection", &error))?;

        // An active collection answers under the shape-subscribe read check.
        // That check already gates the descriptor and incarnation a shape
        // snapshot announces, so this answer discloses nothing more.
        if let Some(collection) = existing.filter(|collection| collection.is_active) {
            authorize_collection(
                identity,
                database_id,
                name,
                Permission::Read,
                &shared.permissions,
                &shared.roles,
                &audit,
            )
            .map_err(|error| self.permission_denied(name, database_id, Permission::Read, &error))?;
            return Ok(held_answer(&collection));
        }

        // An absent or dropped name makes the announce a create.
        authorize_database_permission(
            identity,
            database_id,
            Permission::Create,
            shared.credentials.catalog(),
            &audit,
        )
        .map_err(|error| self.permission_denied(name, database_id, Permission::Create, &error))?;

        // Owner is the receiving peer's authenticated principal, the same
        // identity a local CREATE records as owner.
        let stored =
            crate::control::security::catalog::collection_descriptor_convert::stored_from_descriptor(
                &msg.descriptor,
                &identity.username,
            );

        let action = format!(
            "SYNC COLLECTION SCHEMA {} (session {})",
            msg.descriptor.name, self.session_id
        );
        let entry = CatalogEntry::PutCollectionIfAbsent(Box::new(stored));
        crate::control::server::shared::session::audit_context::with_action_context(
            identity,
            action,
            crate::control::metadata_proposer::propose_catalog_entry_async(shared, &entry),
        )
        .await
        .map_err(|error| AnnounceRefused::from_error("propose PutCollectionIfAbsent", &error))?;

        // The propose returns after this node applied the entry. The catalog
        // row is either the announced collection or one that existed before.
        let held = shared
            .credentials
            .catalog()
            .get_collection(database_id, tenant_id, name)
            .map_err(|error| AnnounceRefused::from_error("read collection", &error))?;
        match held {
            Some(collection) if collection.is_active => Ok(held_answer(&collection)),
            // A dropped collection keeps its row until purge. The create-only
            // put leaves that row in place, so Origin holds no live collection.
            Some(_) | None => Err(AnnounceRefused::new(
                CollectionSchemaRefusal::NotFound,
                format!("Origin holds no active collection named '{name}'"),
            )),
        }
    }

    /// The refusal for a denied read or create check. The detail is the same
    /// for both checks, so it never reveals whether the collection exists.
    fn permission_denied(
        &self,
        name: &str,
        database_id: DatabaseId,
        permission: Permission,
        error: &AuthorizationError,
    ) -> AnnounceRefused {
        warn!(
            session = %self.session_id,
            collection = name,
            database = database_id.as_u64(),
            permission = ?permission,
            error = ?error,
            "CollectionSchema authorization denied"
        );
        AnnounceRefused::new(
            CollectionSchemaRefusal::PermissionDenied,
            format!(
                "permission denied for collection '{name}' on database {}",
                database_id.as_u64()
            ),
        )
    }
}

/// The answer for a collection Origin holds: its descriptor and incarnation.
fn held_answer(collection: &StoredCollection) -> CollectionSchemaSyncMsg {
    CollectionSchemaSyncMsg {
        descriptor: CollectionDescriptor::from(collection),
        creation_hlc: collection.incarnation,
    }
}

fn audit_denial(
    shared: &SharedState,
    identity: &crate::control::security::identity::AuthenticatedIdentity,
    database_id: Option<DatabaseId>,
    detail: &str,
) {
    ArcAuditEmitter(Arc::clone(&shared.audit)).emit(
        AuditEvent::PermissionDenied,
        &identity.username,
        detail,
        AuditEmitContext {
            tenant_id: Some(identity.tenant_id),
            database_id,
            auth_user_id: &identity.user_id.to_string(),
            auth_user_name: &identity.username,
        },
    );
}

#[cfg(test)]
#[path = "collection_schema_tests.rs"]
mod tests;
