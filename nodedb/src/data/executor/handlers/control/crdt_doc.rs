// SPDX-License-Identifier: BUSL-1.1

//! CRDT document-row handlers: field-carrying upsert / delete for SQL DML on
//! `crdt='true'` document collections. The Data Plane builds the Loro mutation
//! server-side, then materializes the merged row into the sparse store with
//! `EventSource::User` + text indexing so scans, secondary/spatial/vector
//! indexes, AFTER triggers, and CDC all observe it.
//!
//! An aborted write leaves the Loro row and the sparse row in agreement. An
//! upsert writes the row's captured scalar state back to Loro. A delete
//! tombstones the Loro row only after its storage delete commits.

use loro::LoroValue;
use nodedb_crdt::state::RowWrite;
use tracing::debug;

use nodedb_types::Surrogate;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::returning_doc;
use crate::data::executor::handlers::returning_rows;
use crate::data::executor::handlers::transaction::undo::document_outcome::{
    DocumentRow, push_delete_undo,
};
use crate::data::executor::handlers::transaction::undo::memory::abort_error;
use crate::data::executor::task::ExecutionTask;
use crate::engine::document::store::{RowIdentity, StorageKey};
use nodedb_physical::physical_plan::{ReturningSpec, ValidTimeChange};

/// Borrowed arguments for [`CoreLoop::execute_crdt_doc_upsert`], grouped so the
/// handler stays within the argument-count limit.
pub(in crate::data::executor) struct CrdtDocUpsert<'a> {
    pub collection: &'a str,
    pub document_id: &'a str,
    /// The row's fields: a native object body, see
    /// `nodedb_physical::physical_plan::crdt::fields_body`.
    pub fields: &'a [u8],
    pub surrogate: Surrogate,
    pub partial: bool,
    /// The valid-time change the stored version takes. The row body never
    /// carries valid time.
    pub valid_time: ValidTimeChange,
    pub returning: Option<&'a ReturningSpec>,
    /// Compiled RLS read policy gating the `RETURNING` rows. Empty = no policy.
    pub rls_filters: &'a [u8],
    /// Whether the collection's typeguards judge the merged row. WAL replay
    /// passes `false`: the write's commit already judged it.
    pub judge_guards: bool,
}

/// Borrowed arguments for [`CoreLoop::execute_crdt_doc_delete`], grouped so the
/// handler stays within the argument-count limit.
pub(in crate::data::executor) struct CrdtDocDelete<'a> {
    pub collection: &'a str,
    pub document_id: &'a str,
    /// `None`: the key is unbound, so no row matches.
    pub surrogate: Option<Surrogate>,
    pub returning: Option<&'a ReturningSpec>,
    /// Compiled RLS read policy gating the `RETURNING` rows. Empty = no policy.
    pub rls_filters: &'a [u8],
}

impl CoreLoop {
    /// Insert-or-replace (`partial = false`) or partial-merge (`partial = true`)
    /// a document row's scalar fields, server-built from the typed `fields`
    /// body. Each field enters Loro through `nodedb_crdt::loro_value`.
    pub(in crate::data::executor) fn execute_crdt_doc_upsert(
        &mut self,
        task: &ExecutionTask,
        args: CrdtDocUpsert<'_>,
    ) -> Response {
        let CrdtDocUpsert {
            collection,
            document_id,
            fields,
            surrogate,
            partial,
            valid_time,
            returning,
            rls_filters,
            judge_guards,
        } = args;
        debug!(core = self.core_id, %collection, %document_id, partial, "crdt doc upsert");
        if let Some(refusal) = crate::data::executor::handlers::unbound_surrogate::refuse_unbound(
            "crdt", collection, surrogate,
        ) {
            return self.response_error(task, refusal);
        }
        let tenant_id = task.request.tenant_id;
        let field_map = match nodedb_physical::physical_plan::decode_fields_body(fields) {
            Ok(field_map) => field_map,
            Err(detail) => {
                return self.response_error(
                    task,
                    ErrorCode::DataException {
                        detail: format!(
                            "crdt doc upsert into '{collection}'/'{document_id}': {detail}"
                        ),
                    },
                );
            }
        };
        let loro_fields = match nodedb_crdt::loro_value::fields_to_loro_map(&field_map) {
            Ok(loro_fields) => loro_fields,
            Err(error) => return self.response_error(task, ErrorCode::from(&error)),
        };
        let fields: Vec<(&str, LoroValue)> = loro_fields
            .iter()
            .map(|(k, v)| (k.as_str(), v.clone()))
            .collect();

        // The row as stored before this write, for the collection's
        // transition rules. Read before Loro changes.
        let prior_body = if judge_guards {
            match self.crdt_transition_pre_image(task, collection, surrogate) {
                Ok(body) => body,
                Err(e) => return self.response_error(task, e),
            }
        } else {
            None
        };

        // The write is predicted first: the merged row it leaves, computed
        // from the row alone with no change to the Loro document. The row is
        // judged and projected into the sparse store, and only then does the
        // write run on the document. A write refused or failed at any step
        // before that leaves the document unchanged.
        let write = if partial {
            RowWrite::SetFields(&fields)
        } else {
            RowWrite::Upsert(&fields)
        };
        let row = super::crdt_materialize::ProjectedRow {
            collection,
            document_id,
            surrogate,
            index_text: true,
            valid_time,
        };
        let (predicted, bytes) = match self.predict_row_body(task, &row, &write) {
            Ok(predicted) => predicted,
            Err(e) => return self.response_error(task, e),
        };

        // The merged row is the post-image this write produces, so the
        // collection's typeguards judge it here. A partial UPDATE judges the
        // fields it assigns. A full replace judges the whole row.
        if judge_guards {
            let assigned: Option<Vec<String>> =
                partial.then(|| field_map.keys().cloned().collect());
            if let Err(error) =
                self.check_crdt_row_guards(task, collection, &bytes, assigned.as_deref())
            {
                return self.response_error(task, error);
            }
            let config_key = (task.request.database_id, tenant_id, collection.to_string());
            let row_identity = RowIdentity::from_user_key(document_id);
            if let Err(error) =
                self.check_canonical_document_constraints(&config_key, &bytes, Some(&row_identity))
            {
                return self.response_error(task, error);
            }
        }
        // The state and transition rules judge the stored row → merged row
        // change, as they judge every other update.
        if let Some(prior) = prior_body.as_deref()
            && let Err(error) = self.check_crdt_row_transitions(task, collection, prior, &bytes)
        {
            return self.response_error(task, error);
        }

        // The Loro row and its sparse projection answer the same reads, so a
        // projection that did not land fails the write before the document
        // changes.
        if let Err(error) = self.land_row_write(task, &row, &write, &predicted, &bytes) {
            return self.response_error(task, error);
        }
        self.checkpoint_coordinator.mark_dirty("crdt", 1);
        if let Some(spec) = returning {
            // No strict schema: a CRDT row's stored body is whatever
            // `encode_crdt_row` materialized from Loro, which is always
            // MessagePack regardless of the collection's storage mode.
            let doc = match returning_doc::from_stored(
                &bytes,
                &RowIdentity::from_user_key(document_id),
                None,
                &self.identity_column(
                    task.request.database_id.as_u64(),
                    tenant_id.as_u64(),
                    collection,
                ),
            ) {
                Ok(doc) => doc,
                Err(e) => return self.response_error(task, e),
            };
            match returning_rows::build_rows_payload(spec, rls_filters, &[doc], &self.crs_context())
            {
                Ok(payload) => self.response_with_payload(task, payload),
                Err(e) => self.response_error(task, ErrorCode::from(e)),
            }
        } else {
            self.response_affected(task, 1)
        }
    }

    /// Validate a merged CRDT row against the collection's typeguards.
    ///
    /// A CRDT collection declares no guard DEFAULT or VALUE, so nothing is
    /// injected. REQUIRED and type judge the fields in `assigned`, or every
    /// field when it is `None`. A CHECK judges every present field.
    fn check_crdt_row_guards(
        &self,
        task: &ExecutionTask,
        collection: &str,
        merged: &[u8],
        assigned: Option<&[String]>,
    ) -> crate::Result<()> {
        let config_key = (
            task.request.database_id,
            task.request.tenant_id,
            collection.to_string(),
        );
        let Some(config) = self.doc_configs.get(&config_key) else {
            return Ok(());
        };
        if config.type_guards.is_empty() {
            return Ok(());
        }
        // The merged row is a native object body.
        let row = nodedb_types::decode_object(merged).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("merged CRDT row of '{collection}' does not decode: {e}"),
        })?;
        crate::data::executor::enforcement::typeguard::check_type_guards(
            &config.type_guards,
            &row,
            assigned,
            &self.crs_context(),
        )
        .map_err(crate::Error::DataPlane)
    }

    /// The stored body of the row `surrogate` names, when the collection
    /// declares a transition rule and the row exists. `None` otherwise.
    fn crdt_transition_pre_image(
        &self,
        task: &ExecutionTask,
        collection: &str,
        surrogate: Surrogate,
    ) -> crate::Result<Option<Vec<u8>>> {
        let config_key = (
            task.request.database_id,
            task.request.tenant_id,
            collection.to_string(),
        );
        let Some(config) = self.doc_configs.get(&config_key) else {
            return Ok(None);
        };
        use crate::data::executor::enforcement::update_transitions::UpdateTransitionRules;
        if UpdateTransitionRules::of(&config.enforcement).is_empty() {
            return Ok(None);
        }
        // The row at its current version, as the materialize writes it.
        self.current_row_body(
            task.request.database_id.as_u64(),
            task.request.tenant_id.as_u64(),
            collection,
            &StorageKey::for_surrogate(surrogate),
        )
    }

    /// Judge the stored `prior` row → `merged` row change against the
    /// collection's state constraints and transition checks, with the
    /// writer's roles.
    fn check_crdt_row_transitions(
        &self,
        task: &ExecutionTask,
        collection: &str,
        prior: &[u8],
        merged: &[u8],
    ) -> crate::Result<()> {
        let config_key = (
            task.request.database_id,
            task.request.tenant_id,
            collection.to_string(),
        );
        self.check_stored_update_transitions(
            &config_key,
            collection,
            prior,
            merged,
            &task.request.user_roles,
        )
        .map_err(crate::Error::DataPlane)
    }

    /// Delete a document row: remove it from the sparse store with the full
    /// index cascade, then tombstone it in the collection's Loro doc, then
    /// emit the CDC delete event. Mirrors the point-delete apply path with
    /// `enforce = false`, since the write was already admitted on its origin.
    ///
    /// The Loro tombstone runs only after the storage commit. A tombstone
    /// error after the commit reverses the committed delete through the undo
    /// driver.
    pub(in crate::data::executor) fn execute_crdt_doc_delete(
        &mut self,
        task: &ExecutionTask,
        args: CrdtDocDelete<'_>,
    ) -> Response {
        let CrdtDocDelete {
            collection,
            document_id,
            surrogate,
            returning,
            rls_filters,
        } = args;
        debug!(core = self.core_id, %collection, %document_id, "crdt doc delete");
        // An unbound key names no stored row: the delete matches nothing.
        let Some(surrogate) = surrogate else {
            return self.point_dml_matched_nothing(task, returning, rls_filters);
        };
        if let Some(refusal) = crate::data::executor::handlers::unbound_surrogate::refuse_unbound(
            "crdt", collection, surrogate,
        ) {
            return self.response_error(task, refusal);
        }
        let tenant_id = task.request.tenant_id;
        // Opening the engine can fail, so it opens before storage changes.
        if let Err(e) = self.get_crdt_engine(task.request.database_id, tenant_id) {
            return self.response_error(task, e);
        }

        let tid = tenant_id.as_u64();
        let storage_key = StorageKey::for_surrogate(surrogate);
        let outcome = match self.delete_projected_row(task, tid, collection, document_id, surrogate)
        {
            Ok(outcome) => outcome,
            Err(e) => return self.response_error(task, ErrorCode::from(e)),
        };
        let row = DocumentRow {
            collection,
            storage_key,
        };
        // The storage delete is committed, so the Loro tombstone lands now. A
        // tombstone error reverses the committed delete: Loro and storage
        // then both still hold the row.
        let tombstone = self
            .get_crdt_engine(task.request.database_id, tenant_id)
            .and_then(|engine| engine.doc_delete(collection, document_id));
        if let Err(e) = tombstone {
            let mut undo = Vec::new();
            push_delete_undo(&mut undo, row, outcome);
            let reversed = self.undo_memory_effects(task.request.database_id.as_u64(), tid, undo);
            return self.response_error(task, abort_error(e, reversed));
        }
        self.checkpoint_coordinator.mark_dirty("crdt", 1);
        let prior_value = outcome.prior_value.clone();
        if self.recording_redo_undo() {
            let mut undo = Vec::new();
            push_delete_undo(&mut undo, row, outcome);
            self.record_redo_undo(undo);
        }

        // Emit the delete to the Event Plane only when a row was actually
        // removed, threading the pre-delete bytes through as `old_value` so
        // CDC/change-stream consumers observe the prior state.
        if let Some(prior_bytes) = prior_value.as_deref() {
            self.emit_document_delete_event(
                task,
                tid,
                collection,
                RowIdentity::from_user_key(document_id),
                Some(prior_bytes),
            );
        }

        // Project the pre-deletion row for RETURNING. `prior_value` is
        // only borrowed by the CDC emit above (via `.as_deref()`), so it is
        // still available here; the user-visible `document_id` fills the
        // identity column exactly like PointDelete.
        if let Some(spec) = returning {
            if let Some(prior_bytes) = prior_value.as_deref() {
                // The prior bytes are the stored row: the materialization
                // put Binary-Tuple-encodes it on a strict collection, so it
                // decodes under the collection's strict schema.
                let strict_schema =
                    self.resolve_strict_schema(task.request.database_id.as_u64(), tid, collection);
                let doc = match returning_doc::from_stored(
                    prior_bytes,
                    &RowIdentity::from_user_key(document_id),
                    strict_schema.as_ref(),
                    &self.identity_column(
                        task.request.database_id.as_u64(),
                        tenant_id.as_u64(),
                        collection,
                    ),
                ) {
                    Ok(doc) => doc,
                    Err(e) => return self.response_error(task, e),
                };
                match returning_rows::build_rows_payload(
                    spec,
                    rls_filters,
                    &[doc],
                    &self.crs_context(),
                ) {
                    Ok(payload) => self.response_with_payload(task, payload),
                    Err(e) => self.response_error(task, ErrorCode::from(e)),
                }
            } else {
                match returning_rows::build_rows_payload(
                    spec,
                    rls_filters,
                    &[],
                    &self.crs_context(),
                ) {
                    Ok(payload) => self.response_with_payload(task, payload),
                    Err(e) => self.response_error(task, ErrorCode::from(e)),
                }
            }
        } else {
            // No RETURNING: report what the delete actually removed. A tombstone
            // written over an already-absent document removes nothing.
            self.response_affected(task, u64::from(prior_value.is_some()))
        }
    }
}

#[cfg(test)]
#[path = "crdt_doc_tests.rs"]
mod tests;
