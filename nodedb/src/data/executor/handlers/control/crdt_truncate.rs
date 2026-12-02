// SPDX-License-Identifier: BUSL-1.1

//! `TRUNCATE` of a `crdt = true` document collection: `CrdtOp::DocTruncate`.
//!
//! The collection's rows live in its Loro document, and the sparse store
//! holds their projection. Each projected row leaves as a CRDT `DocDelete`
//! removes it: the sparse delete with its full index cascade first, then the
//! Loro tombstone, then the delete event. A bitemporal collection closes
//! each row's current version and keeps its history. A Loro row with no
//! projection then takes its tombstone as well, so the document holds no
//! row afterwards.
//!
//! The rows are enumerated when the op applies. The WAL record carries the
//! intent, so replay and every replica remove the rows their own state holds
//! at that point in the log.
//!
//! A row's identity is read from its stored body, as INSERT minted it: the
//! declared `PRIMARY KEY` column, else `id`, else `_rowid`. That identity is
//! the Loro row id, and the delete event names the row by it.
//!
//! Each row commits in its own storage transaction. An error before the
//! first removal refuses the statement with nothing changed. An error after
//! a row landed fail-stops the core. The WAL record stays, and the restart
//! replays the whole truncate.

use nodedb_types::StorageKey;
use nodedb_types::columnar::StrictSchema;
use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::fail_stop::FailStopCause;
use crate::data::executor::handlers::partial_refusal::refusal_after_rows;
use crate::data::executor::handlers::transaction::stage_write::stored_row_identity;
use crate::data::executor::handlers::transaction::undo::document_outcome::{
    DocumentRow, push_delete_undo,
};
use crate::data::executor::handlers::transaction::undo::memory::abort_error;
use crate::data::executor::task::ExecutionTask;

/// What every row of one CRDT truncate is removed under.
struct CrdtTruncateScope<'a> {
    task: &'a ExecutionTask,
    tid: u64,
    collection: &'a str,
    /// `Some` for a strict collection, whose stored bodies are Binary Tuples.
    strict_schema: Option<&'a StrictSchema>,
    /// The collection's declared `PRIMARY KEY` column, when it has one.
    declared_primary_key: Option<&'a str>,
}

impl CoreLoop {
    /// Remove every row of the CRDT collection `collection`, from its Loro
    /// document and from its projection. Answers `{"truncated": n}`, where
    /// `n` counts the projected rows removed.
    pub(in crate::data::executor) fn execute_crdt_doc_truncate(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        declared_primary_key: Option<&str>,
    ) -> Response {
        debug!(core = self.core_id, %collection, "crdt doc truncate");
        let tenant_id = task.request.tenant_id;
        let tid = tenant_id.as_u64();
        let database_id = task.request.database_id.as_u64();
        // Opening the engine can fail, so it opens before storage changes.
        if let Err(e) = self.get_crdt_engine(task.request.database_id, tenant_id) {
            return self.response_error(task, e);
        }
        let keys = match self.current_row_keys(database_id, tid, collection) {
            Ok(keys) => keys,
            Err(e) => return self.response_error(task, ErrorCode::from(e)),
        };
        let strict_schema = self.resolve_strict_schema(database_id, tid, collection);
        let scope = CrdtTruncateScope {
            task,
            tid,
            collection,
            strict_schema: strict_schema.as_ref(),
            declared_primary_key,
        };

        let mut truncated = 0usize;
        for storage_key in keys {
            match self.crdt_truncate_row(&scope, storage_key) {
                Ok(true) => truncated += 1,
                Ok(false) => {}
                Err(e) => return self.crdt_truncate_stopped(&scope, truncated, e),
            }
        }

        // A Loro row the projection never held takes its tombstone too, so
        // a later merge or snapshot export holds no truncated row.
        let unprojected = match self.get_crdt_engine(task.request.database_id, tenant_id) {
            Ok(engine) => engine.row_ids(collection),
            Err(e) => return self.crdt_truncate_stopped(&scope, truncated, e),
        };
        let mut tombstoned = 0usize;
        for row_id in &unprojected {
            let tombstone = self
                .get_crdt_engine(task.request.database_id, tenant_id)
                .and_then(|engine| engine.doc_delete(collection, row_id));
            if let Err(e) = tombstone {
                return self.crdt_truncate_stopped(&scope, truncated + tombstoned, e);
            }
            tombstoned += 1;
        }

        if truncated + tombstoned > 0 {
            self.checkpoint_coordinator
                .mark_dirty("crdt", truncated + tombstoned);
        }
        if truncated > 0 {
            self.invalidate_aggregate_cache_for_collection(database_id, tid, collection);
        }
        debug!(core = self.core_id, %collection, truncated, tombstoned, "crdt doc truncate complete");
        self.truncate_response(task, truncated)
    }

    /// Remove one projected row and tombstone its Loro row. `Ok(false)` when
    /// the row was already gone.
    ///
    /// A tombstone error reverses this row's committed delete, so the row
    /// stays in both stores or leaves both.
    fn crdt_truncate_row(
        &mut self,
        s: &CrdtTruncateScope<'_>,
        storage_key: StorageKey,
    ) -> crate::Result<bool> {
        let (task, tid, collection) = (s.task, s.tid, s.collection);
        let database_id = task.request.database_id.as_u64();
        let Some(body) = self.current_row_body(database_id, tid, collection, &storage_key)? else {
            return Ok(false);
        };
        // The identity INSERT minted for this row. It is the Loro row id.
        let identity =
            stored_row_identity(&body, s.strict_schema, s.declared_primary_key, storage_key);
        let outcome = self.delete_projected_row(
            task,
            tid,
            collection,
            identity.as_str(),
            storage_key.surrogate(),
        )?;
        let row = DocumentRow {
            collection,
            storage_key,
        };
        // The storage delete is committed, so the Loro tombstone lands now.
        let tombstone = self
            .get_crdt_engine(task.request.database_id, task.request.tenant_id)
            .and_then(|engine| engine.doc_delete(collection, identity.as_str()));
        if let Err(e) = tombstone {
            let mut undo = Vec::new();
            push_delete_undo(&mut undo, row, outcome);
            let reversed = self.undo_memory_effects(database_id, tid, undo);
            return Err(abort_error(e, reversed));
        }
        let prior_value = outcome.prior_value.clone();
        if self.recording_redo_undo() {
            let mut undo = Vec::new();
            push_delete_undo(&mut undo, row, outcome);
            self.record_redo_undo(undo);
        }
        let Some(prior_bytes) = prior_value else {
            return Ok(false);
        };
        // One delete event per removed row, as a CRDT `DocDelete` emits.
        // Sync peers and shapes drop the row by this identity.
        self.emit_document_delete_event(
            task,
            tid,
            collection,
            identity,
            Some(prior_bytes.as_slice()),
        );
        Ok(true)
    }

    /// The answer of a truncate that stopped at `e` after `landed` rows
    /// left the collection.
    ///
    /// With no row landed, the refusal claims nothing applied. Otherwise the
    /// Loro document and the projection hold part of the truncate, so the
    /// core fail-stops. The refusal keeps the WAL record, and the restart
    /// replays the whole truncate.
    fn crdt_truncate_stopped(
        &mut self,
        s: &CrdtTruncateScope<'_>,
        landed: usize,
        e: crate::Error,
    ) -> Response {
        if landed > 0 {
            self.fail_stop_core(
                FailStopCause::PostInstallFailed,
                &format!(
                    "TRUNCATE of CRDT collection '{}' removed {landed} rows, then stopped: {e}",
                    s.collection
                ),
            );
        }
        let code = refusal_after_rows(landed as u64, ErrorCode::from(e));
        self.response_error(s.task, code)
    }
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::ValidTimeChange;
    use nodedb_types::Surrogate;

    use super::*;
    use crate::bridge::envelope::Status;
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
    use crate::data::executor::handlers::control::crdt_doc::CrdtDocUpsert;
    use crate::engine::document::store::CollectionConfig;
    use crate::types::{DatabaseId, TenantId};

    const DB: u64 = 0;
    const TID: u64 = 1;
    const COLL: &str = "notes";

    /// Upsert row `id` with surrogate `surrogate`. The fields name the row
    /// under `id`, as a SQL INSERT row does.
    fn upsert(core: &mut CoreLoop, task: &ExecutionTask, id: &str, surrogate: u32) {
        let fields = std::collections::HashMap::from([
            ("id".to_string(), nodedb_types::Value::String(id.into())),
            ("body".to_string(), nodedb_types::Value::String("x".into())),
        ]);
        let fields =
            nodedb_physical::physical_plan::encode_fields_body(&fields).expect("fields body");
        let response = core.execute_crdt_doc_upsert(
            task,
            CrdtDocUpsert {
                collection: COLL,
                document_id: id,
                fields: &fields,
                surrogate: Surrogate::new(surrogate),
                partial: false,
                valid_time: ValidTimeChange::default(),
                returning: None,
                rls_filters: &[],
                judge_guards: true,
            },
        );
        assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    }

    fn loro_rows(core: &mut CoreLoop) -> Vec<String> {
        core.get_crdt_engine(DatabaseId::DEFAULT, TenantId::new(TID))
            .expect("engine")
            .row_ids(COLL)
    }

    fn stored(core: &CoreLoop, surrogate: u32) -> Option<Vec<u8>> {
        core.sparse
            .get(
                DB,
                TID,
                COLL,
                &StorageKey::for_surrogate(Surrogate::new(surrogate)),
            )
            .expect("read back")
    }

    fn truncated_count(response: &Response) -> serde_json::Value {
        let payload =
            nodedb_types::json_from_msgpack(response.payload.as_bytes()).expect("payload decodes");
        payload["truncated"].clone()
    }

    /// The truncate removes every row from the Loro document and from its
    /// projection, and counts the projected rows.
    #[test]
    fn a_crdt_truncate_empties_both_stores() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        let task = make_default_task();
        upsert(&mut core, &task, "n1", 7);
        upsert(&mut core, &task, "n2", 8);
        assert_eq!(loro_rows(&mut core).len(), 2);

        let response = core.execute_crdt_doc_truncate(&task, COLL, None);

        assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
        assert_eq!(truncated_count(&response), serde_json::json!(2));
        assert!(loro_rows(&mut core).is_empty(), "the Loro rows remain");
        assert!(stored(&core, 7).is_none());
        assert!(stored(&core, 8).is_none());
    }

    /// A Loro row with no projection takes its tombstone too, and counts
    /// no removed row.
    #[test]
    fn a_crdt_truncate_tombstones_an_unprojected_loro_row() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        let task = make_default_task();
        core.get_crdt_engine(DatabaseId::DEFAULT, TenantId::new(TID))
            .expect("engine")
            .doc_upsert(COLL, "loose", &[("body", loro::LoroValue::I64(1))])
            .expect("loro write");

        let response = core.execute_crdt_doc_truncate(&task, COLL, None);

        assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
        assert_eq!(truncated_count(&response), serde_json::json!(0));
        assert!(loro_rows(&mut core).is_empty());
    }

    /// A bitemporal collection closes each row's current version and keeps
    /// the version before it.
    #[test]
    fn a_bitemporal_crdt_truncate_keeps_history() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        let task = make_default_task();
        let mut config = CollectionConfig::new(COLL);
        config.bitemporal = true;
        core.doc_configs.insert(
            (DatabaseId::DEFAULT, TenantId::new(TID), COLL.to_string()),
            config,
        );
        upsert(&mut core, &task, "n1", 7);
        let before = core.bitemporal_ordinal();

        let response = core.execute_crdt_doc_truncate(&task, COLL, None);

        assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
        let key = StorageKey::for_surrogate(Surrogate::new(7));
        let current = core
            .sparse
            .versioned_get_as_of(DB, TID, COLL, &key, None, None)
            .expect("current read");
        assert!(current.is_none(), "the row has no current version");
        let earlier = core
            .sparse
            .versioned_get_as_of(DB, TID, COLL, &key, Some(before), None)
            .expect("history read");
        assert!(earlier.is_some(), "the row keeps its history");
        assert!(loro_rows(&mut core).is_empty());
    }
}
