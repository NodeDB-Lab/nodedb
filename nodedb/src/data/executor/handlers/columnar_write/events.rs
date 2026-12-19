// SPDX-License-Identifier: BUSL-1.1

//! Write events of a columnar mutation.
//!
//! Emits [`WriteEvent`]s to the Event Plane only when an Event Plane consumer
//! reads the collection (`self.events.interest.consumes(...)`) and NOT during
//! boot/restart WAL replay. Each row image is built as a user-visible object
//! via [`row_values_to_user_object`] and encoded with
//! [`nodedb_types::value_to_msgpack`].

use nodedb_types::Value;
use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::surrogate::Surrogate;
use nodedb_types::value_to_pk_string;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::event_emit::RowWriteEvent;
use crate::data::executor::handlers::columnar_row_key::ColumnarKeyColumns;
use crate::data::executor::task::ExecutionTask;
use crate::engine::document::store::RowIdentity;
use crate::event::WriteOp;
use crate::event::types::RowId;

use super::schema::row_values_to_user_object;

/// Derive a [`RowId`] from a schema-ordered columnar row using its primary
/// key columns, falling back to `fallback_surrogate` or [`RowId::Batch`] when
/// the schema declares no primary key or a key cell cannot be stringified.
pub(in crate::data::executor) fn columnar_row_id(
    schema: &ColumnarSchema,
    row: &[Value],
    fallback_surrogate: Option<Surrogate>,
) -> RowId {
    let fallback = || {
        fallback_surrogate
            .map(|s| RowId::row(RowIdentity::for_surrogate(s)))
            .unwrap_or(RowId::Batch)
    };
    let Ok(key_cols) = ColumnarKeyColumns::require(schema, "EVENT") else {
        return fallback();
    };
    let Ok(key_val) = key_cols.key_of(row, "") else {
        return fallback();
    };
    let pk_str = match key_val {
        Value::Array(parts) => parts
            .iter()
            .map(value_to_pk_string)
            .collect::<Option<Vec<_>>>()
            .map(|s| s.join("\x1f")),
        scalar => value_to_pk_string(&scalar),
    };
    match pk_str {
        Some(s) => RowId::row(RowIdentity::from_user_key(s)),
        None => fallback(),
    }
}

impl CoreLoop {
    /// Whether a live autocommit write or committed-redo install into
    /// `collection` owes the Event Plane its row events.
    pub(in crate::data::executor) fn columnar_emits_events(
        &self,
        task: &ExecutionTask,
        collection: &str,
    ) -> bool {
        !self.replaying_wal
            && self.events.producer.is_some()
            && self
                .events
                .interest
                .consumes(task.request.database_id, collection)
    }

    /// Encode `new_row` and `old_row` as user-visible MessagePack objects and
    /// emit one [`WriteOp`] event to the Event Plane.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::data::executor) fn emit_columnar_row_event(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        schema: &ColumnarSchema,
        op: WriteOp,
        row_id: RowId,
        new_row: Option<&[Value]>,
        old_row: Option<&[Value]>,
    ) {
        let new_bytes = match new_row {
            Some(row) => {
                let obj = row_values_to_user_object(schema, row);
                match nodedb_types::value_to_msgpack(&obj) {
                    Ok(bytes) => Some(bytes),
                    Err(error) => {
                        tracing::error!(
                            collection,
                            error = %error,
                            "a stored columnar new row did not encode; no event emitted for it"
                        );
                        return;
                    }
                }
            }
            None => None,
        };
        let old_bytes = match old_row {
            Some(row) => {
                let obj = row_values_to_user_object(schema, row);
                match nodedb_types::value_to_msgpack(&obj) {
                    Ok(bytes) => Some(bytes),
                    Err(error) => {
                        tracing::error!(
                            collection,
                            error = %error,
                            "a stored columnar old row did not encode; no event emitted for it"
                        );
                        return;
                    }
                }
            }
            None => None,
        };
        self.emit_event_with_row_id_as(
            task,
            task.request.event_source,
            RowWriteEvent {
                collection,
                op,
                row_id,
                new_value: new_bytes.as_deref(),
                old_value: old_bytes.as_deref(),
                valid_interval: None,
                image_fault: None,
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use nodedb_physical::physical_plan::{ColumnarInsertIntent, ColumnarOp, UpdateValue};
    use nodedb_query::scan_filter::FilterOp;
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
    use nodedb_types::{QualifiedCollection, RlsWriteCheck, Value};
    use nodedb_wal::record::{RecordType, WalRecordArgs};
    use nodedb_wal::{TombstoneSet, WalRecord};

    use super::*;
    use crate::bridge::envelope::{PhysicalPlan, Status};
    use crate::bridge::scan_filter::ScanFilter;
    use crate::data::executor::core_loop::tests::make_core_with_dir;
    use crate::data::executor::handlers::columnar_mutation::ColumnarDml;
    use crate::data::executor::handlers::columnar_write::ColumnarInsertParams;
    use crate::event::bus::{EventConsumerRx, create_event_bus_with_capacity};
    use crate::event::interest::{EventInterest, Interest, InterestSlice, InterestSources};
    use crate::event::types::WriteEvent;
    use crate::types::{DatabaseId, Lsn, TenantId, VShardId};

    const TENANT: u64 = 1;
    const COLLECTION: &str = "orders_col";

    fn test_schema() -> (ColumnarSchema, Vec<u8>) {
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("v", ColumnType::Int64),
        ])
        .expect("schema");
        let bytes = zerompk::to_msgpack_vec(&schema).expect("schema bytes");
        (schema, bytes)
    }

    fn task_at(lsn: u64) -> ExecutionTask {
        let mut task = CoreLoop::replay_task(
            TenantId::new(TENANT),
            DatabaseId::DEFAULT,
            VShardId::new(0),
            PhysicalPlan::Columnar(ColumnarOp::Truncate {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
                restart_identity: false,
                system_from: None,
                erase_history: false,
                provenance: None,
            }),
            Some(Lsn::new(lsn)),
        );
        task.request.commit_hlc = Some(42_000_000);
        task
    }

    fn wire_events(core: &mut CoreLoop, consumed: &[&str]) -> EventConsumerRx {
        let (mut producers, mut consumers) = create_event_bus_with_capacity(1, 64);
        core.set_event_producer(producers.pop().expect("producer"));
        let triggers = InterestSlice::new();
        let mut interest = Interest::default();
        for collection in consumed {
            interest.insert(DatabaseId::DEFAULT, collection);
        }
        triggers.publish(interest);
        let set = EventInterest::new();
        set.install(InterestSources {
            triggers,
            ..InterestSources::default()
        });
        core.set_event_interest(set);
        consumers.pop().expect("consumer")
    }

    fn drain(events: &mut EventConsumerRx) -> Vec<WriteEvent> {
        std::iter::from_fn(|| events.try_recv()).collect()
    }

    fn insert_rows(
        core: &mut CoreLoop,
        lsn: u64,
        intent: ColumnarInsertIntent,
        vals: &[(i64, i64)],
    ) {
        let (_schema, schema_bytes) = test_schema();
        let rows: Vec<Value> = vals
            .iter()
            .map(|(id, v)| {
                Value::Object(HashMap::from([
                    ("id".to_string(), Value::Integer(*id)),
                    ("v".to_string(), Value::Integer(*v)),
                ]))
            })
            .collect();
        let payload = nodedb_types::value_to_msgpack(&Value::Array(rows)).expect("payload");
        let task = task_at(lsn);
        let resp = core.execute_columnar_insert(
            &task,
            ColumnarInsertParams {
                collection: COLLECTION,
                payload: &payload,
                format: "msgpack",
                intent,
                on_conflict_updates: &[],
                surrogates: &[],
                schema_bytes: &schema_bytes,
                provenance: None,
                system_from: None,
                restored_versions: &[],
                rls_write_check: &RlsWriteCheck::NoPolicyApplies,
                returning: None,
                rls_filters: &[],
                spatial_undo: None,
            },
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    }

    fn decode_v(bytes: &[u8]) -> i64 {
        let val = nodedb_types::value_from_msgpack(bytes).expect("decode row");
        val.as_object()
            .and_then(|m| m.get("v"))
            .and_then(Value::as_i64)
            .expect("v field")
    }

    #[test]
    fn insert_skip_and_upsert_emit_expected_events() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let mut events = wire_events(&mut core, &[COLLECTION]);

        insert_rows(
            &mut core,
            10,
            ColumnarInsertIntent::Insert,
            &[(1, 100), (2, 200)],
        );
        let emitted = drain(&mut events);
        assert_eq!(emitted.len(), 2);
        assert_eq!(emitted[0].op, WriteOp::Insert);
        assert_eq!(emitted[0].row_id.as_str(), "1");
        assert!(emitted[0].old_value.is_none());
        assert_eq!(decode_v(emitted[0].new_value.as_deref().expect("new")), 100);
        assert_eq!(emitted[1].op, WriteOp::Insert);
        assert_eq!(emitted[1].row_id.as_str(), "2");

        // InsertIfAbsent skips id=1 and only emits Insert for id=3.
        insert_rows(
            &mut core,
            11,
            ColumnarInsertIntent::InsertIfAbsent,
            &[(1, 999), (3, 300)],
        );
        let emitted = drain(&mut events);
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0].op, WriteOp::Insert);
        assert_eq!(emitted[0].row_id.as_str(), "3");
        assert_eq!(decode_v(emitted[0].new_value.as_deref().expect("new")), 300);

        // Put overwrite on id=1 emits Update with old_value and new_value.
        insert_rows(&mut core, 12, ColumnarInsertIntent::Put, &[(1, 150)]);
        let emitted = drain(&mut events);
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0].op, WriteOp::Update);
        assert_eq!(emitted[0].row_id.as_str(), "1");
        assert_eq!(decode_v(emitted[0].old_value.as_deref().expect("old")), 100);
        assert_eq!(decode_v(emitted[0].new_value.as_deref().expect("new")), 150);
    }

    #[test]
    fn predicate_update_and_delete_emit_events() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let mut events = wire_events(&mut core, &[COLLECTION]);

        insert_rows(
            &mut core,
            10,
            ColumnarInsertIntent::Insert,
            &[(1, 10), (2, 20)],
        );
        assert_eq!(drain(&mut events).len(), 2);

        let filter = zerompk::to_msgpack_vec(&vec![ScanFilter {
            field: "id".to_string(),
            op: FilterOp::Eq,
            value: Value::Integer(1),
            clauses: Vec::new(),
            expr: None,
        }])
        .expect("filter");
        let updates = vec![(
            "v".to_string(),
            UpdateValue::Literal(
                nodedb_types::value_to_msgpack(&Value::Integer(99)).expect("msgpack"),
            ),
        )];
        let upd_task = task_at(11);
        let upd_resp = core.execute_columnar_update(
            &upd_task,
            ColumnarDml {
                collection: COLLECTION,
                filter_bytes: &filter,
                system_from: None,
                rls_write_check: &RlsWriteCheck::NoPolicyApplies,
                returning: None,
                rls_filters: &[],
            },
            &updates,
            None,
        );
        assert_eq!(upd_resp.status, Status::Ok, "{:?}", upd_resp.error_code);
        let emitted = drain(&mut events);
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0].op, WriteOp::Update);
        assert_eq!(emitted[0].row_id.as_str(), "1");
        assert_eq!(decode_v(emitted[0].old_value.as_deref().expect("old")), 10);
        assert_eq!(decode_v(emitted[0].new_value.as_deref().expect("new")), 99);

        let del_task = task_at(12);
        let del_resp = core.execute_columnar_delete(
            &del_task,
            ColumnarDml {
                collection: COLLECTION,
                filter_bytes: &filter,
                system_from: None,
                rls_write_check: &RlsWriteCheck::NoPolicyApplies,
                returning: None,
                rls_filters: &[],
            },
            None,
            None,
        );
        assert_eq!(del_resp.status, Status::Ok, "{:?}", del_resp.error_code);
        let emitted = drain(&mut events);
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0].op, WriteOp::Delete);
        assert_eq!(emitted[0].row_id.as_str(), "1");
        assert_eq!(decode_v(emitted[0].old_value.as_deref().expect("old")), 99);
        assert!(emitted[0].new_value.is_none());
    }

    #[test]
    fn unconsumed_collection_emits_nothing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let mut events = wire_events(&mut core, &["other_col"]);

        insert_rows(&mut core, 10, ColumnarInsertIntent::Insert, &[(1, 10)]);
        assert!(drain(&mut events).is_empty());
    }

    #[test]
    fn restart_replay_emits_nothing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let mut events = wire_events(&mut core, &[COLLECTION]);

        let (schema, _) = test_schema();
        core.columnar_engines.insert(
            (
                DatabaseId::DEFAULT,
                TenantId::new(TENANT),
                COLLECTION.to_string(),
            ),
            nodedb_columnar::MutationEngine::new(COLLECTION.to_string(), schema),
        );
        let row = Value::Object(HashMap::from([
            ("id".to_string(), Value::Integer(1)),
            ("v".to_string(), Value::Integer(10)),
        ]));
        let row_bytes = nodedb_types::value_to_msgpack(&Value::Array(vec![row])).expect("row");
        let wal_payload = crate::control::server::wal_dispatch::encode_columnar_batch_payload(
            crate::control::server::wal_dispatch::ColumnarBatchRecord {
                collection: COLLECTION,
                payload: &row_bytes,
                provenance: None,
                surrogates: &[],
                conflict_policy: &crate::wal::ColumnarConflictPolicy::replace(),
                system_from: None,
                restored_versions: &[],
            },
        )
        .expect("wal payload");
        let record = WalRecord::new(WalRecordArgs {
            record_type: RecordType::TimeseriesBatch as u32,
            lsn: 5,
            tenant_id: TENANT,
            vshard_id: 0,
            database_id: 0,
            payload: wal_payload,
            encryption_key: None,
            preamble_bytes: None,
        })
        .expect("record");
        core.replay_all_wal(&[record], 1, &TombstoneSet::new())
            .expect("replay");

        assert!(drain(&mut events).is_empty());
    }
}
