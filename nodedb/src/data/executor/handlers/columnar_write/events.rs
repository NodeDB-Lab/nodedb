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
#[path = "events_tests.rs"]
mod tests;
