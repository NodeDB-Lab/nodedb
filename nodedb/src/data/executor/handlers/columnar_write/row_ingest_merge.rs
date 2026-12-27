// SPDX-License-Identifier: BUSL-1.1

//! The ON CONFLICT DO UPDATE merge of a columnar batch row into its prior row.

use nodedb_physical::physical_plan::document::UpdateValue;
use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::value::Value;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::upsert::apply_on_conflict_updates;
use crate::data::executor::task::ExecutionTask;

use super::schema::{ndb_field_to_value, row_values_to_object};

impl CoreLoop {
    /// Merge an incoming row into its prior row by the ON CONFLICT DO UPDATE
    /// assignments.
    pub(super) fn merge_on_conflict(
        &self,
        task: &ExecutionTask,
        schema: &ColumnarSchema,
        prior: &[Value],
        values: &[Value],
        on_conflict_updates: &[(String, UpdateValue)],
    ) -> Result<Vec<Value>, Response> {
        let existing_val = row_values_to_object(schema, prior);
        let excluded_val = row_values_to_object(schema, values);
        let merged = match apply_on_conflict_updates(
            existing_val,
            &excluded_val,
            on_conflict_updates,
            &self.crs_context(),
        ) {
            Ok(v) => v,
            Err(e) => return Err(self.response_error(task, e)),
        };
        let merged_obj = match merged {
            nodedb_types::Value::Object(m) => m,
            _ => {
                return Err(self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: "merged ON CONFLICT value was not an object".into(),
                    },
                ));
            }
        };
        schema
            .columns
            .iter()
            .map(|col| ndb_field_to_value(merged_obj.get(&col.name), col))
            .collect::<Result<Vec<Value>, crate::Error>>()
            .map_err(|e| self.response_error(task, ErrorCode::from(e)))
    }
}
