// SPDX-License-Identifier: BUSL-1.1

//! CRDT block-list handlers: insert / delete / move a block within a
//! document's Loro list container.
//!
//! Each op is predicted first (`TenantCrdtEngine::predict_row`): the deep
//! row it leaves, block lists resolved, computed from the row alone with no
//! change to the document. The handler writes that row into the sparse
//! document store, and only then runs the op on the CRDT document. SQL and
//! point reads see the blocks at once. A projection that fails leaves the
//! document unchanged, nested containers and version vector included. The
//! cost is the row's size, never the collection's.

use nodedb_types::Surrogate;
use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use nodedb_crdt::state::RowWrite;
use nodedb_physical::physical_plan::ValidTimeChange;

/// The block list a list op targets, and the document it lives in.
pub(in crate::data::executor) struct CrdtListTarget<'a> {
    pub collection: &'a str,
    pub document_id: &'a str,
    pub list_path: &'a str,
    /// The parent document's surrogate. Keys its sparse projection.
    pub surrogate: Surrogate,
}

impl CoreLoop {
    /// Insert a block (LoroMap) into a document's block list.
    pub(in crate::data::executor) fn execute_crdt_list_insert(
        &mut self,
        task: &ExecutionTask,
        target: CrdtListTarget<'_>,
        index: usize,
        fields: &[u8],
    ) -> Response {
        let CrdtListTarget {
            collection,
            document_id,
            list_path,
            ..
        } = target;
        debug!(core = self.core_id, %collection, %document_id, list_path, index, "crdt list insert");
        // A body that does not decode is refused. An empty block in its
        // place would drop the caller's fields.
        let fields = match nodedb_physical::physical_plan::decode_fields_body(fields) {
            Ok(fields) => fields,
            Err(detail) => {
                return self.response_error(
                    task,
                    ErrorCode::DataException {
                        detail: format!(
                            "list insert into '{collection}'/'{document_id}' at '{list_path}': \
                             {detail}"
                        ),
                    },
                );
            }
        };
        let fields = match nodedb_crdt::loro_value::fields_to_loro_map(&fields) {
            Ok(fields) => fields.into_iter().collect::<Vec<_>>(),
            Err(error) => return self.response_error(task, ErrorCode::from(&error)),
        };
        let write = RowWrite::ListInsert {
            list_path,
            index,
            fields: &fields,
        };
        self.land_list_write(task, &target, &write)
    }

    /// Delete a block from a document's block list.
    pub(in crate::data::executor) fn execute_crdt_list_delete(
        &mut self,
        task: &ExecutionTask,
        target: CrdtListTarget<'_>,
        index: usize,
    ) -> Response {
        let CrdtListTarget {
            collection,
            document_id,
            list_path,
            ..
        } = target;
        debug!(core = self.core_id, %collection, %document_id, list_path, index, "crdt list delete");
        self.land_list_write(task, &target, &RowWrite::ListDelete { list_path, index })
    }

    /// Move a block within a document's block list.
    pub(in crate::data::executor) fn execute_crdt_list_move(
        &mut self,
        task: &ExecutionTask,
        target: CrdtListTarget<'_>,
        from_index: usize,
        to_index: usize,
    ) -> Response {
        let CrdtListTarget {
            collection,
            document_id,
            list_path,
            ..
        } = target;
        debug!(core = self.core_id, %collection, %document_id, list_path, from_index, to_index, "crdt list move");
        let write = RowWrite::ListMove {
            list_path,
            from: from_index,
            to: to_index,
        };
        self.land_list_write(task, &target, &write)
    }

    /// Predict `write`, project the predicted row, then run `write`.
    ///
    /// A write that changes nothing (a move onto its own index) is checked
    /// against the row and answers Ok. It projects nothing, records no
    /// operation, and emits no change event.
    fn land_list_write(
        &mut self,
        task: &ExecutionTask,
        target: &CrdtListTarget<'_>,
        write: &RowWrite<'_>,
    ) -> Response {
        if write.changes_nothing() {
            let checked = self
                .get_crdt_engine(task.request.database_id, task.request.tenant_id)
                .and_then(|engine| {
                    engine.predict_row(target.collection, target.document_id, write)
                });
            return match checked {
                Ok(_) => self.response_ok(task),
                Err(error) => self.response_error(task, ErrorCode::from(error)),
            };
        }
        let row = super::crdt_materialize::ProjectedRow {
            collection: target.collection,
            document_id: target.document_id,
            surrogate: target.surrogate,
            index_text: true,
            // A block-list op names no valid time: the row keeps its interval.
            valid_time: ValidTimeChange::default(),
        };
        let landed = self
            .predict_row_body(task, &row, write)
            .and_then(|(predicted, body)| {
                self.land_row_write(task, &row, write, &predicted, &body)
            });
        match landed {
            Ok(()) => {
                self.checkpoint_coordinator.mark_dirty("crdt", 1);
                self.response_ok(task)
            }
            Err(error) => self.response_error(task, ErrorCode::from(error)),
        }
    }
}

#[cfg(test)]
#[path = "crdt_list_tests.rs"]
mod tests;
