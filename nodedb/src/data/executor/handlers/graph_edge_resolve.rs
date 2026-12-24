// SPDX-License-Identifier: BUSL-1.1

//! Read-only resolve pass for a governed `GraphOp::EdgeDelete`. Reads the
//! edge's stored property object, decides the policy against it, and writes
//! nothing. Success answers the [`EdgePrecondition`] the decision holds for,
//! and the Control Plane proposes the delete with a decided check and that
//! precondition. A refusal matches the direct delete's error.

use nodedb_physical::physical_plan::{EdgePrecondition, GraphOp};

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;
use crate::types::TenantId;

impl CoreLoop {
    /// Decide the wrapped delete's policy against the edge's stored image.
    pub(in crate::data::executor) fn execute_edge_delete_resolve(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        inner: &GraphOp,
    ) -> Response {
        let GraphOp::EdgeDelete {
            collection,
            src_id,
            label,
            dst_id,
            edge_id,
            rls_write_check,
            ..
        } = inner
        else {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: "graph resolve pass wraps a plan that is not an edge delete".into(),
                },
            );
        };

        // A read error is not an absent edge: the pre-image it answers pins
        // the delete that follows.
        let stored = match self.edge_store.get_edge_with_id(
            task.request.database_id.as_u64(),
            TenantId::new(tid),
            collection.as_str(),
            src_id,
            label,
            dst_id,
            edge_id,
        ) {
            Ok(stored) => stored,
            Err(error) => return self.response_error(task, error),
        };

        match crate::data::executor::handlers::rls_write_gate::admit_edge_properties(
            rls_write_check,
            stored.as_deref(),
            tid,
            collection.as_str(),
            &self.crs_context(),
        ) {
            Ok(()) => match response_codec::encode(&EdgePrecondition::from_stored(stored)) {
                Ok(payload) => self.response_with_payload(task, payload),
                Err(error) => self.response_error(task, error),
            },
            Err(error) => self.response_error(task, error),
        }
    }
}
