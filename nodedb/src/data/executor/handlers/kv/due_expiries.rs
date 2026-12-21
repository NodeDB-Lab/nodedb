// SPDX-License-Identifier: BUSL-1.1

//! `MetaOp::KvDueExpiries`: the KV keys whose TTL passed on this core.
//!
//! The core hands its wheel's passed entries to its due set, then answers
//! at most `limit` of them as one msgpack array of `DueExpiry`. It reaps
//! nothing: the data group's leader proposes each reap through write
//! admission (`control::kv_expiry`).

use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use crate::engine::kv::DueExpiry;

impl CoreLoop {
    pub(in crate::data::executor) fn execute_kv_due_expiries(
        &mut self,
        task: &ExecutionTask,
        limit: u32,
        skip_databases: &[u64],
    ) -> Response {
        self.kv_engine
            .collect_due_expiries(crate::engine::kv::current_ms());
        let due: Vec<DueExpiry> = self
            .kv_engine
            .due_expiries(usize::try_from(limit).unwrap_or(usize::MAX), skip_databases);
        match zerompk::to_msgpack_vec(&due) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(
                task,
                crate::Error::Serialization {
                    format: "msgpack".into(),
                    detail: format!("kv due expiries: {e}"),
                },
            ),
        }
    }
}

#[cfg(test)]
#[path = "due_expiries_tests.rs"]
mod tests;
