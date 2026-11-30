// SPDX-License-Identifier: BUSL-1.1

//! Write-batch coalescing: amortizes redb fsync across consecutive PointPut tasks.

use tracing::debug;

use crate::bridge::envelope::{ErrorCode, PhysicalPlan, Priority};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::priority_queues::QueuedTask;
use crate::data::executor::core_loop::redo_image::{WriteSetRow, versioned_point_images};
use crate::data::executor::handlers::transaction::redo_apply::same_pin_set;
use crate::data::executor::task::ExecutionTask;
use crate::data::io::io_metrics::{TIER_CRITICAL, TIER_HIGH, TIER_LOW};
use nodedb_physical::physical_plan::DocumentOp;

/// Whether a task is a `PointPut` this coalescing path may absorb.
///
/// A put carrying a `RETURNING` projection is excluded: this path answers every
/// batched task with a bare OK, which carries no row payload, so absorbing one
/// would drop the rows the statement asked for. It falls through to `poll_one`
/// and the single-put handler, which projects the stored post-image.
///
/// A put whose body is over the row image limit is excluded too, and runs
/// alone. A put whose body is within the limit can still install images
/// past it: defaults, generated columns and the stored encoding are known
/// only after apply. Such a refusal fails that put alone too, through
/// `write_batch_isolate`.
fn is_batchable_put(task: &ExecutionTask) -> bool {
    matches!(
        task.plan(),
        PhysicalPlan::Document(DocumentOp::PointPut {
            returning: None,
            value,
            ..
        }) if value.len() <= nodedb_types::MAX_ROW_IMAGE_BYTES
    )
}

impl CoreLoop {
    /// Batch-coalesce consecutive PointPut tasks from the task queue.
    ///
    /// Opens ONE redb WriteTransaction, executes all PointPuts within it,
    /// commits once, and sends individual responses. This amortizes the
    /// fsync cost across N writes instead of paying it per-write.
    ///
    /// Returns the number of tasks processed (0 if the front of the queue
    /// is not a batchable PointPut, in which case the caller should fall
    /// back to `poll_one`).
    pub fn poll_write_batch(&mut self) -> usize {
        // While an install fence is armed, every task passes it in
        // `poll_one` one at a time.
        if self.install_fence.is_some() {
            return 0;
        }
        let saved_cycle = self.drain_cycle;
        // Check if the next scheduled task is a non-expired batchable PointPut.
        let front_is_put = self
            .task_queue
            .peek_next(self.drain_cycle)
            .is_some_and(|t| {
                is_batchable_put(t) && !t.is_expired() && !self.requires_point_put_hooks(t)
            });
        // While a staged Calvin transaction owns rows, every write passes the
        // fence in `poll_one` one at a time.
        if !front_is_put || !self.calvin.commit_pending.is_empty() {
            return 0;
        }

        // Collect consecutive non-expired PointPuts (max 64) following the
        // 8:4:2 priority drain ratio. The batch applies under one judged view,
        // so a put joins only when its pins are the batch's pin set.
        let mut queued_batch: Vec<QueuedTask> = Vec::with_capacity(64);
        while queued_batch.len() < 64 {
            let is_put = self
                .task_queue
                .peek_next(self.drain_cycle)
                .is_some_and(|t| {
                    is_batchable_put(t)
                        && !t.is_expired()
                        && !self.requires_point_put_hooks(t)
                        && queued_batch.first().is_none_or(|first| {
                            same_pin_set(
                                first.task.request.config_pins.as_deref(),
                                t.request.config_pins.as_deref(),
                            )
                        })
                });
            if !is_put {
                break;
            }
            if let Some(qt) = self.task_queue.pop_next(&mut self.drain_cycle) {
                queued_batch.push(qt);
            } else {
                break;
            }
        }

        // Single write: no batching benefit, let poll_one handle it
        // (poll_one also handles idempotency cache and other bookkeeping).
        if queued_batch.len() <= 1 {
            for qt in queued_batch.into_iter().rev() {
                self.task_queue.push_front_queued(qt);
            }
            self.drain_cycle = saved_cycle;
            return 0;
        }

        // A batch with a journalled put runs journalled as a whole: its one
        // commit and the write sets reach stable storage together.
        let journalled = queued_batch
            .iter()
            .any(|qt| self.journals_write_set(&qt.task));
        if journalled {
            self.begin_journalled();
        }

        // Open ONE transaction for the entire batch.
        let txn = match self.sparse.begin_write() {
            Ok(t) => t,
            Err(_) => {
                if journalled {
                    self.end_empty_journalled();
                }
                // Can't open txn — put tasks back, let poll_one handle individually.
                for qt in queued_batch.into_iter().rev() {
                    self.task_queue.push_front_queued(qt);
                }
                self.drain_cycle = saved_cycle;
                return 0;
            }
        };

        // Record IO wait from enqueue to execution start, matching `poll_one`.
        for qt in &queued_batch {
            let wait_ns = qt.enqueued_at.elapsed().as_nanos() as u64;
            let tier = match qt.task.request.priority {
                Priority::Background | Priority::Normal => TIER_LOW,
                Priority::High => TIER_HIGH,
                Priority::Critical => TIER_CRITICAL,
            };
            self.io_metrics.record_wait(tier, wait_ns);
        }
        let batch: Vec<ExecutionTask> = queued_batch.into_iter().map(|qt| qt.task).collect();
        let groups: Vec<_> = batch
            .iter()
            .map(|task| self.take_journal_group(task))
            .collect();

        // Execute each PointPut within the shared transaction.
        // Track per-task success/failure for individual responses, and
        // capture the prior stored bytes per row so the Event Plane emit
        // below can resolve Insert vs Update from the actual mutation.
        let applied = self.apply_batched_puts(&txn, &batch);
        let mut results = applied.outcomes;
        let apply_failed = applied.apply_failed;
        let mut prepared_images: Vec<Option<_>> = (0..batch.len()).map(|_| None).collect();
        let mut preparation_error = None;
        for (index, (task, result)) in batch.iter().zip(&results).enumerate() {
            let Ok(outcome) = result else {
                continue;
            };
            let PhysicalPlan::Document(DocumentOp::PointPut {
                collection,
                document_id,
                surrogate,
                ..
            }) = task.plan()
            else {
                preparation_error = Some((
                    index,
                    self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: "coalesced write does not contain a document put".into(),
                        },
                    ),
                ));
                break;
            };
            let identity =
                crate::engine::document::store::RowIdentity::from_user_key(document_id.as_str());
            let event = match self.prepare_installed_put_event(
                &WriteSetRow {
                    database_id: task.request.database_id.as_u64(),
                    tid: task.request.tenant_id.as_u64(),
                    collection: collection.as_str(),
                    identity: identity.clone(),
                },
                &outcome.installed,
                outcome.prior_value.as_deref(),
            ) {
                Ok(event) => event,
                Err(error) => {
                    preparation_error = Some((index, self.response_error(task, error)));
                    break;
                }
            };
            let image = crate::bridge::envelope::WriteSetEntry::installed_put(
                surrogate.as_u32(),
                identity,
                outcome.installed.clone(),
                event.clone(),
            );
            prepared_images[index] = Some((versioned_point_images(image), event));
        }

        if preparation_error.is_none() {
            for (index, ((task, result), image)) in
                batch.iter().zip(&results).zip(&prepared_images).enumerate()
            {
                if result.is_ok() && image.is_none() {
                    preparation_error = Some((
                        index,
                        self.response_error(
                            task,
                            ErrorCode::Internal {
                                detail: format!(
                                    "coalesced request {} has no prepared capture",
                                    task.request_id().as_u64()
                                ),
                            },
                        ),
                    ));
                    break;
                }
            }
        }

        // Every fallible capture and event preparation precedes the shared commit.
        let any_hard_failure = apply_failed || preparation_error.is_some();
        if any_hard_failure {
            // Application and event errors abandon every provisional write.
            drop(txn);
            let fatal = self.abandon_batched_puts(&batch, &mut results);
            // Each coalesced put is its own statement. When every failure is
            // a row-limit refusal, only the refused puts answer it, and the
            // rest run again without them.
            if fatal.is_none()
                && super::write_batch_isolate::size_refusals_only(
                    &results,
                    preparation_error.as_ref(),
                )
            {
                return self.isolate_size_refusals(
                    batch,
                    groups,
                    results,
                    preparation_error,
                    journalled,
                );
            }
            let count = batch.len();
            let mut responses = Vec::with_capacity(count);
            for (index, (task, result)) in batch.iter().zip(results).enumerate() {
                let preparation_response = match preparation_error.take() {
                    Some((failed, response)) if failed == index => Some(response),
                    pending => {
                        preparation_error = pending;
                        None
                    }
                };
                let response = match (&fatal, preparation_response, result) {
                    (Some(code), _, _) => self.response_error(task, code.clone()),
                    (None, Some(response), _) | (None, None, Err(response)) => response,
                    (None, None, Ok(_)) => self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: "batch aborted due to sibling failure".into(),
                        },
                    ),
                };
                // The transaction was dropped un-committed above, so a lost
                // response costs the caller its error message, not its write.
                responses.push((response, crate::diag::LostResponseWrite::RolledBack));
            }
            self.finish_journalled_batch(&batch, groups, responses);
            return count;
        }

        // Commit once for all writes.
        let commit_result = txn.commit();
        if let Err(error) = &commit_result {
            self.seal_journalled();
            self.fail_stop_core(
                crate::data::executor::core_loop::fail_stop::FailStopCause::WriteSetUnpersisted,
                &format!("coalesced document commit outcome is unknown: {error}"),
            );
        }
        let fatal = match commit_result {
            Ok(()) => None,
            Err(_) => self.abandon_batched_puts(&batch, &mut results),
        };

        let count = batch.len();
        let mut responses = Vec::with_capacity(count);
        for ((task, result), prepared_image) in batch.iter().zip(results).zip(prepared_images) {
            let response = match (&commit_result, &fatal, result, prepared_image) {
                (Err(_), Some(code), _, _) => self.response_error(task, code.clone()),
                (Ok(()), _, Ok(_), Some((write_set, event))) => {
                    let mut response = self.response_ok(task);
                    // Emit write event for each successful batched PointPut.
                    // The Insert vs Update tag is derived from the prior
                    // bytes captured per row above.
                    if let PhysicalPlan::Document(DocumentOp::PointPut {
                        collection,
                        document_id,
                        ..
                    }) = task.plan()
                    {
                        // The plan's `document_id` is the row's client identity,
                        // the same one `execute_point_put` emits and the WAL
                        // journals.
                        let identity = crate::engine::document::store::RowIdentity::from_user_key(
                            document_id.as_str(),
                        );
                        response.write_set = write_set;
                        self.emit_prepared_put_event(task, collection.as_str(), identity, &event);
                    }
                    response
                }
                (Ok(()), _, Err(response), _) => response,
                (Ok(()), _, Ok(_), None) => {
                    let error = crate::Error::Storage {
                        engine: "journal".into(),
                        detail: "committed coalesced put lacks its prepared capture; close and reopen the handle".into(),
                    };
                    self.fail_journalled(&error);
                    self.response_error(task, error)
                }
                (Err(e), None, _, _) => self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("batch commit: {e}"),
                    },
                ),
            };

            // Record idempotency key.
            if let Some(key) = task.request.idempotency_key {
                self.idempotency
                    .record(key, response.status == crate::bridge::envelope::Status::Ok);
            }

            // A committed batch whose response is lost is the ambiguous case:
            // the row is durable and the caller will see only a deadline.
            let write = match &commit_result {
                Ok(()) => crate::diag::LostResponseWrite::Committed,
                Err(_) => crate::diag::LostResponseWrite::RolledBack,
            };
            responses.push((response, write));
        }
        self.finish_journalled_batch(&batch, groups, responses);

        if commit_result.is_ok() {
            debug!(core = self.core_id, count, "write batch committed");
        }

        count
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
    use crate::types::RequestId;
    use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate};

    fn put_task(id: u64, priority: Priority) -> ExecutionTask {
        let mut req = make_default_task().request;
        req.request_id = RequestId::new(id);
        req.priority = priority;
        req.plan = PhysicalPlan::Document(DocumentOp::PointPut {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            document_id: format!("doc-{id}"),
            value: crate::data::executor::doc_format::encode_to_msgpack(
                &serde_json::json!({"v": id}),
            ),
            surrogate: Surrogate::new(id as u32),
            pk_bytes: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
        });
        ExecutionTask::new(req)
    }

    fn read_task(id: u64, priority: Priority) -> ExecutionTask {
        let mut req = make_default_task().request;
        req.request_id = RequestId::new(id);
        req.priority = priority;
        ExecutionTask::new(req)
    }

    #[test]
    fn write_batch_respects_8_4_2_ratio_and_does_not_starve_low() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req_tx, mut resp_rx) = make_core_with_dir(dir.path());
        for id in 1..=10 {
            core.task_queue.push(put_task(id, Priority::Critical));
        }
        for id in 101..=104 {
            core.task_queue.push(put_task(id, Priority::High));
        }
        for id in 201..=202 {
            core.task_queue.push(read_task(id, Priority::Normal));
        }

        // First batch drains 8 Critical + 4 High = 12 puts, then stops at the Low boundary.
        assert_eq!(core.poll_write_batch(), 12);
        assert_eq!(core.drain_cycle, 12);
        let first_ids: Vec<u64> = (0..12)
            .map(|_| resp_rx.try_pop().expect("resp").inner.request_id.as_u64())
            .collect();
        assert_eq!(first_ids, vec![1, 2, 3, 4, 5, 6, 7, 8, 101, 102, 103, 104]);

        // Next slots (12, 13) belong to Low non-put reads; batching yields to poll_one.
        assert_eq!(core.poll_write_batch(), 0);
        assert!(core.poll_one());
        assert_eq!(core.poll_write_batch(), 0);
        assert!(core.poll_one());
        assert_eq!(core.drain_cycle, 14);
        let low_ids: Vec<u64> = (0..2)
            .map(|_| resp_rx.try_pop().expect("resp").inner.request_id.as_u64())
            .collect();
        assert_eq!(low_ids, vec![201, 202]);

        // Slot 14 wraps to Critical and batches the remaining 2 Critical puts.
        assert_eq!(core.poll_write_batch(), 2);
        let tail_ids: Vec<u64> = (0..2)
            .map(|_| resp_rx.try_pop().expect("resp").inner.request_id.as_u64())
            .collect();
        assert_eq!(tail_ids, vec![9, 10]);
    }

    #[test]
    fn write_batch_stops_at_critical_8_slot_boundary() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req_tx, mut resp_rx) = make_core_with_dir(dir.path());
        for id in 1..=10 {
            core.task_queue.push(put_task(id, Priority::Critical));
        }
        for id in 101..=104 {
            core.task_queue.push(read_task(id, Priority::High));
        }
        for id in 201..=202 {
            core.task_queue.push(read_task(id, Priority::Normal));
        }

        assert_eq!(core.poll_write_batch(), 8);
        assert_eq!(core.drain_cycle, 8);
        let crit_ids: Vec<u64> = (0..8)
            .map(|_| resp_rx.try_pop().expect("resp").inner.request_id.as_u64())
            .collect();
        assert_eq!(crit_ids, vec![1, 2, 3, 4, 5, 6, 7, 8]);

        // High (4 slots) then Low (2 slots) run before Critical #9 and #10.
        for expected in [101, 102, 103, 104, 201, 202] {
            assert_eq!(core.poll_write_batch(), 0);
            assert!(core.poll_one());
            let got = resp_rx.try_pop().expect("resp").inner.request_id.as_u64();
            assert_eq!(got, expected);
        }
        assert_eq!(core.poll_write_batch(), 2);
    }

    #[test]
    fn single_put_bailout_restores_drain_cycle() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
        core.drain_cycle = 5;
        core.task_queue.push(put_task(1, Priority::Critical));
        core.task_queue.push(read_task(2, Priority::Critical));

        assert_eq!(core.poll_write_batch(), 0);
        assert_eq!(core.drain_cycle, 5);
        assert_eq!(
            core.task_queue
                .peek_next(core.drain_cycle)
                .map(|t| t.request_id().as_u64()),
            Some(1)
        );
    }
}
