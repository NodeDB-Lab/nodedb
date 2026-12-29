// SPDX-License-Identifier: BUSL-1.1

//! Calvin period-lock judgement prior to sequencing.
//!
//! A period-locked write names a reference row that can live on another
//! vShard, core, or node. A Calvin stage and install validate only that the
//! period value resolved in `resolved_sum_targets`, without reading the
//! reference store locally. Here the coordinator takes a read cut when none is
//! active, reads each reference row through the gateway, and refuses closed,
//! absent, or unresolved periods. Each reference row joins the transaction's
//! read set at that snapshot so its owning vShard locks the row `Shared` and
//! aborts with `40001` if a concurrent close commits after the cut.

use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan, ResolvedSumTarget};
use nodedb_physical::physical_task::PhysicalTask;
use nodedb_types::{CollectionKey, QualifiedCollection, StorageKey};

use super::gate::period_lock_targets;
use super::lookup::body_period_key;
use crate::control::planner::calvin::TxnReads;
use crate::control::planner::materialized_sum::SourceCoercer;
use crate::control::planner::materialized_sum::recon::{read_cut, recon_point_row};
use crate::control::security::catalog::PeriodLockDef;
use crate::control::server::shared::session::read_set::{
    EngineTag, ReadKey, ReadPoint, ReadSetEntry,
};
use crate::control::state::SharedState;

/// Read set with resolved period-lock reference reads appended.
pub(crate) struct JudgedReads {
    entries: Vec<ReadSetEntry>,
    snapshot_ordinal: i64,
}

impl JudgedReads {
    pub(crate) fn txn_reads(&self) -> TxnReads<'_> {
        TxnReads {
            entries: &self.entries,
            snapshot_ordinal: Some(self.snapshot_ordinal),
        }
    }

    pub(crate) fn entries(&self) -> &[ReadSetEntry] {
        &self.entries
    }
}

struct GatedWrite<'a> {
    task: &'a PhysicalTask,
    op: &'a DocumentOp,
    collection: String,
    reference: QualifiedCollection,
    def: PeriodLockDef,
    coercer: SourceCoercer,
    targets: &'a [ResolvedSumTarget],
}

impl GatedWrite<'_> {
    fn period_locked(&self) -> crate::Error {
        crate::Error::PeriodLocked {
            collection: self.collection.clone(),
            detail: "writes rejected".to_owned(),
        }
    }

    /// Refuse any submitted body whose period column failed to resolve.
    fn refuse_unknown_periods(&self, crs: &nodedb_crs::CrsContext<'_>) -> crate::Result<()> {
        for body in submitted_bodies(self.op) {
            let Some(period) = body_period_key(&self.coercer, body, &self.def.period_column, crs)?
            else {
                continue;
            };
            let known = self
                .targets
                .iter()
                .any(|target| target.addresses(&self.def.ref_table, &period));
            if !known {
                return Err(self.period_locked());
            }
        }
        Ok(())
    }

    /// Targets addressing this write's reference table (excluding sum targets).
    fn reference_targets(&self) -> impl Iterator<Item = &ResolvedSumTarget> {
        self.targets
            .iter()
            .filter(|target| target.target_collection == self.def.ref_table)
    }

    fn reference_read(&self, target: &ResolvedSumTarget) -> ReadSetEntry {
        ReadSetEntry {
            engine: EngineTag::Document,
            database_id: self.task.database_id,
            tenant_id: self.task.tenant_id,
            collection: self.reference.as_str().to_owned(),
            key: ReadKey::Point {
                repr: ReadPoint::Surrogate(target.surrogate.as_u32()),
            },
            observed_at: None,
            home: None,
        }
    }

    /// Read `target` via the gateway and refuse absent or disallowed statuses.
    async fn judge_reference_row(
        &self,
        state: &SharedState,
        target: &ResolvedSumTarget,
    ) -> crate::Result<()> {
        let row = recon_point_row(
            state,
            self.task.tenant_id,
            self.task.database_id,
            None,
            self.reference.as_str(),
            &target.join_value,
            target.surrogate,
        )
        .await?;
        let Some(row) = row else {
            return Err(self.period_locked());
        };
        let Some(status) = row
            .get(self.def.status_column.as_str())
            .and_then(|status| status.as_str())
        else {
            return Err(crate::Error::PeriodLockMisconfigured {
                collection: self.collection.clone(),
                ref_table: self.def.ref_table.clone(),
                status_column: self.def.status_column.clone(),
                row_identity: StorageKey::for_surrogate(target.surrogate)
                    .to_identity()
                    .to_string(),
            });
        };
        if self
            .def
            .allowed_statuses
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(status))
        {
            Ok(())
        } else {
            Err(self.period_locked())
        }
    }
}

fn submitted_bodies(op: &DocumentOp) -> Vec<&[u8]> {
    match op {
        DocumentOp::PointPut { value, .. }
        | DocumentOp::PointInsert { value, .. }
        | DocumentOp::Upsert { value, .. } => vec![value.as_slice()],
        DocumentOp::BatchInsert { documents, .. } | DocumentOp::BatchUpsert { documents, .. } => {
            documents.iter().map(|(_, body)| body.as_slice()).collect()
        }
        _ => Vec::new(),
    }
}

fn gated_writes<'a>(
    state: &SharedState,
    tasks: &'a [PhysicalTask],
) -> crate::Result<Vec<GatedWrite<'a>>> {
    let catalog = state.credentials.catalog();
    let mut gated = Vec::new();
    for task in tasks {
        let PhysicalPlan::Document(op) = &task.plan else {
            continue;
        };
        let Some((collection, targets)) = period_lock_targets(op) else {
            continue;
        };
        let source = CollectionKey::from_qualified_str(task.database_id, collection)?;
        let Some(def) = catalog
            .get_collection(task.database_id, task.tenant_id.as_u64(), source.name())?
            .and_then(|coll| coll.period_lock)
        else {
            continue;
        };
        let coercer =
            SourceCoercer::for_collection(state, task.tenant_id, task.database_id, collection)?;
        gated.push(GatedWrite {
            task,
            op,
            collection: source.name().to_owned(),
            reference: QualifiedCollection::new(task.database_id, &def.ref_table),
            def,
            coercer,
            targets,
        });
    }
    Ok(gated)
}

/// Judge period-locked writes in `tasks` and append one point read per
/// reference row to `reads`, taking a read cut if `reads` holds no snapshot.
pub(crate) async fn judge_period_references(
    state: &SharedState,
    tasks: &[PhysicalTask],
    reads: TxnReads<'_>,
) -> crate::Result<Option<JudgedReads>> {
    let gated = gated_writes(state, tasks)?;
    let crs = crate::control::crs_context::crs_context_for(state);
    let mut rows: Vec<(&GatedWrite<'_>, &ResolvedSumTarget, ReadSetEntry)> = Vec::new();
    for write in &gated {
        write.refuse_unknown_periods(&crs)?;
        for target in write.reference_targets() {
            let read = write.reference_read(target);
            if !rows.iter().any(|(_, _, seen)| *seen == read) {
                rows.push((write, target, read));
            }
        }
    }
    if rows.is_empty() {
        return Ok(None);
    }
    let snapshot_ordinal = match reads.snapshot_ordinal {
        Some(ordinal) => ordinal,
        None => read_cut(state).await?,
    };
    let mut entries = reads.entries.to_vec();
    for (write, target, read) in rows {
        write.judge_reference_row(state, target).await?;
        entries.push(ReadSetEntry {
            observed_at: Some(snapshot_ordinal),
            ..read
        });
    }
    Ok(Some(JudgedReads {
        entries,
        snapshot_ordinal,
    }))
}

#[cfg(test)]
#[path = "reads_tests.rs"]
mod tests;
