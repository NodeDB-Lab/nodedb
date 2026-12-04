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
use crate::control::planner::calvin::TxnReads;
use crate::control::planner::materialized_sum::join_value_from_body;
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
    fn refuse_unknown_periods(&self) -> crate::Result<()> {
        for body in submitted_bodies(self.op) {
            let Some(period) = join_value_from_body(body, &self.def.period_column) else {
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
        gated.push(GatedWrite {
            task,
            op,
            collection: source.name().to_owned(),
            reference: QualifiedCollection::new(task.database_id, &def.ref_table),
            def,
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
    let mut rows: Vec<(&GatedWrite<'_>, &ResolvedSumTarget, ReadSetEntry)> = Vec::new();
    for write in &gated {
        write.refuse_unknown_periods()?;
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
mod tests {
    use crate::types::VShardId;
    use nodedb_physical::physical_plan::{DocumentOp, ResolvedSumTarget, ValidTimeBounds};
    use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
    use nodedb_types::{DatabaseId, RlsWriteCheck, Surrogate, TenantId, Value};

    use super::*;

    fn def() -> PeriodLockDef {
        PeriodLockDef {
            period_column: "fiscal_period".into(),
            ref_table: "periods".into(),
            ref_pk: "period_key".into(),
            status_column: "status".into(),
            allowed_statuses: vec!["OPEN".into()],
        }
    }

    fn body_with_period(period: Option<&str>) -> Vec<u8> {
        let mut map = std::collections::HashMap::from([("id".into(), Value::String("e1".into()))]);
        if let Some(p) = period {
            map.insert("fiscal_period".into(), Value::String(p.into()));
        } else {
            map.insert("fiscal_period".into(), Value::Null);
        }
        nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode body")
    }

    fn gated_for(op: DocumentOp) -> (PhysicalTask, DocumentOp) {
        let task = PhysicalTask {
            tenant_id: TenantId::new(1),
            vshard_id: VShardId::new(0),
            database_id: DatabaseId::new(7),
            plan: PhysicalPlan::Document(op.clone()),
            post_set_op: PostSetOp::None,
            txn_id: None,
        };
        (task, op)
    }

    #[test]
    fn refuse_unknown_periods_checks_singular_and_batch_and_skips_null() {
        let resolved = ResolvedSumTarget::new("periods", "2026-01", Surrogate::new(4));
        let sum_only = ResolvedSumTarget::new("accounts", "a1", Surrogate::new(9));

        let batch_op = DocumentOp::BatchInsert {
            collection: QualifiedCollection::new(DatabaseId::new(7), "entries"),
            documents: vec![
                ("e1".into(), body_with_period(Some("2026-01"))),
                ("e2".into(), body_with_period(None)),
            ],
            if_absent: false,
            surrogates: vec![Surrogate::new(1), Surrogate::new(2)],
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: vec![resolved.clone(), sum_only],
            deferred_sum_targets: Vec::new(),
            valid_times: vec![ValidTimeBounds::default(); 2],
        };
        let (task, op) = gated_for(batch_op);
        let write = GatedWrite {
            task: &task,
            op: &op,
            collection: "entries".into(),
            reference: QualifiedCollection::new(DatabaseId::new(7), "periods"),
            def: def(),
            targets: period_lock_targets(&op).expect("targets").1,
        };
        assert!(write.refuse_unknown_periods().is_ok());
        assert_eq!(
            write.reference_targets().collect::<Vec<_>>(),
            vec![&resolved]
        );
        assert_eq!(write.reference_read(&resolved).collection, "7/periods");

        let unknown_op = DocumentOp::BatchInsert {
            collection: QualifiedCollection::new(DatabaseId::new(7), "entries"),
            documents: vec![
                ("e1".into(), body_with_period(Some("2026-01"))),
                ("e2".into(), body_with_period(Some("2099-01"))),
            ],
            if_absent: false,
            surrogates: vec![Surrogate::new(1), Surrogate::new(2)],
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: vec![resolved],
            deferred_sum_targets: Vec::new(),
            valid_times: vec![ValidTimeBounds::default(); 2],
        };
        let (task, op) = gated_for(unknown_op);
        let bad_write = GatedWrite {
            task: &task,
            op: &op,
            collection: "entries".into(),
            reference: QualifiedCollection::new(DatabaseId::new(7), "periods"),
            def: def(),
            targets: period_lock_targets(&op).expect("targets").1,
        };
        assert!(matches!(
            bad_write.refuse_unknown_periods(),
            Err(crate::Error::PeriodLocked { .. })
        ));
    }
}
