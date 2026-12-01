// SPDX-License-Identifier: BUSL-1.1

//! Staged Calvin write plans awaiting the local commit verdict.

use std::path::PathBuf;

use crate::data::executor::handlers::control::calvin_reply::CalvinReply;
use crate::data::executor::handlers::join::FrameStreamReader;
use crate::data::executor::handlers::spill::SpillLease;
use crate::types::TenantId;
use nodedb_physical::physical_plan::{PhysicalPlan, wire as plan_wire};

/// Where a staged Calvin slice's plans reside while awaiting verdict/resolve.
#[derive(Debug, Clone)]
pub(in crate::data::executor) enum StagedPlans {
    /// Small single-entry txns held inline in RAM.
    Inline(Vec<PhysicalPlan>),
    /// Multi-part txns spilled batch-by-batch to `{txn-spill}/core-N/{synthetic_txn}/plans.bin`.
    Spilled { path: PathBuf },
}

impl StagedPlans {
    /// Stream each non-empty batch of plans to `visit`, decoding at most one
    /// part batch at a time when spilled.
    pub(in crate::data::executor) fn visit_batches(
        &self,
        mut visit: impl FnMut(&[PhysicalPlan]) -> crate::Result<()>,
    ) -> crate::Result<()> {
        match self {
            Self::Inline(plans) => {
                if !plans.is_empty() {
                    visit(plans)?;
                }
                Ok(())
            }
            Self::Spilled { path } => {
                let mut reader = FrameStreamReader::open(path)?;
                while let Some(frame) = reader.next_row()? {
                    let batch = plan_wire::decode_batch(&frame).map_err(|e| {
                        crate::Error::Serialization {
                            format: "msgpack".into(),
                            detail: format!("calvin spilled plans decode: {e}"),
                        }
                    })?;
                    if !batch.is_empty() {
                        visit(&batch)?;
                    }
                }
                Ok(())
            }
        }
    }
}

/// A Calvin transaction staged for commit, held between the
/// validate-and-stage step and its install or drop.
///
/// `CalvinExecuteStatic`, `CalvinExecuteActive`, and streamed
/// `CalvinStagePart`/`CalvinStageFinish` stage the plans into the synthetic
/// overlay and insert this entry WITHOUT mutating base or firing side
/// effects. `CalvinResolve` resolves the overlay into the transaction's redo
/// record. The install of the slice's stamped redo entry consumes the entry
/// and answers with `reply`. A `CalvinDrop` discards the entry.
/// Nothing here is observable in the base engines until the install.
pub(in crate::data::executor) struct PendingCommit {
    /// The staged write plans `CalvinResolve` resolves against the overlay.
    pub plans: StagedPlans,
    /// Tenant scope for `plans`.
    pub tenant_id: TenantId,
    /// Deterministic epoch timestamp anchor. Resolve restores it so the
    /// stamps it assigns are identical across replicas, and the flush
    /// advances the core clock to it.
    pub epoch_system_ms: i64,
    /// The reply the transaction's plans decided when they staged: the last
    /// `RETURNING` plan's rows, else the last plan's affected count. The
    /// flush answers with it.
    pub reply: CalvinReply,
    /// Quota lease tracking any spilled `plans.bin` file until install or drop.
    /// RAII spill quota lease held until this pending commit drops.
    #[allow(dead_code)]
    pub spill_lease: Option<SpillLease>,
}
