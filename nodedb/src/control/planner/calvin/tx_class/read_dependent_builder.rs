// SPDX-License-Identifier: BUSL-1.1

//! `TxClass` construction for a read-dependent transaction: a cross-shard
//! write whose values depend on rows of another vShard.
//!
//! The coordinator reads the rows first and plans the writes from what it
//! read. The class carries a [`DependentReadSpec`]: the rows each passive
//! vShard reads again under the transaction's locks, and the values the
//! coordinator read. Each active vShard waits at its dependent-read barrier
//! for every passive vShard's values, through its own data-group log, and
//! votes `PredictionDrift` when one differs. The coordinator then reads
//! again and resubmits.
//!
//! Every passive key set also enters the read set, so the passive vShard
//! locks the rows it reads shared until the transaction's verdict.

use std::collections::BTreeMap;

use nodedb_cluster::calvin::types::{
    DependentReadSpec, EngineKeySet, PassiveReadKey, PassiveReadKeyId, ReadWriteSet, TxClass,
    VersionedReadSet,
};
use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_physical::physical_task::PhysicalTask;
use nodedb_types::{DatabaseId, TenantId};

use super::write_keys::task_write_keys;
use crate::Error;

/// The rows a read-dependent transaction reads on other vShards, and the
/// values its coordinator read for them.
#[derive(Debug, Clone, Default)]
pub struct PassiveReads {
    /// Each passive vShard and the key sets it reads.
    pub keys: BTreeMap<u32, Vec<EngineKeySet>>,
    /// The stored bytes the coordinator read for each row, `None` for an
    /// absent row.
    pub expected: BTreeMap<PassiveReadKeyId, Option<Vec<u8>>>,
}

/// Build a multi-vShard `TxClass` for `tasks`, whose values depend on
/// `reads`.
///
/// The write set comes from the tasks' static write keys, as
/// [`super::build_static_tx_class`] derives it. The write set spans two or
/// more vShards. A `PassiveReads` with no key set is refused: the class
/// would carry a barrier that waits for nothing.
pub fn build_read_dependent_tx_class(
    tasks: &[PhysicalTask],
    tenant_id: TenantId,
    reads: PassiveReads,
) -> crate::Result<TxClass> {
    let database_id = tasks
        .first()
        .map_or(DatabaseId::DEFAULT, |task| task.database_id);
    if tasks.iter().any(|task| task.database_id != database_id) {
        return Err(Error::BadRequest {
            detail: "Calvin transaction spans multiple databases".to_owned(),
        });
    }
    if reads.keys.values().all(Vec::is_empty) {
        return Err(Error::Internal {
            detail: "a read-dependent Calvin transaction names no row it reads".to_owned(),
        });
    }

    let write_set = ReadWriteSet::new(task_write_keys(tasks)?.into_key_sets());
    let read_set = ReadWriteSet::new(reads.keys.values().flatten().cloned().collect());
    let passive_reads = reads
        .keys
        .into_iter()
        .map(|(vshard, key_sets)| {
            let keys = key_sets
                .into_iter()
                .map(|engine_key| PassiveReadKey { engine_key })
                .collect();
            (vshard, keys)
        })
        .collect();
    let spec = DependentReadSpec {
        passive_reads,
        expected: reads.expected,
    };

    let plans: Vec<&PhysicalPlan> = tasks.iter().map(|t| &t.plan).collect();
    let plans_bytes = zerompk::to_msgpack_vec(&plans).map_err(|e| Error::Serialization {
        format: "msgpack".to_owned(),
        detail: format!("failed to encode PhysicalPlan vec for Calvin read-dependent TxClass: {e}"),
    })?;

    TxClass::new_dependent(
        read_set,
        write_set,
        plans_bytes,
        tenant_id,
        database_id,
        spec,
        VersionedReadSet::default(),
    )
    .map_err(|e| Error::BadRequest {
        detail: format!("invalid read-dependent TxClass: {e}"),
    })
}

#[cfg(test)]
#[path = "read_dependent_builder_tests.rs"]
mod tests;
