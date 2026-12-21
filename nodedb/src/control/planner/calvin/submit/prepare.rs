// SPDX-License-Identifier: BUSL-1.1

//! Prepare a Calvin transaction for its sequencer submit.
//!
//! Every submit stamps its class the same way: stamp incarnations and
//! UNIQUE claims, slice edge batches by home pair, stamp config pins, raise
//! the metadata floor, and split the plans into parts when one sequencer
//! entry cannot carry them. The plan batch decodes once here, and every
//! stage reads the decoded plans. The class's plan bytes change only when edge slicing
//! changes the plans, and then encode once. A class whose plans carry a full
//! `RETURNING` list also gets its response contract here.

use nodedb_cluster::calvin::types::TxClass;
use nodedb_physical::physical_plan::PhysicalPlan;

use super::reported_results::ReplyFold;
use super::stream::PartStream;
use crate::Error;
use crate::control::state::SharedState;

#[cfg(test)]
thread_local! {
    /// Plan batch decodes this thread ran through [`decode_plans`].
    static PLAN_DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// A class ready for its sequencer submit.
pub(crate) struct Prepared {
    /// The parts to stream after the header, when the class travels as
    /// parts.
    pub stream: Option<PartStream>,
    /// How the coordinator folds the participants' answers.
    pub fold: ReplyFold,
}

/// Stamp `tx_class` for its submit on this node, and split its plans into
/// parts when one sequencer entry cannot carry them.
///
/// A class already split into parts was stamped and split by its
/// coordinator. Only its metadata floor rises here.
///
/// The stamps read the catalog in one order: incarnations, then config
/// pins, then the metadata floor.
pub(crate) fn prepare_submit(
    state: &SharedState,
    tx_class: &mut TxClass,
) -> crate::Result<Prepared> {
    check_carried_bytes(tx_class)?;
    if tx_class.is_multi_part() {
        super::local::raise_metadata_floor(state, tx_class);
        return Ok(Prepared {
            stream: None,
            fold: ReplyFold::of_prepared(tx_class, &[]),
        });
    }
    // The first stage that reads the plans names a decode error.
    let stage = if tx_class.incarnations.is_empty() {
        "calvin incarnation stamp"
    } else {
        "calvin unique claims"
    };
    let plans = bind_volatile_defaults(state, tx_class, decode_plans(&tx_class.plans, stage)?)?;
    super::local::stamp_incarnations(state, tx_class, &plans)?;
    super::unique_claims::stamp_unique_claims(state, tx_class, &plans)?;
    super::chain_heads::stamp_chain_heads(state, tx_class, &plans)?;
    super::sum_target_rows::stamp_sum_target_rows(state, tx_class, &plans)?;
    // A batch edge op spans the homes of all its edges. Split into one batch
    // per home pair, it spans at most two, which every part can carry.
    let sliced = super::edge_slices::slice_edge_batches(tx_class, plans)?;
    // The pins are read at or after the incarnations.
    super::config_pins::stamp_config_pins(state, tx_class, &sliced.plans)?;
    // The contract keys each plan by its index in the plans the class
    // carries, which are the sliced plans.
    super::returning_contract::stamp_returning_contract(state, tx_class, &sliced.plans)?;
    // The floor is stamped last. It never moves backward, so it covers every
    // catalog state the reads above saw.
    super::local::raise_metadata_floor(state, tx_class);
    nodedb_cluster::calvin::types::coarsen_tx_class(
        tx_class,
        nodedb_cluster::calvin::types::CoarsenLimits::default(),
    )
    .map_err(|e| Error::Internal {
        detail: format!("calvin lock-key coarsening: {e}"),
    })?;
    let stream = super::parts::split_into_parts(state, tx_class, &sliced)?;
    let fold = ReplyFold::of_prepared(tx_class, &sliced.plans);
    Ok(Prepared { stream, fold })
}

/// Refuse a class whose published messages, applied key or config pins do
/// not decode.
///
/// A participant decodes them when it stages or builds its redo. A decode
/// error after the COMMIT verdict halts its vShard. Here it refuses the
/// submit before the class is sequenced.
fn check_carried_bytes(tx_class: &TxClass) -> crate::Result<()> {
    crate::wal::RedoPublish::decode_all(&tx_class.publishes)?;
    super::config_pins::decode_config_pins(tx_class)?;
    if !tx_class.applied_key.is_empty() {
        zerompk::from_msgpack::<crate::wal::CrossShardAppliedKey>(&tx_class.applied_key).map_err(
            |e| Error::Serialization {
                format: "msgpack".into(),
                detail: format!("Calvin transaction applied key: {e}"),
            },
        )?;
    }
    Ok(())
}

/// `plans` with every volatile DEFAULT their bodies leave unset bound once,
/// here on the submitter. Every participant replica executes the sequenced
/// plans on its own, so a DEFAULT left for the apply would draw a different
/// value on each. The class's plan bytes re-encode only when a body changed.
/// A class an earlier submit already bound binds nothing again. Each KV
/// write's pending declared columns resolve here too.
fn bind_volatile_defaults(
    state: &SharedState,
    tx_class: &mut TxClass,
    mut plans: Vec<PhysicalPlan>,
) -> crate::Result<Vec<PhysicalPlan>> {
    let mut changed = false;
    for plan in &mut plans {
        if let Some(bound) = crate::control::write_resolve::bind_volatile_defaults(
            state,
            tx_class.tenant_id,
            tx_class.database_id,
            plan,
        )? {
            *plan = bound;
            changed = true;
        }
        // Every participant re-types a KV value under the declared columns
        // resolved here, on the submitter.
        changed |= crate::control::planner::kv_declared_columns::resolve_kv_declared_columns(
            state,
            tx_class.tenant_id,
            plan,
        )?;
    }
    if changed {
        tx_class.plans =
            nodedb_physical::physical_plan::wire::encode_batch(&plans).map_err(|e| {
                Error::Serialization {
                    format: "msgpack".into(),
                    detail: format!("calvin default binding: plan encode: {e}"),
                }
            })?;
    }
    Ok(plans)
}

/// Decode the plan batch `bytes`. `stage` names the reader in a decode
/// error.
fn decode_plans(bytes: &[u8], stage: &str) -> crate::Result<Vec<PhysicalPlan>> {
    #[cfg(test)]
    PLAN_DECODES.with(|count| count.set(count.get() + 1));
    nodedb_physical::physical_plan::wire::decode_batch(bytes).map_err(|e| Error::Serialization {
        format: "msgpack".into(),
        detail: format!("{stage}: plan decode: {e}"),
    })
}

#[cfg(test)]
#[path = "prepare_tests.rs"]
mod tests;
