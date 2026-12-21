// SPDX-License-Identifier: BUSL-1.1

//! Fix the response contract of a Calvin write that carries `RETURNING`.
//!
//! The coordinator reads everything the response evaluation depends on at
//! submit time: the full item list, the declared source columns, the roles of
//! the writer, the `currval` of the sequences the list names, the columns the
//! statement announced, the response limits, and the order the participants
//! evaluate in (see [`super::returning_order`]). Every participant then
//! reads the same inputs.

use std::collections::BTreeSet;

use nodedb_cluster::calvin::types::{
    PlanReturning, ReturningContract, ReturningContractLimits, SequenceValue, TxClass,
};
use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_types::{QualifiedCollection, ReturningSpec};

use super::returning_order::{PlanAccessors, order_sequences};
use crate::Error;
use crate::control::cluster::calvin::scheduler::driver::core::routing::{
    PlanRouting, plan_vshard_in_database,
};
use crate::control::security::rls::compile::declared_columns;
use crate::control::server::shared::returning::precommit::ReturningLimits;
use crate::control::server::shared::session::announced_returning::announced_returning;
use crate::control::server::shared::session::read_scope::current_sequence_values;
use crate::control::state::SharedState;

/// Set `tx_class.returning` from every plan that carries a full `RETURNING`
/// list, one entry per plan keyed by its index. `plans` are the class's
/// decoded plans. A class with no such plan stays as it is. A class that
/// already holds a contract keeps it, so a forwarded submit keeps what its
/// coordinator fixed.
pub(super) fn stamp_returning_contract(
    state: &SharedState,
    tx_class: &mut TxClass,
    plans: &[PhysicalPlan],
) -> crate::Result<()> {
    if tx_class.returning.is_some() {
        return Ok(());
    }
    let limits = ReturningLimits::from_tuning(&state.tuning.network).to_contract();
    // The statement's one `RETURNING` list, announced before any row.
    let announced = announced_returning();
    let mut entries = Vec::new();
    // The sequence accessors of each entry's list, parallel to `entries`.
    let mut accessors = Vec::new();
    let mut refs = SequenceRefs::default();
    for (index, plan) in plans.iter().enumerate() {
        let Some((collection, spec)) = plan.returning_target() else {
            continue;
        };
        let Some(columns) = spec.precommit.as_ref() else {
            continue;
        };
        let spec = ReturningSpec {
            columns: columns.clone(),
            precommit: None,
        };
        let source_columns = declared_columns(
            state.credentials.catalog(),
            tx_class.database_id,
            tx_class.tenant_id.as_u64(),
            QualifiedCollection::bare_of_stored(collection.as_str()),
        )?
        .into_iter()
        .map(|column| column.name)
        .collect();
        let list = PlanAccessors::of(&spec)?;
        refs.add(&list);
        accessors.push(list);
        let plan_index = u32::try_from(index).map_err(|_| Error::Internal {
            detail: "calvin returning contract: plan index exceeds u32".to_owned(),
        })?;
        entries.push(PlanReturning {
            plan_index,
            collection: collection.as_str().to_owned(),
            spec,
            source_columns,
            limits,
            announced: announced.clone(),
            vshards: plan_participants(plan, tx_class.database_id),
            sequence_after: Vec::new(),
        });
    }
    if entries.is_empty() {
        return Ok(());
    }
    // Several plans share the statement's limits, and the participants of
    // one plan share its part: each participant refuses past its share
    // before it votes, so the whole answer stays within them.
    let share = limits_share(limits, entries.len());
    for entry in &mut entries {
        entry.limits = limits_share(share, entry.vshards.len());
    }
    order_sequences(&mut entries, &accessors);
    let sequence_values = sequence_snapshot(tx_class, &refs);
    tx_class.set_returning(Some(ReturningContract {
        plans: entries,
        roles: tx_class.user_roles.clone(),
        sequence_values,
    }));
    Ok(())
}

/// Each of `parts` parts' share of `limits`: the plans of a statement, or
/// the participants of one plan. Rows, cells and payload bytes add up across
/// the parts' result sets, so each part takes an equal share, rounded down.
/// Columns bound each set alone, so each part takes them all.
fn limits_share(limits: ReturningContractLimits, parts: usize) -> ReturningContractLimits {
    let parts = u64::try_from(parts).unwrap_or(u64::MAX).max(1);
    ReturningContractLimits {
        rows: limits.rows / parts,
        columns: limits.columns,
        cells: limits.cells / parts,
        payload_bytes: limits.payload_bytes / parts,
    }
}

/// The vShards `plan` routes to in `database_id`, ascending: each a
/// participant that evaluates its own rows of the plan. A plan that routes
/// to none has none: the scheduler refuses it before any evaluation.
fn plan_participants(plan: &PhysicalPlan, database_id: nodedb_types::DatabaseId) -> Vec<u32> {
    match plan_vshard_in_database(plan, database_id) {
        PlanRouting::Vshards(vshards) => vshards
            .iter()
            .map(|vshard| vshard.as_u32())
            .collect::<BTreeSet<u32>>()
            .into_iter()
            .collect(),
        PlanRouting::ControlPlaneOnly | PlanRouting::NotAWrite | PlanRouting::Unroutable(_) => {
            Vec::new()
        }
    }
}

/// The `currval` the writer's session holds for the sequences `refs` names,
/// ascending by name. A list that names a sequence at run time can reach any
/// sequence, so it takes every value the session holds in the class's tenant
/// and database. A statement with no session snapshots nothing.
fn sequence_snapshot(tx_class: &TxClass, refs: &SequenceRefs) -> Vec<SequenceValue> {
    let Some(session) = current_sequence_values() else {
        return Vec::new();
    };
    let database_id = tx_class.database_id.as_u64();
    let tenant_id = tx_class.tenant_id.as_u64();
    let values = if refs.dynamic {
        session.values_in(database_id, tenant_id)
    } else {
        refs.names
            .iter()
            .filter_map(|name| {
                session
                    .last(database_id, tenant_id, name)
                    .map(|value| (name.clone(), value))
            })
            .collect()
    };
    values
        .into_iter()
        .map(|(name, value)| SequenceValue { name, value })
        .collect()
}

/// The sequences a statement's lists name.
#[derive(Debug, Default)]
struct SequenceRefs {
    /// Sequences named by a text literal, ascending.
    names: BTreeSet<String>,
    /// Whether an accessor takes a name that is not a literal.
    dynamic: bool,
}

impl SequenceRefs {
    /// Add the sequences one list's `accessors` name.
    fn add(&mut self, accessors: &PlanAccessors) {
        self.names.extend(accessors.touched.iter().cloned());
        self.dynamic |= accessors.dynamic;
    }
}

#[cfg(test)]
#[path = "returning_contract_tests.rs"]
mod tests;
