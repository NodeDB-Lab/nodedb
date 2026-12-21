// SPDX-License-Identifier: BUSL-1.1

//! Async post-apply for synonym group catalog entries.
//!
//! `PutSynonymGroup` installs the group in every core's FTS backend on this
//! node, and `DeleteSynonymGroup` removes it. Both run on every node, so a
//! follower expands a query's terms exactly as the node that ran the statement
//! does.
//!
//! ## The backend holds its own copy
//!
//! The FTS backend persists each group itself, keyed by database. Nothing
//! reseeds it from the catalog at boot, so a lost dispatch leaves this node
//! expanding differently for good. That is why every failure files a report:
//! the catalog row is already committed and nothing here can propagate.
//!
//! The single-node DDL handlers call these directly, where no applier runs and
//! the post-apply lane never fires.

use nodedb_fts::SynonymGroupRecord;
use nodedb_physical::physical_plan::MetaOp;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::security::catalog::StoredSynonymGroup;
use crate::control::state::SharedState;

use super::core_fanout::{CoreFanout, dispatch_to_every_core};

/// Name the fan-out reports a synonym group dispatch under.
///
/// A group belongs to a database and a tenant, not to a collection. The
/// fan-out addresses each core directly, so this name only labels the ack
/// line and the unreached-core error.
const SYNONYM_SENTINEL_COLLECTION: &str = "_synonym_groups";

/// Install one synonym group in every core's FTS backend on this node.
pub async fn put_async(stored: StoredSynonymGroup, shared: &SharedState) {
    let record = SynonymGroupRecord {
        name: stored.name.clone(),
        terms: stored.terms.clone(),
        created_at: stored.created_at,
    };
    let record_json = match sonic_rs::to_string(&record) {
        Ok(json) => json,
        Err(error) => {
            let error = crate::Error::Internal {
                detail: format!("serialize synonym group: {error}"),
            };
            report(&error, "put_serialize", &stored.name, &target(&stored));
            return;
        }
    };

    let plan = PhysicalPlan::Meta(MetaOp::PutSynonymGroup {
        tenant_id: stored.tenant_id,
        record_json,
    });
    let fanout = target(&stored);
    if let Err(error) = dispatch_to_every_core(shared, &fanout, &plan).await {
        report(&error, "put_dispatch", &stored.name, &fanout);
    }
}

/// Remove one synonym group from every core's FTS backend on this node.
pub async fn delete_async(database_id: u64, tenant_id: u64, name: String, shared: &SharedState) {
    let plan = PhysicalPlan::Meta(MetaOp::DeleteSynonymGroup {
        tenant_id,
        name: name.clone(),
    });
    let fanout = fanout_for(database_id, tenant_id, &name);
    if let Err(error) = dispatch_to_every_core(shared, &fanout, &plan).await {
        report(&error, "delete_dispatch", &name, &fanout);
    }
}

/// Name one group for the core fan-out's ack line and error detail.
fn target(stored: &StoredSynonymGroup) -> CoreFanout<'_> {
    fanout_for(stored.database_id, stored.tenant_id, &stored.name)
}

fn fanout_for(database_id: u64, tenant_id: u64, name: &str) -> CoreFanout<'_> {
    CoreFanout {
        database_id,
        tenant_id,
        collection: SYNONYM_SENTINEL_COLLECTION,
        what: "synonym group change",
        detail: name,
    }
}

/// File the one report for a stage this node lost, naming the group.
fn report(error: &crate::Error, stage: &'static str, name: &str, fanout: &CoreFanout<'_>) {
    crate::diag::synonym_group_not_applied(
        error,
        stage,
        fanout.database_id,
        fanout.tenant_id,
        name,
    );
}

#[cfg(test)]
#[path = "synonym_group_tests.rs"]
mod tests;
