// SPDX-License-Identifier: BUSL-1.1

//! Create writes that check the name under the DDL preparation lock.
//!
//! A `Put*` entry carries the whole record, and the applier stores it as
//! given. A handler that reads "no object of this name" and then proposes
//! leaves a gap between the read and the apply. A create that commits in the
//! gap is overwritten, and both callers see success.
//!
//! [`propose_if_free`] runs the handler's own check inside the batch plan.
//! The plan runs under the DDL preparation lock and lease, which span the
//! apply, so no other DDL commits between the check and the apply.
//!
//! Inside a transaction the plan runs against the registries as the open
//! transaction sees them. The buffered entry carries the create's
//! [`CreateGuard`], and COMMIT runs it again under the preparation lease.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::{BatchOutcome, propose_catalog_batch_async_plan};
use crate::control::propose_outcome::ProposeOutcome;
use crate::control::server::shared::session::create_guard::CreateGuard;
use crate::control::server::shared::session::ddl_buffer;
use crate::control::state::SharedState;

use super::super::result::DdlError;

/// What [`propose_if_free`] did.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Created {
    /// The check found an object of that name: nothing was proposed.
    Taken,
    /// The entry was proposed. The outcome says whether it applied on this
    /// node or the open transaction buffered it for COMMIT.
    Proposed(ProposeOutcome),
}

/// What the plan decided, before any propose.
#[derive(Debug)]
enum Plan {
    Taken,
    Refused(DdlError),
    Build(Vec<CatalogEntry>),
}

/// Decide the plan for `entries`. `taken` reports whether an object of the
/// create's name is already visible, and runs once.
fn plan_create<F>(entries: Vec<CatalogEntry>, taken: F) -> Plan
where
    F: FnOnce() -> Result<bool, DdlError>,
{
    match taken() {
        Ok(true) => Plan::Taken,
        Ok(false) => Plan::Build(entries),
        Err(err) => Plan::Refused(err),
    }
}

/// Propose create entry `entry` under the DDL preparation lock, unless
/// `guard` reports an object of that name.
///
/// The guard runs inside the plan, so two concurrent creates of one name
/// cannot both commit. Inside a transaction the buffered entry keeps the
/// guard, and COMMIT runs it again. The handler keeps its own early check for
/// the fast refusal and for `IF NOT EXISTS`. An error from the guard is
/// returned and nothing is proposed.
pub(crate) async fn propose_if_free(
    state: &SharedState,
    entry: CatalogEntry,
    guard: CreateGuard,
) -> Result<Created, DdlError> {
    propose_all_if_free(state, vec![entry], guard, || Ok(false)).await
}

/// [`propose_if_free`] for a create that writes several entries as one
/// batch, such as an index record with its owner. The entries commit
/// together or not at all. `blocked` is a further check that runs once in the
/// plan, after the guard, and reports the create as taken.
pub(crate) async fn propose_all_if_free<B>(
    state: &SharedState,
    entries: Vec<CatalogEntry>,
    guard: CreateGuard,
    blocked: B,
) -> Result<Created, DdlError>
where
    B: FnOnce() -> Result<bool, DdlError>,
{
    propose_all_if_free_after(state, entries, guard, blocked, std::future::ready(Ok(()))).await
}

/// [`propose_all_if_free`] for a create with an engine step the engine can
/// refuse. `install` runs under the preparation lock once every check passed,
/// so a create that lost its name never reaches the engine. A refusal of
/// `install` refuses the create and proposes nothing. Inside a transaction
/// the entries are only buffered, so the caller passes no engine step there.
pub(crate) async fn propose_all_if_free_after<B, I>(
    state: &SharedState,
    entries: Vec<CatalogEntry>,
    guard: CreateGuard,
    blocked: B,
    install: I,
) -> Result<Created, DdlError>
where
    B: FnOnce() -> Result<bool, DdlError>,
    I: Future<Output = Result<(), DdlError>>,
{
    let mut decided: Option<Plan> = None;
    let mut observed: Option<CreateGuard> = None;
    let batch = propose_catalog_batch_async_plan(state, || async {
        let check = || {
            if ddl_buffer::is_active() {
                observed = Some(guard.clone().observe_committed(state)?);
            }
            if guard.taken(state)? {
                return Ok(true);
            }
            guard.check_parent(state)?;
            blocked()
        };
        let refused = match plan_create(entries, check) {
            Plan::Build(entries) => match install.await {
                Ok(()) => return Ok(entries),
                Err(err) => Plan::Refused(err),
            },
            other => other,
        };
        decided = Some(refused);
        Ok(Vec::new())
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;
    match decided {
        Some(Plan::Taken) => Ok(Created::Taken),
        Some(Plan::Refused(err)) => Err(err),
        Some(Plan::Build(_)) | None => match batch.outcome {
            BatchOutcome::Replicated { log_index } => {
                Ok(Created::Proposed(ProposeOutcome::Replicated { log_index }))
            }
            BatchOutcome::Buffered => {
                if let Some(observed) = observed {
                    ddl_buffer::attach_create_guard(batch.entries.len(), observed);
                }
                Ok(Created::Proposed(ProposeOutcome::Buffered))
            }
            BatchOutcome::Empty => Err(DdlError::internal(
                "the create planned no catalog entry without a refusal",
            )),
        },
    }
}

#[cfg(test)]
#[path = "create_propose_tests.rs"]
mod tests;
