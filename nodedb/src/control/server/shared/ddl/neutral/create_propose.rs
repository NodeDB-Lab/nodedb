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
use crate::control::metadata_proposer::{BatchOutcome, propose_catalog_batch_async};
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
    let mut decided: Option<Plan> = None;
    let mut observed: Option<CreateGuard> = None;
    let batch = propose_catalog_batch_async(state, |_catalog| {
        let check = || {
            if ddl_buffer::is_active() {
                observed = Some(guard.clone().observe_committed(state)?);
            }
            if guard.taken(state)? {
                return Ok(true);
            }
            blocked()
        };
        match plan_create(entries, check) {
            Plan::Build(entries) => Ok(entries),
            other => {
                decided = Some(other);
                Ok(Vec::new())
            }
        }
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
mod tests {
    use super::*;

    fn entry() -> CatalogEntry {
        CatalogEntry::DeleteSequence {
            database_id: 0,
            tenant_id: 1,
            name: "plan-create".to_string(),
            target_descriptor_version: 0,
            target_hlc: nodedb_types::Hlc::ZERO,
        }
    }

    #[test]
    fn a_visible_name_plans_no_entry() {
        assert!(matches!(
            plan_create(vec![entry()], || Ok(true)),
            Plan::Taken
        ));
    }

    #[test]
    fn a_free_name_plans_the_entry() {
        assert!(matches!(
            plan_create(vec![entry()], || Ok(false)),
            Plan::Build(_)
        ));
    }

    #[test]
    fn a_failed_check_plans_no_entry_and_keeps_its_error() {
        let plan = plan_create(vec![entry()], || {
            Err(DdlError::new("XX000", "registry read"))
        });
        match plan {
            Plan::Refused(err) => assert_eq!(err.sqlstate, "XX000"),
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    fn sequence_entry(name: &str) -> CatalogEntry {
        let def = crate::control::security::catalog::sequence_types::StoredSequence::new(
            0,
            1,
            name.to_string(),
            "create_propose_test".to_string(),
        );
        CatalogEntry::PutSequence(Box::new(def))
    }

    /// The second create of one name is `Taken`, decided by the check that
    /// runs inside the plan, and it leaves the first sequence untouched.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_second_create_of_one_name_is_taken_under_the_lock() {
        let cluster = crate::control::cluster::test_one_node::boot().await;
        let state = &cluster.state;
        let check = || {
            CreateGuard::new("sequence", "taken_seq", |state| {
                Ok(state.sequence_registry.exists(0, 1, "taken_seq"))
            })
        };

        let first = propose_if_free(state, sequence_entry("taken_seq"), check())
            .await
            .expect("first create");
        assert!(
            matches!(first, Created::Proposed(o) if o.is_replicated()),
            "{first:?}"
        );
        assert!(state.sequence_registry.exists(0, 1, "taken_seq"));

        let second = propose_if_free(state, sequence_entry("taken_seq"), check())
            .await
            .expect("second create");
        assert_eq!(second, Created::Taken);
        cluster.shutdown().await;
    }

    /// A refusal from the check reaches the caller and proposes nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_check_proposes_nothing() {
        let cluster = crate::control::cluster::test_one_node::boot().await;
        let state = &cluster.state;
        let refused = propose_if_free(
            state,
            sequence_entry("refused_seq"),
            CreateGuard::new("sequence", "refused_seq", |_| {
                Err(DdlError::new("XX000", "registry read"))
            }),
        )
        .await
        .expect_err("the check error is returned");
        assert_eq!(refused.sqlstate, "XX000");
        assert!(!state.sequence_registry.exists(0, 1, "refused_seq"));
        cluster.shutdown().await;
    }
}
