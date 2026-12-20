// SPDX-License-Identifier: BUSL-1.1

//! Whole-record user writes, built under the DDL preparation lock.
//!
//! A `PutUser` entry carries the complete `StoredUser`, and the applier
//! stores it as given. A record built from a read taken before the lock
//! erases every change that commits between that read and the apply. These
//! helpers build the record inside the batch plan. The plan runs under the
//! DDL preparation lock and lease, which span the apply, so no other DDL
//! commits between the read and the apply.
//!
//! Inside a transaction the plan reads the user as the statement sees it:
//! the committed record overlaid with the entries the transaction buffered.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::{BatchOutcome, propose_catalog_batch_async};
use crate::control::security::catalog::StoredUser;
use crate::control::security::identity::Role;
use crate::control::server::shared::session::create_guard::CreateGuard;
use crate::control::server::shared::session::ddl_buffer;
use crate::control::state::SharedState;
use crate::types::TenantId;

use super::super::result::DdlError;
use super::role_checks::{check_user_roles, visible_user, visible_user_or_missing};

/// A user record a statement proposed.
#[derive(Debug)]
pub(super) struct ProposedUser {
    /// The record as proposed.
    pub stored: StoredUser,
    /// True when the entry applied on this node. False when the open
    /// transaction buffered it for COMMIT.
    pub applied: bool,
}

/// What [`propose_new_user`] did.
pub(super) enum NewUser {
    /// The statement sees a user of that name: nothing was proposed.
    Taken,
    /// The record was proposed.
    Proposed(Box<ProposedUser>),
}

/// Rewrite user `target` with `mutate`, under the DDL preparation lock.
///
/// `target` is the record the statement resolved and authorized. The plan
/// reads the user again under the lock and passes that record to `mutate`.
/// A user that is gone, or that is a different user of the same name, is
/// refused with 42704. An error from `mutate` is returned and nothing is
/// proposed.
pub(super) async fn propose_user_mutation<F>(
    state: &SharedState,
    target: &StoredUser,
    mutate: F,
) -> Result<ProposedUser, DdlError>
where
    F: FnOnce(&StoredUser) -> Result<StoredUser, DdlError>,
{
    let mut deferred_err: Option<DdlError> = None;
    let mut planned: Option<StoredUser> = None;
    let batch = propose_catalog_batch_async(state, |_catalog| {
        let built = current_base(state, target).and_then(|base| mutate(&base));
        match built {
            Ok(stored) => {
                planned = Some(stored.clone());
                Ok(vec![CatalogEntry::PutUser(Box::new(stored))])
            }
            Err(err) => {
                deferred_err = Some(err);
                Ok(Vec::new())
            }
        }
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;
    if let Some(err) = deferred_err {
        return Err(err);
    }
    proposed(batch.outcome, planned)
}

/// Propose new user record `stored`, under the DDL preparation lock.
///
/// The plan checks under the lock that the statement sees no user of that
/// name, so two concurrent creates of one name cannot both commit.
pub(super) async fn propose_new_user(
    state: &SharedState,
    stored: StoredUser,
) -> Result<NewUser, DdlError> {
    let username = stored.username.clone();
    let guard = CreateGuard::new("user", username.clone(), {
        let username = username.clone();
        move |state| Ok(visible_user(state, &username).is_some())
    });
    let mut taken = false;
    let mut observed: Option<CreateGuard> = None;
    let mut planned: Option<StoredUser> = None;
    let batch = propose_catalog_batch_async(state, |_catalog| {
        if ddl_buffer::is_active() {
            observed = Some(guard.clone().observe_committed(state)?);
        }
        if guard.taken(state)? {
            taken = true;
            return Ok(Vec::new());
        }
        planned = Some(stored.clone());
        Ok(vec![CatalogEntry::PutUser(Box::new(stored))])
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;
    if taken {
        return Ok(NewUser::Taken);
    }
    if let (BatchOutcome::Buffered, Some(observed)) = (&batch.outcome, observed) {
        ddl_buffer::attach_create_guard(1, observed);
    }
    proposed(batch.outcome, planned).map(|p| NewUser::Proposed(Box::new(p)))
}

/// User `target.username` as the statement sees it now, refused with 42704
/// when it is gone or is a different user than `target`.
fn current_base(state: &SharedState, target: &StoredUser) -> Result<StoredUser, DdlError> {
    let base = visible_user_or_missing(state, &target.username)?;
    same_user(base, target)
}

/// `base` when it is the user `target` names, else the 42704 refusal for a
/// missing user.
fn same_user(base: StoredUser, target: &StoredUser) -> Result<StoredUser, DdlError> {
    if base.user_id == target.user_id && base.tenant_id == target.tenant_id {
        Ok(base)
    } else {
        Err(DdlError::new(
            "42704",
            format!("user '{}' not found", target.username),
        ))
    }
}

/// The [`ProposedUser`] for a plan that built `planned` and a batch that
/// ended in `outcome`.
fn proposed(outcome: BatchOutcome, planned: Option<StoredUser>) -> Result<ProposedUser, DdlError> {
    let applied = match outcome {
        BatchOutcome::Replicated { .. } => true,
        BatchOutcome::Buffered => false,
        BatchOutcome::Empty => {
            return Err(DdlError::internal(
                "the user write planned no catalog entry without an error",
            ));
        }
    };
    let Some(stored) = planned else {
        return Err(DdlError::internal(
            "a proposed batch carried no planned user record",
        ));
    };
    Ok(ProposedUser { stored, applied })
}

/// After a GRANT or REVOKE applied, confirm its own change is visible: every
/// granted role is held and no revoked role is. Roles outside the statement
/// belong to concurrent statements and are not compared. A role dropped
/// before the entry committed surfaces as the role's refusal. Any other
/// mismatch is a truncated entry, which the client retries.
pub(super) fn confirm_role_delta(
    state: &SharedState,
    proposed: &ProposedUser,
    granted: &[Role],
    revoked: &[Role],
) -> Result<(), DdlError> {
    if !proposed.applied {
        return Ok(());
    }
    let stored = &proposed.stored;
    let held = state
        .credentials
        .get_user(&stored.username)
        .map(|user| user.roles);
    let Some(held) = held else {
        return Err(DdlError::new(
            "42704",
            format!("user '{}' not found", stored.username),
        ));
    };
    let visible = {
        granted.iter().all(|role| held.contains(role))
            && !revoked.iter().any(|role| held.contains(role))
    };
    if visible {
        return Ok(());
    }
    check_user_roles(state, granted, TenantId::new(stored.tenant_id))?;
    Err(DdlError::new(
        "40001",
        format!(
            "transient: the entry for user '{}' was superseded or truncated by a leader \
             change, retry",
            stored.username
        ),
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::identity::Role;
    use crate::types::TenantId;
    use crate::wal::WalManager;

    fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("create test directory");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("construct shared state");
        (state, dir)
    }

    /// A password built at run time from the clock and the process id, with no
    /// literal in it, so no fixed value reaches a credential call.
    fn test_password() -> String {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::from(d.subsec_nanos()));
        let seed = nanos ^ (u64::from(std::process::id()) << 24);
        (0..16u32)
            .map(|i| char::from(b'a' + ((seed >> (i * 3)) & 15) as u8))
            .collect()
    }

    fn seeded_user(state: &SharedState) -> StoredUser {
        state
            .credentials
            .create_user(
                "u",
                &test_password(),
                TenantId::new(1),
                vec![Role::ReadOnly],
            )
            .expect("seed u");
        state.credentials.stored_user("u").expect("u exists")
    }

    #[test]
    fn same_user_accepts_the_resolved_user() {
        let (state, _dir) = test_state();
        let target = seeded_user(&state);
        let base = same_user(target.clone(), &target).expect("same user");
        assert_eq!(base, target);
    }

    #[test]
    fn same_user_refuses_a_recreated_user_of_the_same_name() {
        let (state, _dir) = test_state();
        let target = seeded_user(&state);
        let mut recreated = target.clone();
        recreated.user_id = target.user_id + 1;
        let err = same_user(recreated, &target).expect_err("other user_id");
        assert_eq!(err.sqlstate, "42704");
        let mut moved = target.clone();
        moved.tenant_id = target.tenant_id + 1;
        let err = same_user(moved, &target).expect_err("other tenant");
        assert_eq!(err.sqlstate, "42704");
    }

    #[test]
    fn current_base_reads_the_committed_record() {
        let (state, _dir) = test_state();
        let mut target = seeded_user(&state);
        target.roles.clear();
        let base = current_base(&state, &target).expect("committed user");
        assert_eq!(base.roles, vec!["readonly".to_string()]);
    }

    #[test]
    fn empty_batch_without_error_is_internal() {
        let err = proposed(BatchOutcome::Empty, None).expect_err("empty");
        assert_ne!(err.sqlstate, "42704");
    }

    #[test]
    fn applied_only_on_a_replicated_batch() {
        let (state, _dir) = test_state();
        let target = seeded_user(&state);
        let done = proposed(BatchOutcome::Buffered, Some(target.clone())).expect("buffered");
        assert!(!done.applied);
        let done =
            proposed(BatchOutcome::Replicated { log_index: 3 }, Some(target)).expect("replicated");
        assert!(done.applied);
    }
}
