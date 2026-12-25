// SPDX-License-Identifier: BUSL-1.1

//! The shared write of a `CREATE <kind> INDEX`: the index record and its
//! owner, plus the entries the kind adds, checked for a taken name under the
//! DDL preparation lock.

use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};

use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::catalog::StoredIndexRecord;
use crate::control::server::shared::ddl::index_registry::{IndexRegistration, index_name_holder};
use crate::control::server::shared::ddl::owner::owner_entry;
use crate::control::server::shared::session::create_guard::CreateGuard;
use crate::control::state::SharedState;

use super::super::result::DdlError;
use super::create_propose::{Created, propose_all_if_free_after};

type OnceCheck<'a> = Box<dyn FnOnce() -> Result<bool, DdlError> + Send + 'a>;
type RepeatCheck = Box<dyn Fn(&SharedState) -> Result<bool, DdlError> + Send + Sync>;
type EngineStep<'a> = Pin<Box<dyn Future<Output = Result<(), DdlError>> + Send + 'a>>;

/// The check an index kind adds to the name check.
pub(super) enum KindCheck<'a> {
    None,
    /// Runs at the statement only.
    AtStatement(OnceCheck<'a>),
    /// Runs at the statement, and again at COMMIT inside a transaction.
    AlsoAtCommit(RepeatCheck),
    /// The check, then the engine's own verdict under the preparation lock. A
    /// create that lost its name never reaches the engine step. Autocommit
    /// only: a transaction installs at COMMIT.
    ThenInstall(RepeatCheck, EngineStep<'a>),
}

/// What [`propose_new_index`] did.
#[derive(Debug)]
pub(super) enum IndexCreate {
    /// The entries committed.
    Created,
    /// An index of that name is live. The holder is the record that was
    /// read under the lock.
    NameTaken(Box<StoredIndexRecord>),
    /// The kind's own check (`blocked`) held under the lock.
    Blocked,
}

/// The error for a [`IndexCreate::Blocked`] from a kind whose check never
/// answers it.
pub(super) fn unexpected_block(command: &str, name: &str) -> DdlError {
    DdlError::internal(format!(
        "{command}: index '{name}' was refused with no holder of its name"
    ))
}

/// Propose `record`, the index record `registration` declares, with its
/// owner and the `extra` entries, as one batch.
///
/// The name check and `check` run under the DDL preparation lock, so two
/// creates that both passed the early check cannot both commit.
pub(super) async fn propose_new_index(
    state: &SharedState,
    registration: &IndexRegistration<'_>,
    record: CatalogEntry,
    owner: &str,
    extra: Vec<CatalogEntry>,
    check: KindCheck<'_>,
    command: &str,
) -> Result<IndexCreate, DdlError> {
    let (at_statement, at_commit, install) = match check {
        KindCheck::None => (None, None, None),
        KindCheck::AtStatement(check) => (Some(check), None, None),
        KindCheck::AlsoAtCommit(check) => (None, Some(check), None),
        KindCheck::ThenInstall(check, install) => (None, Some(check), Some(install)),
    };
    let mut entries = extra;
    entries.push(record);
    entries.push(owner_entry(
        registration.kind.owner_object_type(),
        registration.database_id.as_u64(),
        registration.tenant_id,
        registration.name,
        owner,
    ));
    // The record the last check found. The name can be free again by the time
    // the lock is released, so it is never read a second time.
    let holder: Arc<Mutex<Option<StoredIndexRecord>>> = Arc::default();
    let guard = CreateGuard::new("index", registration.name, {
        let holder = Arc::clone(&holder);
        let (database_id, tenant_id) = (registration.database_id, registration.tenant_id);
        let (name, command) = (registration.name.to_string(), command.to_string());
        move |state| {
            let named = index_name_holder(state, database_id, tenant_id, &name, &command)?;
            let taken =
                named.is_some() || at_commit.as_ref().map_or(Ok(false), |check| check(state))?;
            *holder.lock().unwrap_or_else(PoisonError::into_inner) = named;
            Ok(taken)
        }
    })
    .refusing_with(
        "42710",
        format!(
            "index \"{}\" conflicts with an index another transaction committed",
            registration.name
        ),
    )
    .on_collection(registration.parent.clone());
    let created = propose_all_if_free_after(
        state,
        entries,
        guard,
        || at_statement.map_or(Ok(false), |check| check()),
        async {
            match install {
                Some(install) => install.await,
                None => Ok(()),
            }
        },
    )
    .await?;
    if created != Created::Taken {
        return Ok(IndexCreate::Created);
    }
    let holder = holder.lock().unwrap_or_else(PoisonError::into_inner).take();
    Ok(match holder {
        Some(holder) => IndexCreate::NameTaken(Box::new(holder)),
        None => IndexCreate::Blocked,
    })
}
