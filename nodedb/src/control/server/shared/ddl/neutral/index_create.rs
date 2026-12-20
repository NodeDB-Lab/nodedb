// SPDX-License-Identifier: BUSL-1.1

//! The shared write of a `CREATE <kind> INDEX`: the index record and its
//! owner, plus the entries the kind adds, checked for a taken name under the
//! DDL preparation lock.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::catalog::StoredIndexRecord;
use crate::control::server::shared::ddl::index_registry::{IndexRegistration, index_name_holder};
use crate::control::server::shared::ddl::owner::owner_entry;
use crate::control::server::shared::session::create_guard::CreateGuard;
use crate::control::state::SharedState;

use super::super::result::DdlError;
use super::create_propose::{Created, propose_all_if_free};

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

/// Propose `record`, the index record `registration` declares, with its
/// owner and the `extra` entries, as one batch.
///
/// The name check and `blocked` run under the DDL preparation lock, so two
/// creates that both passed the early check cannot both commit.
pub(super) async fn propose_new_index<F>(
    state: &SharedState,
    registration: &IndexRegistration<'_>,
    record: CatalogEntry,
    owner: &str,
    extra: Vec<CatalogEntry>,
    blocked: F,
    command: &str,
) -> Result<IndexCreate, DdlError>
where
    F: FnOnce() -> Result<bool, DdlError>,
{
    let mut entries = extra;
    entries.push(record);
    entries.push(owner_entry(
        registration.kind.owner_object_type(),
        registration.database_id.as_u64(),
        registration.tenant_id,
        registration.name,
        owner,
    ));
    let guard = CreateGuard::new("index", registration.name, {
        let (database_id, tenant_id) = (registration.database_id, registration.tenant_id);
        let (name, command) = (registration.name.to_string(), command.to_string());
        move |state| {
            Ok(index_name_holder(state, database_id, tenant_id, &name, &command)?.is_some())
        }
    });
    let created = propose_all_if_free(state, entries, guard, blocked).await?;
    if created != Created::Taken {
        return Ok(IndexCreate::Created);
    }
    let holder = index_name_holder(
        state,
        registration.database_id,
        registration.tenant_id,
        registration.name,
        command,
    )?;
    Ok(match holder {
        Some(holder) => IndexCreate::NameTaken(Box::new(holder)),
        None => IndexCreate::Blocked,
    })
}
