// SPDX-License-Identifier: BUSL-1.1

//! The name check a buffered create repeats at COMMIT.
//!
//! A create inside `BEGIN` checks its name against the committed catalog and
//! the transaction's own buffer, then buffers a `Put*` entry. Another session
//! can commit that name first, and the applier stores the entry as given. The create carries a [`CreateGuard`] that COMMIT runs
//! under the preparation lease, so the second COMMIT of a name refuses.
//!
//! The guard reads committed rows only at COMMIT, because the buffer is
//! already taken. A statement that dropped the name earlier in the same
//! transaction releases it: the guard records, at statement time, whether a
//! committed row already held the name, and COMMIT refuses only a name that
//! was free then and is held now.

use std::sync::Arc;

use nodedb_types::Hlc;

use crate::control::security::catalog::StoredCollection;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::ddl_buffer::{self, BufferedDdl};

type Check = Arc<dyn Fn(&SharedState) -> Result<bool, DdlError> + Send + Sync>;

/// The collection a create depends on, as its statement read it: the source
/// of a view or an alert, the target of a trigger, a policy or an index.
///
/// Read it before the statement validates the collection. The guard then
/// refuses the create when that collection was dropped or created again by
/// the time the create applies.
#[derive(Debug, Clone, Default)]
pub struct ParentCollection(Option<ParentKey>);

#[derive(Debug, Clone)]
struct ParentKey {
    database_id: DatabaseId,
    tenant_id: u64,
    name: String,
    incarnation: Hlc,
}

impl ParentCollection {
    /// The live collection `name`. A name with none holds nothing to check:
    /// the statement's own validation answers for it.
    pub fn read(
        state: &SharedState,
        database_id: DatabaseId,
        tenant_id: u64,
        name: &str,
    ) -> Result<Self, DdlError> {
        let row = state
            .credentials
            .catalog()
            .get_collection(database_id, tenant_id, name)
            .map_err(|e| DdlError::from_error(&e))?;
        Ok(row
            .filter(|row| row.is_active)
            .map_or_else(Self::default, |row| Self::of(&row)))
    }

    /// The collection `row`. One that this transaction created has no
    /// incarnation before COMMIT, and no other session can drop it.
    pub fn of(row: &StoredCollection) -> Self {
        Self((row.incarnation != Hlc::ZERO).then(|| ParentKey {
            database_id: row.database_id,
            tenant_id: row.tenant_id,
            name: row.name.clone(),
            incarnation: row.incarnation,
        }))
    }

    /// The name of the collection, when it is no longer the one read.
    fn gone(&self, state: &SharedState) -> crate::Result<Option<&str>> {
        let Some(key) = &self.0 else {
            return Ok(None);
        };
        let row = state.credentials.catalog().get_collection(
            key.database_id,
            key.tenant_id,
            &key.name,
        )?;
        let same = row.is_some_and(|row| row.is_active && row.incarnation == key.incarnation);
        Ok((!same).then_some(key.name.as_str()))
    }
}

/// Reports whether an object of one create's name exists.
#[derive(Clone)]
pub struct CreateGuard {
    kind: &'static str,
    name: String,
    check: Check,
    /// The SQLSTATE and message of a refusal that is not "already exists".
    refusal: Option<(&'static str, String)>,
    /// Whether a committed row held the name when the statement buffered.
    held_at_statement: bool,
    /// The collection the create depends on.
    parent: ParentCollection,
}

impl std::fmt::Debug for CreateGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CreateGuard")
            .field("kind", &self.kind)
            .field("name", &self.name)
            .field("held_at_statement", &self.held_at_statement)
            .finish()
    }
}

impl CreateGuard {
    /// `taken` reports whether an object of `name` exists. It owns what it
    /// reads from and runs again at COMMIT, so it takes the state as an
    /// argument. `kind` names the object in the refusal.
    pub fn new(
        kind: &'static str,
        name: impl Into<String>,
        taken: impl Fn(&SharedState) -> Result<bool, DdlError> + Send + Sync + 'static,
    ) -> Self {
        Self {
            kind,
            name: name.into(),
            check: Arc::new(taken),
            refusal: None,
            held_at_statement: false,
            parent: ParentCollection::default(),
        }
    }

    /// Refuse the create once `parent` is gone, in the plan and at COMMIT.
    pub fn on_collection(mut self, parent: ParentCollection) -> Self {
        self.parent = parent;
        self
    }

    /// Refuse with `42P01` when the collection the create depends on is not
    /// the one its statement read.
    pub fn check_parent(&self, state: &SharedState) -> Result<(), DdlError> {
        match self.parent.gone(state)? {
            Some(name) => Err(DdlError::new(
                "42P01",
                format!(
                    "collection '{name}' was dropped while {} \"{}\" was created",
                    self.kind, self.name
                ),
            )),
            None => Ok(()),
        }
    }

    /// Whether an object of the name exists, as the open transaction sees it.
    pub fn taken(&self, state: &SharedState) -> Result<bool, DdlError> {
        (self.check)(state)
    }

    /// Record whether a committed row holds the name now, ignoring the open
    /// transaction's buffer.
    pub fn observe_committed(mut self, state: &SharedState) -> Result<Self, DdlError> {
        self.held_at_statement = ddl_buffer::without_overlay(|| (self.check)(state))?;
        Ok(self)
    }

    /// Refuse with `sqlstate` and `message`, for a check that is not a plain
    /// name check.
    pub fn refusing_with(mut self, sqlstate: &'static str, message: impl Into<String>) -> Self {
        self.refusal = Some((sqlstate, message.into()));
        self
    }

    fn duplicate(&self) -> DdlError {
        match &self.refusal {
            Some((sqlstate, message)) => DdlError::new(*sqlstate, message.clone()),
            None => DdlError::new(
                "42710",
                format!("{} \"{}\" already exists", self.kind, self.name),
            ),
        }
    }
}

/// Refuse the batch when a buffered create's name was free at its statement
/// and a committed row holds it now, when the collection it depends on is
/// gone, or when a record the batch writes changed since its statement.
pub fn check_batch(buffered: &[BufferedDdl], state: &SharedState) -> crate::Result<()> {
    for guard in buffered.iter().filter_map(|item| item.guard.as_ref()) {
        if !guard.held_at_statement && guard.taken(state)? {
            return Err(guard.duplicate().into());
        }
        if guard.parent.gone(state)?.is_some() {
            return Err(super::stale_target::changed_since().into());
        }
    }
    super::stale_target::check_unchanged(buffered, state.credentials.catalog())?;
    Ok(())
}
