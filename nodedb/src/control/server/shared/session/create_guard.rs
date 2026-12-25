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

use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;

use super::ddl_buffer::{self, BufferedDdl};

type Check = Arc<dyn Fn(&SharedState) -> Result<bool, DdlError> + Send + Sync>;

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
/// and a committed row holds it now, or when a record the batch writes changed
/// since its statement.
pub fn check_batch(buffered: &[BufferedDdl], state: &SharedState) -> crate::Result<()> {
    for guard in buffered.iter().filter_map(|item| item.guard.as_ref()) {
        if !guard.held_at_statement && guard.taken(state)? {
            return Err(guard.duplicate().into());
        }
    }
    super::stale_target::check_unchanged(buffered, state.credentials.catalog())?;
    Ok(())
}
