// SPDX-License-Identifier: BUSL-1.1

//! Enum-label enforcement for the pgwire SQL path.
//!
//! The enforcement is protocol-neutral and lives in
//! `shared::check_constraint::statement`. This wrapper maps its verdict to a
//! pgwire error.

use nodedb_types::DatabaseId;
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::check_constraint::enforce_statement_enum_labels;
use crate::control::server::shared::ddl::result::DdlError;

use super::super::core::NodeDbPgHandler;

impl NodeDbPgHandler {
    /// Validate enum-typed column values against the custom type registry.
    pub(super) fn enforce_enum_labels_if_needed(
        &self,
        sql: &str,
        identity: &AuthenticatedIdentity,
        database_id: DatabaseId,
    ) -> PgWireResult<()> {
        enforce_statement_enum_labels(&self.state, identity, database_id, sql).map_err(pgwire_err)
    }
}

fn pgwire_err(error: DdlError) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_owned(),
        error.sqlstate,
        error.message,
    )))
}
