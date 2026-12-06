// SPDX-License-Identifier: BUSL-1.1

//! `DISCARD` statement handler for pgwire sessions.

use nodedb_sql::DiscardTarget;
use pgwire::api::results::{Response, Tag};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};

use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity};
use crate::control::security::session_identity::stored_user_identity;
use crate::control::server::shared::session::{SessionId, TransactionState};

use super::super::types::error_to_pg;
use super::core::NodeDbPgHandler;

impl NodeDbPgHandler {
    /// Handle `DISCARD ALL | PLANS | SEQUENCES | TEMP | TEMPORARY`.
    pub(super) fn handle_discard(
        &self,
        identity: &AuthenticatedIdentity,
        session_id: SessionId,
        target: DiscardTarget,
    ) -> PgWireResult<Vec<Response>> {
        match target {
            DiscardTarget::All => {
                if self.sessions.transaction_state(session_id) != TransactionState::Idle {
                    return Err(error_to_pg(&crate::Error::NotInTransactionBlock {
                        statement: "DISCARD ALL".to_owned(),
                    }));
                }

                // In Trust mode, verify the authenticated user still stands before
                // wiping mutable state (mirrors `resolve_session_identity`).
                if matches!(&self.auth_mode, crate::config::auth::AuthMode::Trust) {
                    let _ =
                        stored_user_identity(&self.state, &identity.username, AuthMethod::Trust)
                            .filter(|current| current.user_id == identity.user_id)
                            .ok_or_else(|| {
                                PgWireError::UserError(Box::new(ErrorInfo::new(
                                    "FATAL".to_owned(),
                                    "28000".to_owned(),
                                    format!(
                                        "trust auth: user '{}' does not exist",
                                        identity.username
                                    ),
                                )))
                            })?;
                }

                // Remove active LISTEN subscriptions from NotifyBus before clearing handles.
                self.sessions
                    .unlisten_all_channels(session_id, &self.state.notify_bus);
                self.sessions.reset_session(session_id);
            }
            DiscardTarget::Plans => {
                self.sessions.clear_plan_cache(session_id);
            }
            DiscardTarget::Sequences => {
                self.sessions.clear_sequence_values(session_id);
            }
            DiscardTarget::Temp => {
                self.sessions.clear_temp_tables(session_id);
            }
        }
        Ok(vec![Response::Execution(Tag::new(target.command_tag()))])
    }
}
