// SPDX-License-Identifier: BUSL-1.1

//! Session timeout and DDL authorization policy carried on [`super::SharedState`].

/// Session lifetime and DDL authorization settings read once at startup from
/// `[auth]` config.
pub(super) struct SessionAuthPolicy {
    /// Idle session timeout in seconds (0 = no timeout).
    pub(super) idle_timeout_secs: u64,
    /// Absolute session lifetime in seconds (0 = disabled).
    pub(super) session_absolute_timeout_secs: u64,
    /// DDL authorization policy, read once at startup.
    pub(super) ddl_authorization: crate::config::auth::DdlAuthorizationMode,
}
