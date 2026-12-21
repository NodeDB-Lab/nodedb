// SPDX-License-Identifier: BUSL-1.1

//! pgwire error shape: `(SQLSTATE, message)`.

use super::gateway_map::GatewayErrorMap;
use crate::Error;

impl GatewayErrorMap {
    /// Map a gateway error into `(sqlstate, message)` for pgwire.
    ///
    /// One table answers for the direct and the routed path, so a client sees
    /// the same class and message for a given error either way.
    pub fn to_pgwire(err: &Error) -> (&'static str, String) {
        let (_severity, state, message) =
            crate::control::server::pgwire::types::error_to_sqlstate(err);
        (state, message)
    }
}

#[cfg(test)]
#[path = "pgwire_tests.rs"]
mod tests;
