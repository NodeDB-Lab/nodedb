// SPDX-License-Identifier: BUSL-1.1

//! HTTP error shape: `(status_code, message)`.

use super::gateway_map::GatewayErrorMap;
use super::sqlstate_status::sqlstate_to_http_status;
use crate::Error;

impl GatewayErrorMap {
    /// Map a SQLSTATE into an HTTP status, for an error that reaches HTTP as
    /// a SQLSTATE, such as a DDL error. [`Self::to_http`] reads the same
    /// table, so a DDL error and a gateway error of one class answer one
    /// status.
    pub fn sqlstate_to_http(sqlstate: &str) -> u16 {
        sqlstate_to_http_status(sqlstate)
    }

    /// Map a gateway error into `(http_status_code, message)` for HTTP.
    ///
    /// The status follows the SQLSTATE pgwire renders for the error, through
    /// the one SQLSTATE status table. One error answers one class on pgwire,
    /// native and HTTP. Only an `XX000` or `58` class error reads as a 500.
    /// A Data-Plane verdict answers with its public message.
    pub fn to_http(err: &Error) -> (u16, String) {
        let (_severity, state, message) =
            crate::control::server::pgwire::types::error_to_sqlstate(err);
        let message = if let Error::DataPlane(_) = err {
            crate::error_classify::classify(err).message().to_owned()
        } else {
            message
        };
        (sqlstate_to_http_status(state), message)
    }
}

#[cfg(test)]
#[path = "http_tests.rs"]
mod tests;
