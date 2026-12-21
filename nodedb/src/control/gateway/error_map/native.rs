// SPDX-License-Identifier: BUSL-1.1

//! Native-protocol error shape: `(numeric code, message)`.

use nodedb_types::error::ErrorCode;

use super::gateway_map::GatewayErrorMap;
use crate::Error;

impl GatewayErrorMap {
    /// Map a gateway error into `(code, message)` for the native protocol.
    ///
    /// The code and message are the ones the native error frame carries,
    /// from the one native mapping the listener uses. The code is the stable
    /// `nodedb_types::error::ErrorCode`, so a native client switches on it
    /// without string matching.
    pub fn to_native(err: &Error) -> (ErrorCode, String) {
        let fields = crate::control::server::native::dispatch::native_error_fields(err);
        (fields.code, fields.message)
    }
}

#[cfg(test)]
#[path = "native_tests.rs"]
mod tests;
