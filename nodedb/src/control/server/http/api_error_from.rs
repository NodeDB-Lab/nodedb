// SPDX-License-Identifier: BUSL-1.1

//! The one conversion of an internal `Error` into the HTTP error a client
//! reads.

use nodedb_types::error::sqlstate;

use super::auth::ApiError;

/// The status and message come from the one gateway mapping,
/// [`GatewayErrorMap::to_http`](crate::control::gateway::GatewayErrorMap::to_http).
/// A rate refusal and a `57P03` capacity refusal also carry a `Retry-After`
/// hint.
impl From<crate::Error> for ApiError {
    fn from(e: crate::Error) -> Self {
        let (status, message) = crate::control::gateway::GatewayErrorMap::to_http(&e);
        // A computed entry's internal row key shows as its alias.
        let message = crate::control::planner::computed_row_key::decode_text(&message);
        if let crate::Error::RateExceeded { retry_after_ms, .. } = &e {
            return Self::RateLimited {
                message,
                retry_after_secs: retry_after_ms.div_ceil(1000).max(1),
            };
        }
        let (_severity, state, _message) =
            crate::control::server::pgwire::types::error_to_sqlstate(&e);
        if state == sqlstate::SERVER_OVERLOAD {
            return Self::Overloaded {
                message,
                code: crate::error_classify::classify(&e).code(),
            };
        }
        if let Some(detail) = e.detail_line() {
            return Self::Detailed {
                status,
                message,
                detail: detail.to_string(),
            };
        }
        Self::HttpStatus(status, message)
    }
}
