// SPDX-License-Identifier: BUSL-1.1

//! Maps internal errors and DDL results onto the HTTP `ApiError` surface.

use super::super::super::super::auth::ApiError;

/// Map a DDL error to the HTTP error the client reads.
#[cfg(test)]
pub(super) fn ddl_error_to_api(error: crate::control::server::shared::ddl::DdlError) -> ApiError {
    super::super::super::result_shape::ddl_error_to_api(error)
}

#[cfg(not(test))]
pub(super) use super::super::super::result_shape::ddl_error_to_api;

/// Map a gateway error to the HTTP error the client reads, through the one
/// `crate::Error` to `ApiError` conversion.
pub(super) fn gateway_error(error: crate::Error) -> ApiError {
    ApiError::from(error)
}

/// Map a Data-Plane refusal to the HTTP error the client reads. A typed
/// refusal takes the status its code maps to. Only a refusal with no code is
/// an internal error.
pub(super) fn response_error(response: &crate::bridge::envelope::Response) -> ApiError {
    match response.error_code.as_deref() {
        Some(code) => gateway_error(crate::Error::DataPlane(code.clone())),
        None => ApiError::Internal("data plane returned an error status with no error code".into()),
    }
}

#[cfg(test)]
#[path = "encode_tests.rs"]
mod tests;
