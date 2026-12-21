// SPDX-License-Identifier: BUSL-1.1

//! Why an OTLP receiver refused a request's authentication.

/// A refused OTLP request. The `Display` text is the body the client receives.
#[derive(Debug, thiserror::Error)]
pub enum OtelAuthError {
    #[error("missing Authorization: Bearer <token> header")]
    MissingHeader,

    #[error("invalid authorization header encoding")]
    HeaderEncoding,

    #[error("invalid authorization header")]
    MalformedHeader,

    #[error("invalid bearer token")]
    InvalidToken,

    /// The TLS policy refused the request's transport.
    #[error(transparent)]
    Transport(Box<crate::Error>),
}

impl From<OtelAuthError> for crate::Error {
    fn from(error: OtelAuthError) -> Self {
        match error {
            OtelAuthError::Transport(cause) => *cause,
            refusal @ (OtelAuthError::MissingHeader
            | OtelAuthError::HeaderEncoding
            | OtelAuthError::MalformedHeader
            | OtelAuthError::InvalidToken) => crate::Error::BadRequest {
                detail: format!("OTLP authentication refused: {refusal}"),
            },
        }
    }
}

#[cfg(test)]
#[path = "auth_error_tests.rs"]
mod tests;
