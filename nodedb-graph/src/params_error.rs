// SPDX-License-Identifier: Apache-2.0

//! Why a graph algorithm refused its parameters.

use thiserror::Error;

/// [`AlgoParams::validate`](crate::AlgoParams::validate) refused a parameter.
///
/// Every variant is a fault of the caller's statement, never of the graph.
#[derive(Debug, Clone, PartialEq, Error)]
#[non_exhaustive]
pub enum AlgoParamError {
    /// The parameter belongs to other algorithms than the one that runs.
    #[error("{param} is only supported for {supported}")]
    NotSupported {
        param: &'static str,
        supported: &'static str,
    },

    #[error("DAMPING must be a finite number in (0, 1); got {got}")]
    DampingOutOfRange { got: f64 },

    #[error("{param} must be a positive finite number; got {got}")]
    NotPositive { param: &'static str, got: f64 },

    #[error("{param} must be at least 1")]
    Zero { param: &'static str },

    #[error("{param} {got} exceeds maximum allowed value {max}")]
    AboveCap {
        param: &'static str,
        got: usize,
        max: usize,
    },

    /// The value is not one of the words the parameter takes.
    #[error("invalid {param} '{got}'; expected {expected}")]
    UnknownWord {
        param: &'static str,
        got: String,
        expected: &'static str,
    },

    #[error("SSSP requires FROM '<source_node>'")]
    MissingSourceNode,

    #[error(
        "PERSONALIZATION weight for '{node}' must be a non-negative finite number; got {weight}"
    )]
    InvalidSeedWeight { node: String, weight: f64 },

    #[error("PERSONALIZATION weight sum must be finite")]
    SeedSumNotFinite,
}
