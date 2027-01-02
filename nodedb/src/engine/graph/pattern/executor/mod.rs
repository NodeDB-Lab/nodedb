// SPDX-License-Identifier: BUSL-1.1

//! MATCH pattern executor — runs pattern matching on the CSR index.
//!
//! Takes a parsed `MatchQuery` and produces a result set of bound variable
//! assignments. Each assignment is a row mapping variable names to node/edge IDs.

pub(super) mod aggregate;
pub(super) mod continuation;
#[cfg(test)]
mod continuation_tests;
pub(super) mod core;
pub(super) mod edge_props;
#[cfg(test)]
mod edge_props_tests;
pub(super) mod expansion;
#[cfg(test)]
mod expansion_tests;
pub(super) mod expansion_types;
pub(super) mod late_tail;
pub(super) mod order;
pub(super) mod overlay_expand;
pub(super) mod predicates;
pub(super) mod predicates_eval;
#[cfg(test)]
mod predicates_tests;
pub(super) mod properties;
pub(super) mod row;
pub(super) mod types;
pub(super) mod varlen_named;
#[cfg(test)]
mod varlen_named_tests;

#[cfg(test)]
mod unnamed_chain_tests;

pub use self::continuation::{execute_continuation, execute_varlen_resume};
pub use self::core::{MatchExecCtx, execute, rows_to_msgpack};
pub use self::edge_props::StagedEdgeProperties;
pub use self::expansion::VarLenCaps;
pub use self::late_tail::{deferred_node_names, finish_deferred_rows};
pub use self::order::finish_match_rows;
pub use self::predicates::{DocumentCut, PropertyLookup};
pub use self::properties::PrefetchedDocs;
pub use self::row::row_fingerprint;
pub use self::types::{
    BindingRow, ContinuationSeed, MatchOutcome, UnresolvedExpansion, VarLenResume,
};
