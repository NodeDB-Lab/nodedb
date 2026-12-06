// SPDX-License-Identifier: Apache-2.0

//! Dense integer CSR adjacency index with interned node IDs and labels.
//!
//! Split across:
//! - `types`     — struct definition, constructor, `Default`
//! - `interning` — node + label string↔id interning, node-label bitset
//! - `mutation`  — `add_edge`, `remove_edge`, `remove_node_edges`
//! - `lookup`    — neighbor queries, accessors, degree, iterators
//! - `scoped`    — collection-scoped read paths (MATCH / RAG)
//! - `label_filter` — an edge-label filter resolved against the partition
//! - `restore`   — exact edge writes and the reversals a rollback uses

pub mod collection_remove;
#[cfg(test)]
mod collection_remove_tests;
pub mod interning;
pub mod label_filter;
pub mod lookup;
pub mod lookup_eid;
#[cfg(test)]
mod lookup_tests;
pub mod mutation;
#[cfg(test)]
mod parallel_tests;
pub mod restore;
#[cfg(test)]
mod restore_tests;
pub mod scoped;
pub mod types;
#[cfg(test)]
mod types_tests;

pub use label_filter::LabelFilter;
pub use types::CsrIndex;
// Re-export shared Direction from nodedb-types via the types submodule.
pub use types::Direction;
