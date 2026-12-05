// SPDX-License-Identifier: BUSL-1.1

//! Bitemporal EdgeStore primitives.
//!
//! Key layout appends a 20-digit zero-padded `system_from` ordinal suffix to
//! the edge's composite key:
//!
//! ```text
//! {collection}\x00{src}\x00{label}\x00{dst}\x00{system_from:020}
//! ```
//!
//! `system_from` is an HLC-aligned `i64` ordinal (nanosecond-precision,
//! strictly monotonic per write) produced by
//! [`nodedb_types::OrdinalClock::next_ordinal`]. User-facing "AS OF SYSTEM
//! TIME `<ms>`" queries translate via
//! [`nodedb_types::ms_to_ordinal_upper`].
//!
//! Values are either an [`EdgeValuePayload`] (zerompk fixarray-5, first byte
//! `0x95`) or a single-byte sentinel ([`TOMBSTONE_SENTINEL`] `0xFF`,
//! [`GDPR_ERASURE_SENTINEL`] `0xFE`). Sentinels never collide with fixarray
//! prefixes (`0x90..=0x9f`).

pub mod collection_scan;
pub mod cut;
pub mod keys;
pub mod newest;
pub mod payload;
pub mod purge;
pub mod query;
pub mod read;
pub mod revert;
pub mod visibility;
pub mod write;

pub use collection_scan::CutEdge;
pub use cut::{EdgeCutInstall, EdgeFlip};
pub use keys::{
    EdgeRef, GDPR_ERASURE_SENTINEL, SYSTEM_TIME_WIDTH, TOMBSTONE_SENTINEL, edge_version_prefix,
    edge_version_prefix_with_id, is_gdpr_erasure, is_sentinel, is_tombstone,
    parse_versioned_edge_key, versioned_edge_key, versioned_edge_key_with_id,
};
pub use newest::EdgeHomeNewest;
pub use payload::EdgeValuePayload;
pub use purge::EdgePurgeCount;
pub use query::NeighborsAsOfParams;
pub use read::EdgePropertyReader;
pub use revert::{EdgeCountChange, EdgeVersionWrite};
pub use write::VersionStamp;
