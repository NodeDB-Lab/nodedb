// SPDX-License-Identifier: BUSL-1.1

//! Backed-up sidecar rows of vector-primary collections.
//!
//! A vector-primary row keeps its vector on an index node and every other
//! column in a sparse-store sidecar. The sidecar is a `zerompk` tagged
//! `HashMap<String, Value>`, the encoding every live write stores. The
//! backup's document section carries each sidecar version in that encoding,
//! keyed by the row's storage key.
//!
//! A sidecar re-issues with its row's nodes, in the row's `vector_restore`
//! sub-record, never as a document row. A document put decodes its body as
//! plain MessagePack, which reads each tagged value as a two-element array.
//! The vector install writes the sidecar bytes as the backup holds them, at
//! each version's system time and valid interval.

use std::collections::BTreeMap;

use nodedb_types::{StorageKey, Surrogate};

use crate::engine::sparse::btree_versioned::{TAG_LIVE, TAG_TOMBSTONE, decode_value};
use crate::wal::VectorSidecarVersion;

use super::super::target::RestoredName;

/// One collection's sidecar rows: every version of each row, ascending by
/// `sys_from`, keyed by the surrogate the backup stored the row under.
pub(super) type CollectionSidecars = BTreeMap<Surrogate, Vec<VectorSidecarVersion>>;

/// Every backed-up sidecar row of one database, keyed by bare collection
/// name, with the collection's names in the destination.
#[derive(Default)]
pub(in crate::control::backup::restore) struct RestoredSidecars {
    by_collection: BTreeMap<String, (RestoredName, CollectionSidecars)>,
}

impl RestoredSidecars {
    /// Add row `key` of collection `name` with its stored `versions`, each
    /// `(sys_from, versioned value)`, in system-time order.
    pub(super) fn insert_row(
        &mut self,
        name: &RestoredName,
        key: StorageKey,
        versions: &[(i64, Vec<u8>)],
    ) -> crate::Result<()> {
        let mut decoded = Vec::with_capacity(versions.len());
        for (sys_from, raw) in versions {
            let version = decode_value(raw)?;
            let body = match version.tag {
                TAG_LIVE => Some(version.body.to_vec()),
                TAG_TOMBSTONE => None,
                tag => {
                    return Err(crate::Error::Serialization {
                        format: "versioned-doc".into(),
                        detail: format!(
                            "restore: version {sys_from} of sidecar row {key} of '{}' carries \
                             tag {tag:#04x}, which no write path records",
                            name.bare
                        ),
                    });
                }
            };
            decoded.push(VectorSidecarVersion {
                sys_from: *sys_from,
                valid_from_ms: version.valid_from_ms,
                valid_until_ms: version.valid_until_ms,
                body,
            });
        }
        self.by_collection
            .entry(name.bare.clone())
            .or_insert_with(|| (name.clone(), CollectionSidecars::new()))
            .1
            .insert(key.surrogate(), decoded);
        Ok(())
    }

    /// Take every sidecar row of the collection named `bare`.
    pub(super) fn take(&mut self, bare: &str) -> CollectionSidecars {
        self.by_collection
            .remove(bare)
            .map(|(_, rows)| rows)
            .unwrap_or_default()
    }

    /// The collections no backed-up index took, with their rows.
    pub(super) fn into_remaining(self) -> impl Iterator<Item = (RestoredName, CollectionSidecars)> {
        self.by_collection.into_values()
    }
}

#[cfg(test)]
#[path = "sidecars_tests.rs"]
mod tests;
