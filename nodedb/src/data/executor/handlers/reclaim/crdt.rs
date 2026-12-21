// SPDX-License-Identifier: BUSL-1.1

//! CRDT engine reclaim — unlink a dropped collection's Loro checkpoint files.
//!
//! Checkpoint layout:
//! `{data_dir}/crdt-ckpt/core-{n}/gen-{m}/{hash(key)}.ckpt`, with each core's
//! `MANIFEST` naming its live generation.
//!
//! The CRDT checkpoint is written PER COLLECTION, not per tenant, so a dropped
//! collection leaves a file of its own behind. Without this pass that file stays
//! in the live generation, and `load_crdt_checkpoints` re-imports the dropped
//! collection's Loro state at every subsequent boot — indefinitely, since the
//! WAL records that dropped it are truncated away long before.
//!
//! Reclaim walks EVERY core's directory, because `data_dir` is shared and a
//! tenant's CRDT state is fragmented across cores by collection. The key comes
//! from the SAME builder the write path uses ([`crdt_ckpt_key`]), and the file
//! must store exactly that key before it is unlinked.

use std::path::Path;

use super::keyed::reclaim_keyed_exact;
use super::{ReclaimError, ReclaimStats, Result};
use crate::data::executor::crdt_checkpoint::{
    crdt_ckpt_gen_dir, crdt_ckpt_key, read_crdt_manifest_at,
};

/// Unlink every CRDT checkpoint file for `(database_id, tenant_id, collection)`
/// across every core's live generation. Returns stats; idempotent.
pub fn reclaim_crdt_checkpoints(
    data_dir: &Path,
    database_id: u64,
    tenant_id: u64,
    collection: &str,
) -> Result<ReclaimStats> {
    let root = data_dir.join("crdt-ckpt");
    let cores = match std::fs::read_dir(&root) {
        Ok(entries) => entries,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
            return Ok(ReclaimStats::default());
        }
        Err(source) => {
            return Err(ReclaimError::Io {
                operation: "read CRDT checkpoint root",
                path: root,
                source,
            });
        }
    };

    let key = crdt_ckpt_key(database_id, tenant_id, collection);

    let mut stats = ReclaimStats::default();
    for core_entry in cores {
        let core_entry = core_entry.map_err(|source| ReclaimError::Io {
            operation: "read CRDT checkpoint core entry",
            path: root.clone(),
            source,
        })?;
        let core_dir = core_entry.path();
        if !core_dir.is_dir() {
            continue;
        }
        // No manifest means no reachable generation for this core, so there is
        // nothing a boot could restore and nothing to reclaim. A corrupt
        // manifest is fail-closed: skipping it could release a same-name CREATE
        // while the predecessor's Loro state remains reachable, and a re-created
        // collection would inherit the dropped one's rows.
        let gen_dir = match read_crdt_manifest_at(&core_dir) {
            Ok(Some(manifest)) => crdt_ckpt_gen_dir(&core_dir, manifest.generation),
            Ok(None) => continue,
            Err(error) => {
                return Err(ReclaimError::Manifest {
                    engine: "crdt",
                    path: core_dir.join("MANIFEST"),
                    detail: error.to_string(),
                });
            }
        };
        // `.ckpt.tmp` is debris from a write that never renamed; it belongs to
        // this collection just the same and nothing else will collect it.
        reclaim_keyed_exact("crdt", &gen_dir, &key, &[], &mut stats)?;
    }
    Ok(stats)
}

#[cfg(test)]
#[path = "crdt_tests.rs"]
mod tests;
