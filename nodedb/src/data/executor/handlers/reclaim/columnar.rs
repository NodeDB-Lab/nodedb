// SPDX-License-Identifier: BUSL-1.1

//! Columnar engine reclaim — unlink a dropped collection's columnar
//! checkpoint file.
//!
//! Checkpoint layout:
//! `{data_dir}/columnar-ckpt/core-{n}/gen-{m}/{hash(key)}.ckpt`, with each core's `MANIFEST` naming its live generation. Reclaim walks EVERY
//! core's directory, because `data_dir` is shared and the dropped collection
//! can be routed to any of them. Reclaim resolves each core's live
//! generation through the same manifest reader the load path uses so the two
//! can never disagree about which files are reachable. The key comes from the
//! SAME builder the write path uses ([`columnar_ckpt_key`]), and the file must
//! store exactly that key before it is unlinked.
//!
//! Every columnar-family collection has this file: `columnar`, `timeseries`
//! on columnar, and `spatial`, whose rows the columnar engine stores. The
//! columnar restore reinstalls the engine and rebuilds a spatial collection's
//! R-tree from the file's rows, so a file left behind resurrects a dropped
//! collection on the next boot, and the next checkpoint makes it permanent.
//!
//! Unlinking a file out of a published generation does not break the
//! manifest's promise. That promise is about the collections that are LIVE:
//! the dropped collection's records above the replay floor are tombstoned, and
//! the ones below it are no longer in the WAL.

use std::path::Path;

use super::keyed::reclaim_keyed_exact;
use super::{ReclaimError, ReclaimStats, Result};
use crate::data::executor::columnar_checkpoint::{
    columnar_ckpt_gen_dir, columnar_ckpt_key, read_columnar_manifest_at,
};

/// Unlink the columnar checkpoint file for `(database_id, tenant_id,
/// collection)` from every core's live generation. Returns stats; idempotent.
pub fn reclaim_columnar_checkpoints(
    data_dir: &Path,
    database_id: u64,
    tenant_id: u64,
    collection: &str,
) -> Result<ReclaimStats> {
    let root = data_dir.join("columnar-ckpt");
    let cores = match std::fs::read_dir(&root) {
        Ok(entries) => entries,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
            return Ok(ReclaimStats::default());
        }
        Err(source) => {
            return Err(ReclaimError::Io {
                operation: "read columnar checkpoint root",
                path: root,
                source,
            });
        }
    };

    let key = columnar_ckpt_key(database_id, tenant_id, collection);

    let mut stats = ReclaimStats::default();
    for core_entry in cores {
        let core_entry = core_entry.map_err(|source| ReclaimError::Io {
            operation: "read columnar checkpoint core entry",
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
        // while predecessor files remain reachable.
        let gen_dir = match read_columnar_manifest_at(&core_dir) {
            Ok(Some(manifest)) => columnar_ckpt_gen_dir(&core_dir, manifest.generation),
            Ok(None) => continue,
            Err(error) => {
                return Err(ReclaimError::Manifest {
                    engine: "columnar",
                    path: core_dir.join("MANIFEST"),
                    detail: error.to_string(),
                });
            }
        };
        reclaim_keyed_exact("columnar", &gen_dir, &key, &[], &mut stats)?;
    }
    Ok(stats)
}

#[cfg(test)]
#[path = "columnar_tests.rs"]
mod tests;
