// SPDX-License-Identifier: BUSL-1.1

//! The KV checkpoint load path: decode the published generation whole, install
//! its rows and index registrations, and record the replay floor it authorises.

use tracing::info;

use super::decoded::{DecodedKvCollection, DecodedKvGeneration};
use super::format::{KV_CKPT_FORMAT_VERSION, KvCheckpointFile};
use super::index_decode::decode_kv_indexes;
use super::index_restore::restore_collection_indexes;
use super::paths::{kv_ckpt_dir, kv_ckpt_gen_dir, kv_map_key};
use crate::data::executor::checkpoint_decode_error::CheckpointDecodeError;
use crate::data::executor::checkpoint_key::{is_keyed_checkpoint_path, read_keyed_checkpoint};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::snapshot::restore::database_id_from_qualified;

impl CoreLoop {
    /// Load the KV checkpoint from disk on startup, BEFORE WAL replay.
    ///
    /// Reads this core's own checkpoint directory only
    /// (`{data_dir}/kv-ckpt/core-{core_id}/`), so no core-ownership filter on the
    /// filename is needed — a core only ever sees its own collections.
    ///
    /// Rows are reinstalled by replaying them through `KvEngine::put`, and the
    /// index registrations are reinstalled with their exported content once the
    /// rows are back — see `index_restore.rs` for why that order is the only
    /// sound one. The manifest's replay stamp then becomes the replay floor:
    /// `replay_kv_wal` skips the records the stamp names and applies every
    /// other one.
    ///
    /// # Fail-stop on corruption
    ///
    /// KV has no redb store behind it, so a published checkpoint is the only
    /// non-WAL home of its rows once the WAL below its LSN has been truncated.
    /// A checkpoint that exists but cannot be read or decoded is therefore
    /// unrecoverable data loss: this returns `Err` in that case instead of
    /// skipping it, and the boot sequence refuses to bring the core up. An
    /// absent checkpoint directory is not an error — WAL replay reconstructs
    /// everything.
    pub fn load_kv_checkpoints(&mut self) -> crate::Result<()> {
        let ckpt_dir = kv_ckpt_dir(&self.data_dir, self.core_id);
        if !ckpt_dir.exists() {
            return Ok(());
        }
        let Some(manifest) = self.read_kv_manifest(&ckpt_dir)? else {
            return Ok(());
        };
        let gen_dir = kv_ckpt_gen_dir(&ckpt_dir, manifest.generation);

        // Decode the WHOLE generation before installing any of it. The manifest
        // promises a complete set at one LSN; installing a subset and claiming
        // that LSN would silently drop the collections that failed to decode,
        // and installing a subset WITHOUT the floor would double-apply every
        // delta record against the rows that did load. Either way the failure
        // must be all-or-nothing, and it must abort boot rather than restore
        // nothing silently — the WAL below this LSN may already be gone.
        let decoded = self.decode_kv_generation(&gen_dir)?;

        let collections = decoded.len();
        let mut rows = 0usize;
        let mut indexes = 0usize;
        for ((tenant_id, collection), state) in decoded {
            let restored = self.restore_kv_checkpoint_collection(tenant_id, &collection, &state)?;
            rows += restored.rows;
            indexes += restored.indexes;
        }

        // Claimed only once every row AND every registration is in: the floor
        // suppresses WAL records, so claiming it over a half-restored generation
        // would turn a recoverable read failure into permanent data loss.
        let replay_prefix = manifest.replay.prefix;
        self.floors.kv_durable_lsn = crate::types::Lsn::new(replay_prefix);
        let applied_ranges = manifest.replay.applied_above.len();
        self.floors.replay_floors.kv.set(manifest.replay);

        info!(
            core = self.core_id,
            generation = manifest.generation,
            collections,
            rows,
            indexes,
            replay_prefix,
            applied_ranges,
            "KV checkpoint restored"
        );
        Ok(())
    }

    /// Read and decode every collection file in a generation.
    ///
    /// `Err` if any file in the directory is unreadable, unparseable, or carries
    /// an unexpected format version — the caller then restores nothing.
    fn decode_kv_generation(
        &self,
        gen_dir: &std::path::Path,
    ) -> Result<DecodedKvGeneration, CheckpointDecodeError> {
        let entries =
            std::fs::read_dir(gen_dir).map_err(|source| CheckpointDecodeError::ScanDir {
                dir: gen_dir.to_path_buf(),
                source,
            })?;

        let mut decoded = DecodedKvGeneration::new();
        for entry in entries {
            let entry = entry.map_err(|source| CheckpointDecodeError::DirEntry { source })?;
            let path = entry.path();
            if !is_keyed_checkpoint_path(&path) {
                continue;
            }
            let (stored, bytes) = read_keyed_checkpoint(&path)?;
            let (tenant_id, collection) =
                kv_map_key(&stored).ok_or_else(|| CheckpointDecodeError::KeyShape {
                    path: path.clone(),
                    stored: stored.to_string(),
                    expected: "kv",
                })?;
            let file = zerompk::from_msgpack::<KvCheckpointFile>(&bytes).map_err(|source| {
                CheckpointDecodeError::MsgpackDecode {
                    path: path.clone(),
                    source,
                }
            })?;
            if file.format_version != KV_CKPT_FORMAT_VERSION {
                return Err(CheckpointDecodeError::FormatVersion {
                    path: path.clone(),
                    found: file.format_version,
                    expected: KV_CKPT_FORMAT_VERSION,
                });
            }
            // Rebuilding the registrations here, not at install time, is what
            // keeps the generation all-or-nothing: this is the last fallible
            // step, and every one of them must be behind the caller's decision
            // to install.
            let indexes = decode_kv_indexes(&file.indexes).map_err(|source| {
                CheckpointDecodeError::KvIndexes {
                    path: path.clone(),
                    source: Box::new(source),
                }
            })?;
            decoded.insert(
                (tenant_id, collection),
                DecodedKvCollection {
                    entries: file.entries,
                    history: file.history,
                    indexes,
                },
            );
        }
        Ok(decoded)
    }

    /// Install one decoded collection: its rows, then its index registrations.
    /// A row carrying surrogate `0` fails the load: every stored row is bound.
    fn restore_kv_checkpoint_collection(
        &mut self,
        tenant_id: u64,
        collection: &str,
        state: &DecodedKvCollection,
    ) -> crate::Result<RestoredCounts> {
        let now_ms = crate::engine::kv::current_ms();
        // `hash_to_collection` stores the db-qualified name, so the database id
        // is recoverable from the name itself — the same recovery the snapshot
        // restore path performs, reused so the rebuilt table key matches the one
        // live reads compute.
        let database_id = database_id_from_qualified(collection)?;

        // Rows first, while the collection still holds zero registrations: the
        // write path's zero-index fast path then leaves the indexes untouched,
        // so the exported index content installed below is the only content the
        // restored indexes get. Registering first and letting `put` derive the
        // content instead would not reproduce what was live — see
        // `index_restore.rs`.
        let mut restored = 0usize;
        for entry in &state.entries {
            // Absolute expiry installed verbatim. Deriving `ttl_ms = expire_at -
            // now_ms` and letting `put` recompute `now_ms + ttl_ms` would drift
            // the instant forward by the checkpoint-to-restart delay.
            //
            // A row whose TTL elapsed while the process was down is installed
            // too. Every read hides it from `now_ms` on, the expiry wheel
            // schedules it and reaps it at its next tick, and a read at a cut
            // before its expiry still sees it.
            //
            // The write path — not a raw table insert — because it carries the
            // surrogate through, so the restored row keeps its cross-engine
            // identity, and it stamps the row's recorded `sys_from`.
            self.kv_engine.restore_live_row(
                crate::engine::kv::KvPutParams {
                    database_id,
                    tenant_id,
                    collection,
                    key: &entry.key,
                    value: &entry.value,
                    // Unused by the absolute-expiry path; `expire_at_ms` is authoritative.
                    ttl_ms: 0,
                    now_ms,
                    surrogate: nodedb_types::Surrogate(entry.surrogate),
                },
                entry.expire_at_ms,
                entry.sys_from,
            )?;
            restored += 1;
        }
        for key_history in &state.history {
            self.kv_engine.restore_key_history(
                database_id,
                tenant_id,
                collection,
                &key_history.key,
                super::history_codec::restore_versions(key_history),
            )?;
        }

        restore_collection_indexes(
            &mut self.kv_engine,
            database_id,
            tenant_id,
            collection,
            &state.indexes,
        )?;

        Ok(RestoredCounts {
            rows: restored,
            indexes: state.indexes.fields.len()
                + state.indexes.composites.len()
                + state.indexes.sorted.len(),
        })
    }
}

/// What one collection's restore put back, for the load path's summary log.
struct RestoredCounts {
    rows: usize,
    indexes: usize,
}

#[cfg(test)]
#[path = "load_tests.rs"]
mod tests;
