// SPDX-License-Identifier: BUSL-1.1

//! Columnar segment writer.
//!
//! Every file here is a checkpoint-class write: the coordinated checkpoint
//! reports these partitions as the timeseries engine's durability and the WAL
//! segments below that LSN are then unlinked, so a correctly-named file full of
//! zeros after power loss is not a degraded segment — it is the only copy of
//! those rows, gone. All writes therefore route through
//! `nodedb_wal::segment::atomic_write_fsync` (data fsynced before the rename,
//! parent directory fsynced after it) rather than a bare `fs::write`.
//!
//! `partition.meta` is written LAST and is the commit point: the boot-side
//! registry load treats a partition directory without a readable meta as
//! nothing, so a crash part-way through leaves an unreferenced directory rather
//! than a partition missing columns.

use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};

use nodedb_types::timeseries::{PartitionMeta, PartitionState};
use nodedb_wal::crypto::WalEncryptionKey;

use super::super::columnar_memtable::{ColumnarFlushView, ColumnarSchema};
use super::codec::encode_column;
use super::encrypt::encrypt_file;
use super::error::SegmentError;
use super::file_names::{column_file_name, symbol_file_name};
use super::schema::schema_to_json;
use super::util::dir_size;

/// Writes drained columnar memtable data to a partition directory.
pub struct ColumnarSegmentWriter {
    base_dir: PathBuf,
}

/// Options for [`ColumnarSegmentWriter::write_partition_staged`].
#[derive(Debug, Clone, Copy)]
pub struct StagedPartitionOptions<'a> {
    /// Optional extra immutable file (e.g. `replay.stamp`) written alongside
    /// the column files before the single `fsync_directory(partition_dir)`.
    pub extra_file: Option<(&'a str, &'a [u8])>,
    /// When `true` (single-partition flush), writes `partition.meta` via
    /// `atomic_write_fsync` and fsyncs `base_dir`. When `false` (multi-bucket
    /// staging where `flush.commit` is the commit point), writes
    /// `partition.meta` directly and skips the redundant per-bucket
    /// `fsync_directory(base_dir)`.
    pub sync_parent_dir: bool,
}

impl Default for StagedPartitionOptions<'_> {
    fn default() -> Self {
        Self {
            extra_file: None,
            sync_parent_dir: true,
        }
    }
}

impl ColumnarSegmentWriter {
    pub fn new(base_dir: impl Into<PathBuf>) -> Self {
        Self {
            base_dir: base_dir.into(),
        }
    }

    /// Write a flush payload to a partition directory.
    ///
    /// Takes a BORROWED [`ColumnarFlushView`] rather than an owned drain result
    /// so the caller can land the segment before the rows leave the memtable.
    ///
    /// When `kek` is `Some`, every output file is wrapped in a `SEGT`
    /// AES-256-GCM envelope before being written to disk.
    pub fn write_partition(
        &self,
        partition_name: &str,
        view: &ColumnarFlushView<'_>,
        interval_ms: u64,
        flush_wal_lsn: u64,
        kek: Option<&WalEncryptionKey>,
    ) -> Result<PartitionMeta, SegmentError> {
        self.write_partition_staged(
            partition_name,
            view,
            interval_ms,
            flush_wal_lsn,
            kek,
            StagedPartitionOptions::default(),
        )
    }

    /// Write an immutable new partition directory with collapsed fsyncs:
    /// every non-meta file writes directly without `.tmp` + rename + per-file
    /// directory fsync, calls `sync_data()`, then fsyncs `partition_dir` once
    /// before writing `partition.meta` (#790).
    pub fn write_partition_staged(
        &self,
        partition_name: &str,
        view: &ColumnarFlushView<'_>,
        interval_ms: u64,
        flush_wal_lsn: u64,
        kek: Option<&WalEncryptionKey>,
        opts: StagedPartitionOptions<'_>,
    ) -> Result<PartitionMeta, SegmentError> {
        let partition_dir = self.base_dir.join(partition_name);
        std::fs::create_dir_all(&partition_dir)
            .map_err(|e| SegmentError::Io(format!("create dir: {e}")))?;

        let mut column_stats = HashMap::new();
        let mut resolved_codecs = Vec::with_capacity(view.schema.columns.len());
        let mut open_files: Vec<(String, std::fs::File)> =
            Vec::with_capacity(view.schema.columns.len() + 3);

        if let Some((extra_name, extra_bytes)) = opts.extra_file {
            open_files.push((
                extra_name.to_owned(),
                create_and_write(&partition_dir, extra_name, extra_bytes)?,
            ));
        }

        let mut file_owners: HashMap<String, &str> = HashMap::new();
        for (col_name, _) in &view.schema.columns {
            if let Some(other) = file_owners.insert(column_file_name(col_name), col_name.as_str())
                && other != col_name.as_str()
            {
                return Err(SegmentError::Io(format!(
                    "columns {other:?} and {col_name:?} map to one file name"
                )));
            }
        }
        for (i, (col_name, col_type)) in view.schema.columns.iter().enumerate() {
            let col_data = &view.columns[i];
            let requested_codec = view.schema.codec(i);

            let (encoded, resolved_codec, stats) =
                encode_column(col_data, *col_type, requested_codec)?;

            let file_bytes = maybe_encrypt(kek, &encoded)?;
            let col_file = column_file_name(col_name);
            let f = create_and_write(&partition_dir, &col_file, &file_bytes)?;
            open_files.push((col_file, f));

            if col_type.is_dictionary()
                && let Some(dict) = view.symbol_dicts.get(&i)
            {
                let dict_json = sonic_rs::to_vec(dict)
                    .map_err(|e| SegmentError::Io(format!("serialize dict: {e}")))?;
                let sym_bytes = maybe_encrypt(kek, &dict_json)?;
                let sym_file = symbol_file_name(col_name);
                let sf = create_and_write(&partition_dir, &sym_file, &sym_bytes)?;
                open_files.push((sym_file, sf));
            }

            column_stats.insert(col_name.clone(), stats);
            resolved_codecs.push(resolved_codec);
        }

        let schema_with_codecs = ColumnarSchema {
            columns: view.schema.columns.clone(),
            timestamp_idx: view.schema.timestamp_idx,
            codecs: resolved_codecs
                .iter()
                .map(|c| c.into_column_codec())
                .collect(),
        };
        let schema_json = sonic_rs::to_vec(&schema_to_json(&schema_with_codecs))
            .map_err(|e| SegmentError::Io(format!("serialize schema: {e}")))?;
        let schema_bytes = maybe_encrypt(kek, &schema_json)?;
        open_files.push((
            "schema.json".to_owned(),
            create_and_write(&partition_dir, "schema.json", &schema_bytes)?,
        ));

        let sparse_idx = super::super::sparse_index::SparseIndex::build(
            view.columns,
            view.schema,
            view.row_count,
            super::super::sparse_index::DEFAULT_BLOCK_SIZE,
        );
        let sparse_bytes = sparse_idx.to_bytes();
        let sparse_file_bytes = maybe_encrypt(kek, &sparse_bytes)?;
        open_files.push((
            "sparse_index.bin".to_owned(),
            create_and_write(&partition_dir, "sparse_index.bin", &sparse_file_bytes)?,
        ));

        // Sync every data file before writing `partition.meta`, then fsync
        // `partition_dir` once instead of once per file.
        for (name, file) in open_files {
            file.sync_data().map_err(|e| {
                SegmentError::Io(format!("sync {}: {e}", partition_dir.join(&name).display()))
            })?;
        }
        nodedb_wal::segment::fsync_directory(&partition_dir)
            .map_err(|e| SegmentError::Io(format!("fsync {}: {e}", partition_dir.display())))?;

        let size_bytes = dir_size(&partition_dir)?;

        let meta = PartitionMeta {
            min_ts: view.min_ts,
            max_ts: view.max_ts,
            row_count: view.row_count,
            size_bytes,
            schema_version: 1,
            state: PartitionState::Sealed,
            interval_ms,
            last_flushed_wal_lsn: flush_wal_lsn,
            column_stats,
            max_system_ts: view.max_system_ts,
            ended_at: None,
        };

        let meta_json = sonic_rs::to_vec(&meta)
            .map_err(|e| SegmentError::Io(format!("serialize meta: {e}")))?;
        let meta_bytes = maybe_encrypt(kek, &meta_json)?;
        if opts.sync_parent_dir {
            durable_write(&partition_dir, "partition.meta", &meta_bytes)?;
            nodedb_wal::segment::fsync_directory(&self.base_dir)
                .map_err(|e| SegmentError::Io(format!("fsync {}: {e}", self.base_dir.display())))?;
        } else {
            let f = create_and_write(&partition_dir, "partition.meta", &meta_bytes)?;
            f.sync_data().map_err(|e| {
                SegmentError::Io(format!(
                    "sync {}: {e}",
                    partition_dir.join("partition.meta").display()
                ))
            })?;
            nodedb_wal::segment::fsync_directory(&partition_dir)
                .map_err(|e| SegmentError::Io(format!("fsync {}: {e}", partition_dir.display())))?;
        }

        Ok(meta)
    }
}

/// Replace the `partition.meta` of the committed partition `partition_dir`
/// with `meta`, durably and in one atomic rename. Encrypted with `kek` when
/// one is installed, as the partition's own write encrypts it.
pub fn write_partition_meta(
    partition_dir: &Path,
    meta: &PartitionMeta,
    kek: Option<&WalEncryptionKey>,
) -> Result<(), SegmentError> {
    let meta_json =
        sonic_rs::to_vec(meta).map_err(|e| SegmentError::Io(format!("serialize meta: {e}")))?;
    let meta_bytes = maybe_encrypt(kek, &meta_json)?;
    durable_write(partition_dir, "partition.meta", &meta_bytes)
}

/// Write the segment file `name` inside `dir` durably: data fsynced before the
/// rename, parent directory fsynced after it.
///
/// Routed through the shared `nodedb_wal::segment::atomic_write_fsync` rather
/// than re-implemented, so the ordering cannot drift per call site. That helper
/// also rejects a column name that is not one plain path component.
fn create_and_write(dir: &Path, name: &str, bytes: &[u8]) -> Result<std::fs::File, SegmentError> {
    if !nodedb_types::is_plain_path_component(name) {
        return Err(SegmentError::Io(format!(
            "partition file name must be one plain component: {name:?}"
        )));
    }
    let path = dir.join(name);
    let mut file = std::fs::File::create(&path)
        .map_err(|e| SegmentError::Io(format!("create {}: {e}", path.display())))?;
    file.write_all(bytes)
        .map_err(|e| SegmentError::Io(format!("write {}: {e}", path.display())))?;
    Ok(file)
}

fn durable_write(dir: &Path, name: &str, bytes: &[u8]) -> Result<(), SegmentError> {
    nodedb_wal::segment::atomic_write_fsync(dir, name, bytes)
        .map_err(|e| SegmentError::Io(format!("write {}: {e}", dir.join(name).display())))
}

/// Encrypt `bytes` with `kek` if present, otherwise return as-is.
fn maybe_encrypt(kek: Option<&WalEncryptionKey>, bytes: &[u8]) -> Result<Vec<u8>, SegmentError> {
    match kek {
        Some(key) => encrypt_file(key, bytes),
        None => Ok(bytes.to_vec()),
    }
}

/// Ensure that encrypted-file detection is accessible from tests.
#[cfg(test)]
pub(super) fn file_is_encrypted(bytes: &[u8]) -> Result<bool, SegmentError> {
    super::encrypt::is_encrypted(bytes)
}

#[cfg(test)]
#[path = "writer_tests.rs"]
mod tests;
