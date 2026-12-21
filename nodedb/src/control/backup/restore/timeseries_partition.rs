// SPDX-License-Identifier: BUSL-1.1

//! Backed-up timeseries partitions: decode, and re-encode for install.
//!
//! A backup copies each partition's segment files as the source core wrote
//! them. A core writes plaintext segments unless a timeseries segment key is
//! installed on it, and then wraps every file in a `SEGT` envelope under that
//! key. The decode sniffs the partition's `schema.json`: an encrypted
//! partition reads with this server's WAL key, the key segment encryption
//! takes, and a plaintext one reads with none.
//!
//! A RESTORE never copies segment bytes across keys. An ended partition is
//! decoded to its columns and written again through the segment writer with
//! no key: plaintext in the destination's segment format. The install wraps
//! each file under the destination core's own segment key
//! (`CoreLoop::install_ts_ended_partition`), and the redo record that
//! carries the files is protected by the WAL's own encryption. The writer is
//! deterministic, so a partition re-encodes to the same files, and a second
//! RESTORE finds it installed.

use std::collections::HashMap;

use nodedb_types::timeseries::{PartitionMeta, SymbolDictionary};
use nodedb_wal::crypto::WalEncryptionKey;

use crate::Error;
use crate::engine::timeseries::columnar_memtable::{ColumnData, ColumnarFlushView, ColumnarSchema};
use crate::engine::timeseries::columnar_segment::encrypt::is_encrypted;
use crate::engine::timeseries::columnar_segment::{
    ColumnarSegmentReader, ColumnarSegmentWriter, symbol_file_name,
};
use crate::types::TsFlushedPartitionBlob;
use crate::wal::TimeseriesEndedPartitionRedo;

/// The files a partition directory holds that the install writes itself:
/// the meta, and the source core's replay stamp.
const INSTALL_WRITTEN: [&str; 2] = ["partition.meta", "replay.stamp"];

/// The file a partition's encryption is sniffed from.
const SCHEMA_FILE: &str = "schema.json";

/// The columns of one backed-up partition.
pub(super) struct BackedUpPartition {
    pub schema: ColumnarSchema,
    pub columns: Vec<ColumnData>,
    pub sym_dicts: HashMap<usize, SymbolDictionary>,
}

fn partition_error(collection: &str, part: &str, what: &str, e: impl std::fmt::Display) -> Error {
    Error::Storage {
        engine: "timeseries".into(),
        detail: format!("restore reissue: {what} of partition '{part}' of '{collection}': {e}"),
    }
}

/// Validate that a backed-up segment filename is a single normal component and
/// stays strictly inside `part_dir`.
fn validate_partition_file_path(
    collection: &str,
    part_dir_name: &str,
    part_dir: &std::path::Path,
    filename: &str,
) -> crate::Result<std::path::PathBuf> {
    let mut components = std::path::Path::new(filename).components();
    let single_normal = matches!(
        (components.next(), components.next()),
        (Some(std::path::Component::Normal(_)), None)
    );
    if !nodedb_types::is_plain_path_component(filename) || !single_normal {
        return Err(partition_error(
            collection,
            part_dir_name,
            "a segment file",
            format!("invalid partition filename {filename:?}"),
        ));
    }
    let dest = part_dir.join(filename);
    if dest.parent() != Some(part_dir) {
        return Err(partition_error(
            collection,
            part_dir_name,
            "a segment file",
            format!("partition filename {filename:?} escapes partition directory"),
        ));
    }
    Ok(dest)
}

/// The key `part` reads with: `key` when its files are encrypted, none when
/// they are plaintext.
///
/// `Err` when the partition holds no schema, or is encrypted and this server
/// has no key.
pub(super) fn segment_key<'k>(
    collection: &str,
    part: &TsFlushedPartitionBlob,
    key: Option<&'k WalEncryptionKey>,
) -> crate::Result<Option<&'k WalEncryptionKey>> {
    let Some((_, schema)) = part.files.iter().find(|(name, _)| name == SCHEMA_FILE) else {
        return Err(partition_error(
            collection,
            &part.dir_name,
            "the schema",
            "the backup holds no schema.json",
        ));
    };
    let encrypted = is_encrypted(schema)
        .map_err(|e| partition_error(collection, &part.dir_name, "the schema", e))?;
    match (encrypted, key) {
        (false, _) => Ok(None),
        (true, Some(key)) => Ok(Some(key)),
        (true, None) => Err(partition_error(
            collection,
            &part.dir_name,
            "the segment files",
            "they are encrypted and this server has no encryption key",
        )),
    }
}

/// Decode every column of the backed-up partition `part`.
pub(super) fn read_backed_up_partition(
    collection: &str,
    part: &TsFlushedPartitionBlob,
    key: Option<&WalEncryptionKey>,
) -> crate::Result<BackedUpPartition> {
    let kek = segment_key(collection, part, key)?;
    let tmp = tempfile::Builder::new()
        .prefix("nodedb-ts-reissue-")
        .tempdir()
        .map_err(Error::Io)?;
    let part_dir = tmp.path();
    let targets: Vec<(std::path::PathBuf, &[u8])> = part
        .files
        .iter()
        .map(|(filename, data)| {
            let dest =
                validate_partition_file_path(collection, &part.dir_name, part_dir, filename)?;
            Ok((dest, data.as_slice()))
        })
        .collect::<crate::Result<_>>()?;
    for (dest, data) in targets {
        std::fs::write(dest, data).map_err(Error::Io)?;
    }
    let schema = ColumnarSegmentReader::read_schema(part_dir, kek)
        .map_err(|e| partition_error(collection, &part.dir_name, "the schema", e))?;
    // A re-encoded partition carries no meta: the reader takes each codec
    // from the schema then.
    let columns = ColumnarSegmentReader::read_columns(part_dir, &schema.columns, kek)
        .map_err(|e| partition_error(collection, &part.dir_name, "the columns", e))?;
    let mut sym_dicts = HashMap::new();
    for (i, (name, ty)) in schema.columns.iter().enumerate() {
        let dict_file = symbol_file_name(name);
        if !ty.is_dictionary() || !part.files.iter().any(|(file, _)| *file == dict_file) {
            continue;
        }
        let dict = ColumnarSegmentReader::read_symbol_dict(part_dir, name, kek)
            .map_err(|e| partition_error(collection, &part.dir_name, "a symbol dictionary", e))?;
        sym_dicts.insert(i, dict);
    }
    Ok(BackedUpPartition {
        schema,
        columns,
        sym_dicts,
    })
}

/// The sub-record that installs the backed-up ended partition `part`, whose
/// meta is `meta`, into the collection stored as `stored`. The files are
/// `part` decoded with `key` and written again as plaintext through the
/// segment writer.
pub fn ended_partition_redo(
    collection: &str,
    stored: &str,
    part: &TsFlushedPartitionBlob,
    meta: PartitionMeta,
    key: Option<&WalEncryptionKey>,
) -> crate::Result<TimeseriesEndedPartitionRedo> {
    let decoded = read_backed_up_partition(collection, part, key)?;
    let out = tempfile::Builder::new()
        .prefix("nodedb-ts-reencode-")
        .tempdir()
        .map_err(Error::Io)?;
    let view = ColumnarFlushView {
        columns: &decoded.columns,
        schema: &decoded.schema,
        symbol_dicts: &decoded.sym_dicts,
        row_count: meta.row_count,
        min_ts: meta.min_ts,
        max_ts: meta.max_ts,
        max_system_ts: meta.max_system_ts,
    };
    const NAME: &str = "partition";
    let written = ColumnarSegmentWriter::new(out.path())
        .write_partition(NAME, &view, meta.interval_ms, 0, None)
        .map_err(|e| partition_error(collection, &part.dir_name, "the re-encode", e))?;
    let dir = out.path().join(NAME);
    let mut files = Vec::new();
    for entry in std::fs::read_dir(&dir).map_err(Error::Io)? {
        let entry = entry.map_err(Error::Io)?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if INSTALL_WRITTEN.contains(&name.as_str()) {
            continue;
        }
        files.push((name, std::fs::read(entry.path()).map_err(Error::Io)?));
    }
    files.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(TimeseriesEndedPartitionRedo {
        collection: stored.to_string(),
        meta: PartitionMeta {
            size_bytes: written.size_bytes,
            column_stats: written.column_stats,
            last_flushed_wal_lsn: 0,
            ..meta
        },
        files,
    })
}

#[cfg(test)]
#[path = "timeseries_partition_tests.rs"]
mod tests;
