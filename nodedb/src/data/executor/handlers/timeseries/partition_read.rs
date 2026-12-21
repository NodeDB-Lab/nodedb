// SPDX-License-Identifier: BUSL-1.1

//! Whole-partition column reads for the timeseries scan paths.
//!
//! The partition writer writes `schema.json` and one `.col` file per schema
//! column, so a schema or column that does not read is corruption. A `.sym`
//! file is written only for a symbol column that has a dictionary, so an
//! absent one is no dictionary, while a present one that does not read is
//! corruption. A time column that holds no time cells and columns of unequal
//! length are corruption too. Corruption refuses the read and files one
//! report here. No caller skips a partition or a column it cannot read.
//!
//! The paths that serve a query also charge a corrupt partition to the
//! quarantine registry ([`account_partition_read`]). Background merges and
//! rewrites do not: they serve nothing from the partition.

use std::cell::RefCell;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use nodedb_types::timeseries::SymbolDictionary;
use nodedb_wal::crypto::WalEncryptionKey;

use crate::bridge::envelope::Priority;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::io::IoMetrics;
use crate::data::io::uring_reader::UringReader;
use crate::engine::timeseries::columnar_memtable::{ColumnData, ColumnarSchema};
use crate::engine::timeseries::columnar_segment::{
    ColumnarSegmentReader, SegmentError, column_file_name, symbol_file_name,
};
use crate::storage::quarantine::{CollectionScope, QuarantineRegistry, SegmentKey};
use crate::types::{DatabaseId, TenantId};

/// Every column of one on-disk timeseries partition, read whole.
pub(in crate::data::executor) struct TsPartitionColumns {
    pub schema: ColumnarSchema,
    /// One entry per schema column, in schema order. Every entry is `Some`:
    /// the `Option` matches the partition-row emitters this feeds.
    pub columns: Vec<Option<ColumnData>>,
    /// Dictionary of each symbol column that has one, by column index.
    pub sym_dicts: HashMap<usize, SymbolDictionary>,
}

impl TsPartitionColumns {
    /// Append every column of `added` this partition predates. Each holds
    /// the column's backfill in every row of the partition.
    pub(in crate::data::executor) fn widen(
        &mut self,
        added: &[crate::engine::timeseries::schema_evolution::AddedTsColumn],
    ) -> crate::Result<()> {
        if added.is_empty() {
            return Ok(());
        }
        let rows = self
            .columns
            .get(self.schema.timestamp_idx)
            .and_then(Option::as_ref)
            .map_or(0, ColumnData::len);
        crate::engine::timeseries::schema_evolution::widen_partition(
            &mut self.schema,
            &mut self.columns,
            &mut self.sym_dicts,
            rows,
            added,
        )
    }
}

/// The corruption error for the partition at `part_dir`, with one report
/// filed. Every timeseries path that finds a listed partition unreadable
/// calls this at the site that finds it. `stage` names what failed and
/// `site` names the read path.
pub(crate) fn partition_corrupt(
    part_dir: &Path,
    stage: &'static str,
    site: &'static str,
    detail: impl std::fmt::Display,
) -> crate::Error {
    let err = crate::Error::SegmentCorrupted {
        detail: format!("timeseries partition {}: {detail}", part_dir.display()),
    };
    let partition = part_dir
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default();
    crate::diag::timeseries_partition_unreadable(&err, partition, stage, site);
    err
}

/// The error for a partition the registry lists and the disk lacks, or
/// `Ok` when its directory is present.
pub(crate) fn require_partition_dir(part_dir: &Path, site: &'static str) -> crate::Result<()> {
    if part_dir.is_dir() {
        return Ok(());
    }
    Err(partition_corrupt(
        part_dir,
        "directory",
        site,
        "the partition registry lists it, and its directory is missing",
    ))
}

/// Read the schema, every column, and every symbol dictionary of the
/// partition at `part_dir`. `site` names the read path in the report.
///
/// `Err` when the directory is missing: the caller reads only partitions
/// the registry lists.
///
/// `kek` is the core's timeseries segment key, the key every partition write
/// uses. `None` reads plaintext partitions.
pub(in crate::data::executor) fn read_ts_partition(
    part_dir: &Path,
    site: &'static str,
    kek: Option<&WalEncryptionKey>,
) -> crate::Result<TsPartitionColumns> {
    read_ts_partition_on_core(part_dir, site, kek, None)
}

/// The core's batched reader, and what a read charges to it.
#[derive(Clone, Copy)]
pub(in crate::data::executor) struct PartitionIo<'a> {
    pub reader: &'a RefCell<Option<UringReader>>,
    pub priority: Priority,
    pub metrics: &'a IoMetrics,
}

/// [`read_ts_partition`] with the column files batched through the core's
/// io_uring, as the aggregate path reads them. The schema, the meta, and the
/// symbol dictionaries stay single small reads, also as the aggregate path
/// reads them.
pub(in crate::data::executor) fn read_ts_partition_on_core(
    part_dir: &Path,
    site: &'static str,
    kek: Option<&WalEncryptionKey>,
    io: Option<PartitionIo<'_>>,
) -> crate::Result<TsPartitionColumns> {
    require_partition_dir(part_dir, site)?;
    let report =
        |stage: &'static str, err: SegmentError| partition_corrupt(part_dir, stage, site, err);
    let schema =
        ColumnarSegmentReader::read_schema(part_dir, kek).map_err(|e| report("schema", e))?;
    let columns = read_column_files(part_dir, &schema, kek, io).map_err(|e| report("column", e))?;
    if let Some(detail) = partition_shape_error(&schema, &columns) {
        return Err(partition_corrupt(part_dir, "column", site, detail));
    }
    let mut sym_dicts = HashMap::new();
    for (i, (name, ty)) in schema.columns.iter().enumerate() {
        if !ty.is_dictionary() || !part_dir.join(symbol_file_name(name)).exists() {
            continue;
        }
        let dict = ColumnarSegmentReader::read_symbol_dict(part_dir, name, kek)
            .map_err(|e| report("symbol_dict", e))?;
        sym_dicts.insert(i, dict);
    }
    Ok(TsPartitionColumns {
        schema,
        columns,
        sym_dicts,
    })
}

/// Read and decode every column file of `schema`. Files go through the core's
/// batched reader when one is free, else through fadvise and a plain read.
fn read_column_files(
    part_dir: &Path,
    schema: &ColumnarSchema,
    kek: Option<&WalEncryptionKey>,
    io: Option<PartitionIo<'_>>,
) -> Result<Vec<Option<ColumnData>>, SegmentError> {
    let read_alone =
        |name: &str, ty| ColumnarSegmentReader::read_column(part_dir, name, ty, kek).map(Some);
    let Some(buffers) = io.and_then(|io| batch_read_column_files(part_dir, schema, io)) else {
        let names: Vec<String> = schema.columns.iter().map(|(n, _)| n.clone()).collect();
        crate::data::io::fadvise::prefetch_partition_columns(part_dir, &names);
        return schema
            .columns
            .iter()
            .map(|(name, ty)| read_alone(name, *ty))
            .collect();
    };
    let meta = ColumnarSegmentReader::read_meta(part_dir, kek)?;
    schema
        .columns
        .iter()
        .enumerate()
        .map(|(i, (name, ty))| {
            // The batch returns an empty buffer for a file it did not read.
            // That file reads again on its own, so the error names why.
            let raw = buffers.get(i).map(Vec::as_slice).unwrap_or_default();
            if raw.is_empty() {
                return read_alone(name, *ty);
            }
            let codec = meta.column_stats.get(name).map(|stats| stats.codec);
            ColumnarSegmentReader::decode_column_from_bytes(part_dir, name, *ty, codec, raw, kek)
                .map(Some)
        })
        .collect()
}

/// The bytes of every column file, in schema order. `None` when the core has
/// no reader or it is in use.
fn batch_read_column_files(
    part_dir: &Path,
    schema: &ColumnarSchema,
    io: PartitionIo<'_>,
) -> Option<Vec<Vec<u8>>> {
    let mut slot = io.reader.try_borrow_mut().ok()?;
    let reader = slot.as_mut()?;
    let paths: Vec<std::path::PathBuf> = schema
        .columns
        .iter()
        .map(|(name, _)| part_dir.join(column_file_name(name)))
        .collect();
    let path_refs: Vec<&Path> = paths.iter().map(|p| p.as_path()).collect();
    Some(reader.read_files_with_priority(&path_refs, io.priority, io.metrics))
}

/// Why `columns` do not form a partition of `schema`. `None` when they do.
///
/// Every reader indexes the columns by a row of the time column, so one
/// shorter column panics a Data Plane core unless it is refused here. A schema
/// with no time column names a column that does not hold time cells.
fn partition_shape_error(
    schema: &ColumnarSchema,
    columns: &[Option<ColumnData>],
) -> Option<String> {
    let idx = schema.timestamp_idx;
    if !schema.columns.get(idx).is_some_and(|(_, ty)| ty.is_time()) {
        return Some(format!("schema column {idx} is not a time column"));
    }
    let row_count = columns.get(idx).and_then(Option::as_ref)?.len();
    schema
        .columns
        .iter()
        .zip(columns)
        .find_map(|((name, _), column)| {
            column
                .as_ref()
                .filter(|column| column.len() != row_count)
                .map(|column| {
                    format!(
                        "column '{name}' holds {} rows, the time column holds {row_count}",
                        column.len()
                    )
                })
        })
}

/// A collection's handle on the quarantine registry, for its partition reads.
pub(in crate::data::executor) struct PartitionQuarantine {
    registry: Arc<QuarantineRegistry>,
    scope: CollectionScope,
}

impl PartitionQuarantine {
    fn key_of(&self, part_dir: &Path) -> SegmentKey {
        SegmentKey::Timeseries {
            scope: self.scope.clone(),
            partition: part_dir
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or_default()
                .to_string(),
        }
    }
}

impl CoreLoop {
    /// The quarantine handle of `collection`. `None` when no registry is wired.
    pub(in crate::data::executor) fn ts_partition_quarantine(
        &self,
        database_id: DatabaseId,
        tid: TenantId,
        collection: &str,
    ) -> Option<PartitionQuarantine> {
        let registry = self.quarantine_registry.as_ref()?;
        Some(PartitionQuarantine {
            registry: Arc::clone(registry),
            scope: CollectionScope::new(database_id.as_u64(), tid.as_u64(), collection),
        })
    }

    /// Forget the quarantine records of the partitions `dir_names` of
    /// `collection`. The caller removed those directories or rewrote them.
    pub(in crate::data::executor) fn release_ts_partitions(
        &self,
        database_id: DatabaseId,
        tid: TenantId,
        collection: &str,
        dir_names: &[String],
    ) {
        let Some(registry) = &self.quarantine_registry else {
            return;
        };
        let scope = CollectionScope::new(database_id.as_u64(), tid.as_u64(), collection);
        for partition in dir_names {
            registry.release(&SegmentKey::Timeseries {
                scope: scope.clone(),
                partition: partition.clone(),
            });
        }
    }
}

/// Charge the outcome of a query's read of the partition at `part_dir` to the
/// quarantine registry.
///
/// A success clears pending strikes. The first corruption keeps its error.
/// The second consecutive one quarantines the partition, and its error names
/// the quarantine. Every other error passes through without a strike.
pub(in crate::data::executor) fn account_partition_read<T>(
    quarantine: Option<&PartitionQuarantine>,
    part_dir: &Path,
    read: crate::Result<T>,
) -> crate::Result<T> {
    let Some(quarantine) = quarantine else {
        return read;
    };
    let key = quarantine.key_of(part_dir);
    match read {
        Ok(value) => {
            quarantine.registry.record_success(&key);
            Ok(value)
        }
        Err(crate::Error::SegmentCorrupted { detail }) => {
            let detail = match quarantine.registry.record_failure(key, &detail) {
                Ok(()) => detail,
                Err(quarantined) => format!("{quarantined}: {detail}"),
            };
            Err(crate::Error::SegmentCorrupted { detail })
        }
        Err(other) => Err(other),
    }
}

#[cfg(test)]
#[path = "partition_read_tests.rs"]
mod tests;
