// SPDX-License-Identifier: BUSL-1.1

//! Columnar segment reader.

use std::path::Path;

use nodedb_codec::{ColumnCodec, ColumnStatistics, ResolvedColumnCodec};
use nodedb_types::timeseries::{PartitionMeta, SymbolDictionary};
use nodedb_wal::crypto::WalEncryptionKey;

use super::super::columnar_memtable::{ColumnData, ColumnType, ColumnarSchema};
use super::super::sparse_index::DEFAULT_BLOCK_SIZE;
use super::codec::{cells, decode_column};
use super::encrypt::{decrypt_file, is_encrypted};
use super::error::SegmentError;
use super::file_names::{column_file_name, symbol_file_name};
use super::mmap::{BackingStore, ColumnMmap, advise_sequential};
use super::schema::{SchemaJson, schema_from_parsed};
use super::validity;

/// Reads columnar data from a partition directory.
pub struct ColumnarSegmentReader;

impl ColumnarSegmentReader {
    /// Read a partition's metadata.
    ///
    /// When `kek` is `Some` the file is expected to be encrypted (`SEGT`);
    /// a plaintext file with a KEK present returns `UnexpectedPlaintext`.
    /// An encrypted file without a KEK returns `MissingKek`.
    pub fn read_meta(
        partition_dir: &Path,
        kek: Option<&WalEncryptionKey>,
    ) -> Result<PartitionMeta, SegmentError> {
        let meta_path = partition_dir.join("partition.meta");
        let raw = std::fs::read(&meta_path)
            .map_err(|e| SegmentError::Io(format!("read {}: {e}", meta_path.display())))?;
        let plaintext = decrypt_segment_file(kek, &raw)?;
        sonic_rs::from_slice(&plaintext).map_err(|e| SegmentError::Io(format!("parse meta: {e}")))
    }

    /// The codec the partition meta records for `col_name`.
    ///
    /// The writer records a codec for every column it writes. A meta that
    /// does not read, or that names no codec for the column, is an error.
    fn stored_codec(
        partition_dir: &Path,
        col_name: &str,
        kek: Option<&WalEncryptionKey>,
    ) -> Result<ResolvedColumnCodec, SegmentError> {
        Self::read_meta(partition_dir, kek)?
            .column_stats
            .get(col_name)
            .map(|stats| stats.codec)
            .ok_or_else(|| {
                SegmentError::Corrupt(format!(
                    "partition {} meta records no codec for column '{col_name}'",
                    partition_dir.display()
                ))
            })
    }

    /// Read the schema from a partition directory.
    pub fn read_schema(
        partition_dir: &Path,
        kek: Option<&WalEncryptionKey>,
    ) -> Result<ColumnarSchema, SegmentError> {
        let schema_path = partition_dir.join("schema.json");
        let raw = std::fs::read(&schema_path)
            .map_err(|e| SegmentError::Io(format!("read {}: {e}", schema_path.display())))?;
        let plaintext = decrypt_segment_file(kek, &raw)?;
        let json: SchemaJson = sonic_rs::from_slice(&plaintext)
            .map_err(|e| SegmentError::Io(format!("parse schema: {e}")))?;
        schema_from_parsed(&json)
    }

    /// Read a single column from a partition directory, using the codec
    /// stored in schema metadata.
    pub fn read_column(
        partition_dir: &Path,
        col_name: &str,
        col_type: ColumnType,
        kek: Option<&WalEncryptionKey>,
    ) -> Result<ColumnData, SegmentError> {
        Self::read_column_with_codec(partition_dir, col_name, col_type, None, kek)
    }

    /// Read a single column with an explicit codec override.
    pub fn read_column_with_codec(
        partition_dir: &Path,
        col_name: &str,
        col_type: ColumnType,
        codec: Option<ResolvedColumnCodec>,
        kek: Option<&WalEncryptionKey>,
    ) -> Result<ColumnData, SegmentError> {
        let col_path = partition_dir.join(column_file_name(col_name));
        let raw = std::fs::read(&col_path)
            .map_err(|e| SegmentError::Io(format!("read {}: {e}", col_path.display())))?;
        let data = decrypt_segment_file(kek, &raw)?;

        let codec = match codec {
            Some(codec) => codec,
            None => Self::stored_codec(partition_dir, col_name, kek)?,
        };

        decode_column(&data, col_type, codec)
    }

    /// Decode a column from the bytes of its file, read by the caller. An
    /// encrypted file decrypts here with `kek`, as [`Self::read_column`] does.
    pub fn decode_column_from_bytes(
        partition_dir: &Path,
        col_name: &str,
        col_type: ColumnType,
        codec: Option<ResolvedColumnCodec>,
        raw_bytes: &[u8],
        kek: Option<&WalEncryptionKey>,
    ) -> Result<ColumnData, SegmentError> {
        let codec = match codec {
            Some(codec) => codec,
            None => Self::stored_codec(partition_dir, col_name, kek)?,
        };
        let data = decrypt_segment_file(kek, raw_bytes)?;
        decode_column(&data, col_type, codec)
    }

    /// Read the symbol dictionary for a tag column.
    pub fn read_symbol_dict(
        partition_dir: &Path,
        col_name: &str,
        kek: Option<&WalEncryptionKey>,
    ) -> Result<SymbolDictionary, SegmentError> {
        let sym_path = partition_dir.join(symbol_file_name(col_name));
        let raw = std::fs::read(&sym_path)
            .map_err(|e| SegmentError::Io(format!("read {}: {e}", sym_path.display())))?;
        let plaintext = decrypt_segment_file(kek, &raw)?;
        sonic_rs::from_slice(&plaintext)
            .map_err(|e| SegmentError::Io(format!("parse symbol dict: {e}")))
    }

    /// Read specific columns by name (projection pushdown).
    ///
    /// Each column decodes with the codec the meta's column stats record,
    /// else the codec `schema.json` records for it in the same writer pass.
    /// A re-encoded backup partition carries no meta. A column neither file
    /// names a codec for is an error. A file that exists and does not read is
    /// an error too: the other file's codec never stands in for a corrupt one.
    pub fn read_columns(
        partition_dir: &Path,
        requested: &[(String, ColumnType)],
        kek: Option<&WalEncryptionKey>,
    ) -> Result<Vec<ColumnData>, SegmentError> {
        let meta = read_if_present(partition_dir, "partition.meta", || {
            Self::read_meta(partition_dir, kek)
        })?;
        let schema = read_if_present(partition_dir, "schema.json", || {
            Self::read_schema(partition_dir, kek)
        })?;
        let mut result = Vec::with_capacity(requested.len());
        for (name, ty) in requested {
            let codec = meta
                .as_ref()
                .and_then(|m| m.column_stats.get(name).map(|s| s.codec))
                .or_else(|| {
                    let schema = schema.as_ref()?;
                    let index = schema
                        .columns
                        .iter()
                        .position(|(column, _)| column == name)?;
                    schema.codec(index).try_resolve().ok()
                });
            result.push(Self::read_column_with_codec(
                partition_dir,
                name,
                *ty,
                codec,
                kek,
            )?);
        }
        // Columns of one partition hold one row count. A caller indexes every
        // column by a row of the first, so another length is refused here.
        if let Some(first) = result.first()
            && let Some(pos) = result.iter().position(|column| column.len() != first.len())
        {
            return Err(SegmentError::Corrupt(format!(
                "partition {} column '{}' holds {} rows, column '{}' holds {}",
                partition_dir.display(),
                requested[pos].0,
                result[pos].len(),
                requested[0].0,
                first.len()
            )));
        }
        Ok(result)
    }

    /// Read raw compressed bytes of a column without decoding.
    ///
    /// When the file is encrypted the returned bytes are the plaintext
    /// compressed data (not the on-disk ciphertext).
    pub fn read_column_raw(
        partition_dir: &Path,
        col_name: &str,
        kek: Option<&WalEncryptionKey>,
    ) -> Result<Vec<u8>, SegmentError> {
        let col_path = partition_dir.join(column_file_name(col_name));
        let raw = std::fs::read(&col_path)
            .map_err(|e| SegmentError::Io(format!("read {}: {e}", col_path.display())))?;
        decrypt_segment_file(kek, &raw)
    }

    /// Decode specific FastLanes blocks from a column, with the NULL flags of
    /// their rows. A FastLanes block and a sparse index block hold the same
    /// [`DEFAULT_BLOCK_SIZE`] rows.
    pub fn read_column_blocks(
        partition_dir: &Path,
        col_name: &str,
        col_type: ColumnType,
        codec: Option<ResolvedColumnCodec>,
        block_indices: &[usize],
        kek: Option<&WalEncryptionKey>,
    ) -> Result<(ColumnData, Vec<(usize, usize)>), SegmentError> {
        let raw = Self::read_column_raw(partition_dir, col_name, kek)?;
        let codec = match codec {
            Some(codec) => codec,
            None => Self::stored_codec(partition_dir, col_name, kek)?,
        };

        // Fixed-width decimal, UUID and boolean cells are not integer
        // blocks under any codec: they always decode whole.
        let is_fastlanes = matches!(codec, ResolvedColumnCodec::FastLanesLz4)
            && !matches!(
                col_type,
                ColumnType::Decimal(_) | ColumnType::Uuid | ColumnType::Bool
            );

        if !is_fastlanes || block_indices.is_empty() {
            let data = decode_column(&raw, col_type, codec)?;
            let total = data.len();
            return Ok((data, vec![(0, total)]));
        }

        // A number or time file carries its NULL flags in front of its blocks.
        let (flags, body) = if col_type.is_dictionary() {
            (None, raw.as_slice())
        } else {
            let (flags, body) = validity::split(&raw)?;
            (Some(flags), body)
        };
        let fastlanes_bytes = nodedb_codec::decode_bytes_pipeline(body, ColumnCodec::Lz4)
            .map_err(|e| SegmentError::Io(format!("lz4 decode: {e}")))?;

        let mut all_values = Vec::new();
        let mut valid: Option<Vec<bool>> = None;
        let mut ranges = Vec::new();
        let mut iter = nodedb_codec::fastlanes::BlockIterator::new(&fastlanes_bytes)
            .map_err(|e| SegmentError::Io(format!("block iter: {e}")))?;

        let mut current_block = 0;
        let mut bi_pos = 0;

        while bi_pos < block_indices.len() {
            let target = block_indices[bi_pos];

            while current_block < target {
                iter.skip_block()
                    .map_err(|e| SegmentError::Io(format!("block skip: {e}")))?;
                current_block += 1;
            }

            if current_block != target {
                break;
            }

            let start = all_values.len();
            match iter.next() {
                Some(Ok(block_vals)) => {
                    all_values.extend(block_vals);
                }
                Some(Err(e)) => {
                    return Err(SegmentError::Io(format!("block decode: {e}")));
                }
                None => break,
            }
            let first_row = target * DEFAULT_BLOCK_SIZE;
            let rows = first_row..first_row + (all_values.len() - start);
            if let Some(block_flags) = flags.as_ref().map(|f| f.flags(rows)).transpose()?.flatten()
            {
                valid.get_or_insert_default().extend(block_flags);
            }
            ranges.push((start, all_values.len()));
            current_block += 1;
            bi_pos += 1;
        }

        let data = match col_type {
            ColumnType::Timestamp(_) => ColumnData::Timestamp(cells(all_values, valid)?),
            ColumnType::Int64 => ColumnData::Int64(cells(all_values, valid)?),
            ColumnType::Float64 => {
                let f64_vals: Vec<f64> = all_values
                    .iter()
                    .map(|&v| f64::from_bits(v as u64))
                    .collect();
                ColumnData::Float64(cells(f64_vals, valid)?)
            }
            ColumnType::Symbol | ColumnType::Text => {
                let u32_vals: Vec<u32> = all_values.iter().map(|&v| v as u32).collect();
                ColumnData::Symbol(u32_vals)
            }
            ColumnType::Decimal(_) | ColumnType::Uuid | ColumnType::Bool => {
                return Err(SegmentError::Corrupt(format!(
                    "column '{col_name}' of type {col_type:?} has no integer blocks"
                )));
            }
        };

        Ok((data, ranges))
    }

    /// Memory-map a column file for zero-copy SIMD access.
    ///
    /// For plaintext partitions, the file is mmap'd directly (zero-copy).
    /// For encrypted partitions (`kek` is `Some`), the file is read into an
    /// owned buffer and decrypted — mmap zero-copy is not possible for
    /// encrypted on-disk blobs. The returned [`ColumnMmap`] is transparent to
    /// callers; both backing stores implement `Deref<Target = [u8]>`.
    pub fn mmap_column(
        partition_dir: &Path,
        col_name: &str,
        kek: Option<&WalEncryptionKey>,
    ) -> Result<ColumnMmap, SegmentError> {
        let col_path = partition_dir.join(column_file_name(col_name));
        match kek {
            None => {
                let file = std::fs::File::open(&col_path)
                    .map_err(|e| SegmentError::Io(format!("open {}: {e}", col_path.display())))?;
                // SAFETY: Sealed partitions are immutable once written.
                let mmap = unsafe {
                    memmap2::MmapOptions::new().map(&file).map_err(|e| {
                        SegmentError::Io(format!("mmap {}: {e}", col_path.display()))
                    })?
                };
                advise_sequential(&mmap, &col_path);
                Ok(ColumnMmap {
                    backing: BackingStore::Mmap { mmap, file },
                    path: col_path,
                })
            }
            Some(key) => {
                let raw = std::fs::read(&col_path)
                    .map_err(|e| SegmentError::Io(format!("read {}: {e}", col_path.display())))?;
                let plaintext = decrypt_segment_file(Some(key), &raw)?;
                Ok(ColumnMmap {
                    backing: BackingStore::Decrypted(plaintext),
                    path: col_path,
                })
            }
        }
    }

    /// Parse raw little-endian bytes as owned i64 values.
    ///
    /// Returning owned values is portable across mmap and decrypted `Vec<u8>`
    /// backing stores, neither of which guarantees i64 alignment.
    pub fn mmap_as_i64(bytes: &[u8]) -> Result<Vec<i64>, SegmentError> {
        let (chunks, remainder) = bytes.as_chunks::<8>();
        if !remainder.is_empty() {
            return Err(SegmentError::Corrupt(
                "i64 byte length is not a multiple of 8".into(),
            ));
        }
        Ok(chunks
            .iter()
            .map(|chunk| i64::from_le_bytes(*chunk))
            .collect())
    }

    /// Parse raw little-endian bytes as owned u32 values.
    ///
    /// Returning owned values is portable across mmap and decrypted `Vec<u8>`
    /// backing stores, neither of which guarantees u32 alignment.
    pub fn mmap_as_u32(bytes: &[u8]) -> Result<Vec<u32>, SegmentError> {
        let (chunks, remainder) = bytes.as_chunks::<4>();
        if !remainder.is_empty() {
            return Err(SegmentError::Corrupt(
                "u32 byte length is not a multiple of 4".into(),
            ));
        }
        Ok(chunks
            .iter()
            .map(|chunk| u32::from_le_bytes(*chunk))
            .collect())
    }

    /// Read the sparse primary index for a partition. The writer writes one
    /// for every partition, so a missing file is an error.
    pub fn read_sparse_index(
        partition_dir: &Path,
        kek: Option<&WalEncryptionKey>,
    ) -> Result<super::super::sparse_index::SparseIndex, SegmentError> {
        let idx_path = partition_dir.join("sparse_index.bin");
        let raw = std::fs::read(&idx_path)
            .map_err(|e| SegmentError::Io(format!("read {}: {e}", idx_path.display())))?;
        let data = decrypt_segment_file(kek, &raw)?;
        super::super::sparse_index::SparseIndex::from_bytes(&data)
            .map_err(|e| SegmentError::Corrupt(format!("sparse index: {e}")))
    }

    /// Get the row count from partition metadata without reading any column data.
    pub fn metadata_row_count(
        partition_dir: &Path,
        kek: Option<&WalEncryptionKey>,
    ) -> Result<u64, SegmentError> {
        let meta = Self::read_meta(partition_dir, kek)?;
        Ok(meta.row_count)
    }

    /// Get the timestamp range from partition metadata.
    pub fn metadata_ts_range(
        partition_dir: &Path,
        kek: Option<&WalEncryptionKey>,
    ) -> Result<(i64, i64), SegmentError> {
        let meta = Self::read_meta(partition_dir, kek)?;
        Ok((meta.min_ts, meta.max_ts))
    }

    /// Get per-column statistics from partition metadata.
    pub fn metadata_column_stats(
        partition_dir: &Path,
        col_name: &str,
        kek: Option<&WalEncryptionKey>,
    ) -> Result<Option<ColumnStatistics>, SegmentError> {
        let meta = Self::read_meta(partition_dir, kek)?;
        Ok(meta.column_stats.get(col_name).cloned())
    }

    /// Check if a partition could contain rows matching a predicate.
    pub fn metadata_might_match(
        partition_dir: &Path,
        col_name: &str,
        predicate: &super::super::sparse_index::BlockPredicate,
        kek: Option<&WalEncryptionKey>,
    ) -> Result<bool, SegmentError> {
        let meta = Self::read_meta(partition_dir, kek)?;
        match meta.column_stats.get(col_name) {
            // Every cell is NULL: no comparison is true.
            Some(stats) if stats.count == 0 => Ok(false),
            Some(stats) => {
                let block_stats = super::super::sparse_index::BlockColumnStats {
                    min: stats.min.unwrap_or(f64::NEG_INFINITY),
                    max: stats.max.unwrap_or(f64::INFINITY),
                };
                Ok(predicate.might_match(&block_stats))
            }
            None => Ok(true),
        }
    }
}

/// `read`'s result when `file` exists in `partition_dir`, `None` when it does
/// not.
fn read_if_present<T>(
    partition_dir: &Path,
    file: &str,
    read: impl FnOnce() -> Result<T, SegmentError>,
) -> Result<Option<T>, SegmentError> {
    let path = partition_dir.join(file);
    let present = path
        .try_exists()
        .map_err(|e| SegmentError::Io(format!("stat {}: {e}", path.display())))?;
    if present { read().map(Some) } else { Ok(None) }
}

/// Sniff + conditionally decrypt a raw file buffer.
///
/// - `kek = None`, file is plaintext → return as-is.
/// - `kek = None`, file is encrypted (`SEGT`) → `MissingKek`.
/// - `kek = Some`, file is encrypted → decrypt and return.
/// - `kek = Some`, file is plaintext → `UnexpectedPlaintext`.
pub(super) fn decrypt_segment_file(
    kek: Option<&WalEncryptionKey>,
    raw: &[u8],
) -> Result<Vec<u8>, SegmentError> {
    let encrypted = is_encrypted(raw)?;
    match (kek, encrypted) {
        (None, false) => Ok(raw.to_vec()),
        (None, true) => Err(SegmentError::MissingKek),
        (Some(key), true) => decrypt_file(key, raw),
        (Some(_), false) => Err(SegmentError::UnexpectedPlaintext),
    }
}

#[cfg(test)]
#[path = "reader_tests.rs"]
mod tests;
