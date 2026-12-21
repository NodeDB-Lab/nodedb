// SPDX-License-Identifier: BUSL-1.1

//! The durable series catalog of a timeseries collection.
//!
//! ## Why it exists
//!
//! Ingest gives each series an id from the collection's series catalog: the
//! hash of its metric and tags, rehashed past any slot another key holds.
//! Every row stores that id (`_ts_series`), and the last-value cache keys on
//! it. The id a key gets depends on the keys registered before it, so a
//! restart that rebuilds the catalog from replayed rows alone can give a
//! key another id than its flushed rows store.
//!
//! ## Where it lives
//!
//! The collection directory carries `series.catalog`. Every flush writes it
//! before the partition's commit point, so the catalog on disk names the
//! series of every row a partition holds. Restart replay resolves the rows
//! still in the WAL against it in log order, so every key gets the id it
//! got before the restart. A truncate writes the catalog it leaves, and its
//! undo writes the catalog it restores.

use std::path::Path;

use nodedb_types::timeseries::{SeriesCatalog, SeriesKey};

/// File name of the durable catalog in a collection directory. It does not
/// start with `ts-`, so the partition scan and the orphan sweep pass over it.
pub(in crate::data::executor) const TS_SERIES_CATALOG_FILE: &str = "series.catalog";

/// Leading byte of an encoded catalog file.
const TS_SERIES_CATALOG_FORMAT_VERSION: u8 = 1;

/// One registration of the catalog.
#[derive(Debug, Clone, PartialEq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
#[msgpack(map)]
struct DurableSeries {
    id: u64,
    metric: String,
    tags: Vec<(String, String)>,
    rehash_attempt: u64,
}

fn catalog_error(path: &Path, action: &str, detail: &dyn std::fmt::Display) -> crate::Error {
    crate::Error::Storage {
        engine: "timeseries".to_string(),
        detail: format!(
            "series catalog: failed to {action} {}: {detail}",
            path.display()
        ),
    }
}

/// The bytes of a catalog file holding `catalog`, its records sorted by id
/// so equal catalogs encode to equal bytes. A tenant snapshot carries the
/// same bytes.
pub(in crate::data::executor) fn encode_ts_series_catalog(
    catalog: &SeriesCatalog,
) -> crate::Result<Vec<u8>> {
    let mut records: Vec<DurableSeries> = catalog
        .entries()
        .map(|(id, key, rehash_attempt)| DurableSeries {
            id,
            metric: key.metric.clone(),
            tags: key.tags.clone(),
            rehash_attempt,
        })
        .collect();
    records.sort_unstable_by_key(|record| record.id);
    let mut bytes = vec![TS_SERIES_CATALOG_FORMAT_VERSION];
    let body = zerompk::to_msgpack_vec(&records)
        .map_err(|e| catalog_error(Path::new(TS_SERIES_CATALOG_FILE), "encode", &e))?;
    bytes.extend_from_slice(&body);
    Ok(bytes)
}

/// Write `catalog` into the collection directory `dir` durably: data
/// fsynced before the rename, `dir` fsynced after it.
pub(in crate::data::executor) fn write_ts_series_catalog(
    dir: &Path,
    catalog: &SeriesCatalog,
) -> crate::Result<()> {
    let bytes = encode_ts_series_catalog(catalog)?;
    nodedb_wal::segment::atomic_write_fsync(dir, TS_SERIES_CATALOG_FILE, &bytes)
        .map_err(|e| catalog_error(&dir.join(TS_SERIES_CATALOG_FILE), "write", &e))
}

/// Read the catalog in the collection directory `dir`. A missing file names
/// no series. A file that is present but does not decode, or that gives one
/// id two keys, is an error: the ids it holds are the ids stored rows carry.
pub(in crate::data::executor) fn read_ts_series_catalog(
    dir: &Path,
) -> crate::Result<Option<SeriesCatalog>> {
    let path = dir.join(TS_SERIES_CATALOG_FILE);
    let bytes = match nodedb_wal::segment::read_checkpoint_dontneed(&path) {
        Ok(bytes) => bytes,
        Err(nodedb_wal::WalError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(None);
        }
        Err(e) => return Err(catalog_error(&path, "read", &e)),
    };
    decode_ts_series_catalog(&bytes, &path).map(Some)
}

/// Decode the bytes [`encode_ts_series_catalog`] wrote. `path` names the
/// source in an error. Bytes that do not decode, or that give one id two
/// keys, are an error.
pub(in crate::data::executor) fn decode_ts_series_catalog(
    bytes: &[u8],
    path: &Path,
) -> crate::Result<SeriesCatalog> {
    let Some((&version, body)) = bytes.split_first() else {
        return Err(catalog_error(path, "decode", &"the file is empty"));
    };
    if version != TS_SERIES_CATALOG_FORMAT_VERSION {
        return Err(catalog_error(
            path,
            "decode",
            &format!("format version {version}, expected {TS_SERIES_CATALOG_FORMAT_VERSION}"),
        ));
    }
    let records: Vec<DurableSeries> =
        zerompk::from_msgpack(body).map_err(|e| catalog_error(path, "decode", &e))?;
    let mut catalog = SeriesCatalog::new();
    for record in records {
        let key = SeriesKey::new(record.metric, record.tags);
        if !catalog.install(record.id, key, record.rehash_attempt) {
            return Err(catalog_error(
                path,
                "validate",
                &format!("series id {} names two keys", record.id),
            ));
        }
    }
    Ok(catalog)
}

impl crate::data::executor::core_loop::CoreLoop {
    /// Write the series catalog of `key` into its collection directory. A
    /// collection with no catalog writes an empty one.
    pub(in crate::data::executor) fn persist_ts_series_catalog(
        &self,
        key: &super::stamp::TsCollectionKey,
    ) -> crate::Result<()> {
        let dir = crate::data::executor::handlers::timeseries::paths::ts_collection_dir(
            &self.data_dir,
            key.0.as_u64(),
            key.1.as_u64(),
            &key.2,
        );
        if !dir.exists() {
            return Ok(());
        }
        let empty = SeriesCatalog::new();
        let catalog = self.ts_series_catalogs.get(key).unwrap_or(&empty);
        write_ts_series_catalog(&dir, catalog)
    }

    /// Install the catalog on disk for `key` under the one held in memory.
    /// A registration the memory catalog already gives its id to another key
    /// is an error: rows on disk carry the ids the file holds.
    pub(in crate::data::executor) fn load_ts_series_catalog(
        &mut self,
        key: &super::stamp::TsCollectionKey,
        dir: &Path,
    ) -> crate::Result<()> {
        let Some(stored) = read_ts_series_catalog(dir)? else {
            return Ok(());
        };
        let held = self.ts_series_catalogs.entry(key.clone()).or_default();
        for (id, series_key, attempt) in stored.entries() {
            if !held.install(id, series_key.clone(), attempt) {
                return Err(catalog_error(
                    &dir.join(TS_SERIES_CATALOG_FILE),
                    "install",
                    &format!("series id {id} names another key in memory"),
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "series_catalog_tests.rs"]
mod tests;
