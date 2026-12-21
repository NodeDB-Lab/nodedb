// SPDX-License-Identifier: BUSL-1.1

//! Bitemporal stamping helpers for `CoreLoop`.
//!
//! Every bitemporal document version is keyed by a system-time ordinal from
//! the clock graph edges stamp from (`CoreLoop::hlc`). Documents and edges
//! share one system-time domain, so one ordinal cut splits both alike. A
//! read compares against the plan scope's ordinal
//! (`SystemTimeScope::as_of_ordinal`): the statement's pinned cut, or the
//! last ordinal of an unpinned millisecond. `_ts_system` renders
//! `nodedb_types::ordinal_to_ms(ordinal)`.
//!
//! A bitemporal columnar row stores the same ordinal in its `_ts_system`
//! column, so one cut splits columnar versions as it splits documents and
//! edges. Every read renders the column as `ordinal_to_ms(ordinal)`.
//!
//! A write that applies a replicated data-group entry stamps the ordinal the
//! entry's leader assigned (`ApplyScope::replicated_ordinal`), so every
//! replica writes the same version keys.
//!
//! Every bitemporal write, document, columnar, or resolve, stamps by one
//! rule ([`KeyStamps`]). A row starts from its base ordinal: the Calvin
//! transaction's ordinal, else the replicated entry's or the carried one,
//! else a fresh ordinal of the shared clock. The row then takes one above
//! the newest version each key it touches holds, when that version sits at
//! or above the base. A key an earlier row of the same statement stamped
//! holds that stamp. Any other key holds its newest stored version. So every
//! version of a key sorts after the versions before it. The stamp folds into
//! the shared clock. The raise reads only the replicated log and the stored
//! rows, so the live write, every replay, and every replica stamp alike.
//!
//! A Calvin transaction stamps one ordinal, and a raise splits it across
//! stamps only on a key that already holds a version at or above that
//! ordinal. Every node computes the same stamps, and a historical read waits
//! for its cut marker, which installs every Calvin transaction sequenced
//! before it (`control::read_cut::wait`). So every node reads the same
//! versions at one cut. At a cut at or above the transaction's highest stamp
//! the transaction reads whole. At a cut below a raised stamp the raised key
//! reads its newest version at or below the cut, the version before the
//! transaction's, and per-key order holds.

use std::collections::HashMap;
use std::hash::Hash;

use nodedb_types::StorageKey;

use crate::types::TenantId;

use super::CoreLoop;

impl CoreLoop {
    /// Is this collection configured for bitemporal (versioned) storage?
    /// Collections flagged `bitemporal: true` on registration route every
    /// write to the versioned redb table and every read via the Ceiling
    /// resolver, enabling `FOR SYSTEM_TIME AS OF` / `FOR VALID_TIME`
    /// queries. A pinned record's validate reads the pinned flag.
    #[inline]
    pub(in crate::data::executor) fn is_bitemporal(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> bool {
        self.judged_doc_config_of(
            crate::types::DatabaseId::new(database_id),
            TenantId::new(tid),
            collection,
        )
        .is_some_and(|c| c.bitemporal)
    }

    /// [`Self::is_bitemporal`] for a row body: the flag of the install
    /// config the body derives under. `Err` when a pin does not decode.
    pub(in crate::data::executor) fn install_is_bitemporal(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> crate::Result<bool> {
        let config = self.install_doc_config_of(
            crate::types::DatabaseId::new(database_id),
            TenantId::new(tid),
            collection,
        )?;
        Ok(config.is_some_and(|config| config.bitemporal))
    }

    /// The system-time ordinal a bitemporal document write stamps.
    ///
    /// Inside a Calvin stage or resolve it is the transaction's ordinal,
    /// which every participant and replica derives from the epoch instant
    /// and position. A write that applies a replicated data-group entry
    /// takes the ordinal the entry's leader assigned. Elsewhere it is a
    /// fresh ordinal of the shared clock, strictly above every ordinal the
    /// clock handed out or folded in. An install or replay stamps the
    /// ordinal its record carries instead. An edge write stamps from the
    /// same sources.
    #[inline]
    pub(in crate::data::executor) fn bitemporal_ordinal(&self) -> i64 {
        match (
            self.apply_scope.calvin_txn_ordinal,
            self.apply_scope.replicated_ordinal,
        ) {
            (Some(ordinal), _) | (None, Some(ordinal)) => ordinal,
            (None, None) => self.hlc.next_ordinal(),
        }
    }

    /// The system-time ordinal the version of row `key` a bitemporal
    /// document write stamps: [`Self::bitemporal_ordinal`], raised one above
    /// the row's newest stored version when that version sits at or above
    /// it ([`KeyStamps`]).
    pub(in crate::data::executor) fn row_version_ordinal(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        key: &StorageKey,
    ) -> crate::Result<i64> {
        self.rows_version_ordinal(database_id, tid, collection, std::slice::from_ref(key))
    }

    /// Select a fresh row ordinal above committed and pending versions in its writer.
    pub(in crate::data::executor) fn row_version_ordinal_in_txn(
        &self,
        txn: &redb::WriteTransaction,
        database_id: u64,
        tid: u64,
        collection: &str,
        key: &StorageKey,
    ) -> crate::Result<i64> {
        let base = self.bitemporal_ordinal();
        let newest =
            self.sparse
                .versioned_latest_sys_from_in_txn(txn, database_id, tid, collection, key)?;
        let ordinal = match newest {
            Some(newest) if newest >= base => newest.checked_add(1).ok_or_else(|| {
                crate::Error::NumericValueOutOfRange {
                    detail: format!(
                        "document version ordinal for '{collection}' cannot advance beyond {newest}"
                    ),
                }
            })?,
            _ => base,
        };
        self.observe_bitemporal_ordinal(ordinal);
        Ok(ordinal)
    }

    /// The one system-time ordinal every version a bitemporal document
    /// statement writes to `keys` stamps: [`Self::bitemporal_ordinal`] (the
    /// Calvin transaction's, the replicated entry's, or a fresh one), raised
    /// one above the newest stored version of any of `keys` ([`KeyStamps`]).
    /// The statement writes each key once and keeps one system time for all
    /// its rows. The ordinal folds into the shared clock.
    ///
    /// `Err` when a stored version does not read.
    pub(in crate::data::executor) fn rows_version_ordinal(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        keys: &[StorageKey],
    ) -> crate::Result<i64> {
        self.raised_rows_ordinal(
            self.bitemporal_ordinal(),
            database_id,
            tid,
            collection,
            keys,
        )
    }

    /// [`Self::rows_version_ordinal`] from a `base` the statement already
    /// took. Returns `base` when no key holds a version at or above it.
    ///
    /// `Err` when a stored version does not read.
    pub(in crate::data::executor) fn raised_rows_ordinal(
        &self,
        base: i64,
        database_id: u64,
        tid: u64,
        collection: &str,
        keys: &[StorageKey],
    ) -> crate::Result<i64> {
        let ordinal = KeyStamps::default().stamp_row(base, keys.to_vec(), |key| {
            self.sparse
                .versioned_latest_sys_from(database_id, tid, collection, key)
        })?;
        self.observe_bitemporal_ordinal(ordinal);
        Ok(ordinal)
    }

    /// Fold the system-time ordinal a committed or replayed record carries
    /// into the shared clock. A later local write then stamps above it.
    #[inline]
    pub(in crate::data::executor) fn observe_bitemporal_ordinal(&self, ordinal: i64) {
        self.hlc.update_from_remote(ordinal);
    }

    /// The `_ts_system` ordinal row `row` of a bitemporal columnar insert
    /// stamps.
    ///
    /// Inside a Calvin stage or resolve it is the transaction's ordinal.
    /// Otherwise an insert whose plan or WAL record carries `system_from`
    /// stamps `system_from + row`, folded into the shared clock, so the live
    /// insert and every replay of its record stamp the same ordinal and a
    /// later write stamps above it. An insert with no carried stamp takes a
    /// fresh ordinal of the shared clock.
    pub(in crate::data::executor) fn columnar_system_ordinal(
        &self,
        system_from: Option<i64>,
        row: usize,
    ) -> i64 {
        if let Some(ordinal) = self.apply_scope.calvin_txn_ordinal {
            return ordinal;
        }
        match system_from {
            Some(first) => {
                let ordinal = carried_row_ordinal(first, row);
                self.observe_bitemporal_ordinal(ordinal);
                ordinal
            }
            None => self.hlc.next_ordinal(),
        }
    }
}

impl CoreLoop {
    /// Fold the `_ts_system` ordinal a stored columnar row carries into the
    /// shared clock, so a write after an install or a restore stamps above
    /// it. A row of a schema with no `_ts_system` column folds nothing.
    pub(in crate::data::executor) fn observe_columnar_row_ordinal(
        &self,
        schema: &nodedb_types::columnar::ColumnarSchema,
        row: &[nodedb_types::Value],
    ) {
        if let Some(idx) = schema.ts_system_idx()
            && let Some(nodedb_types::Value::Integer(ordinal)) = row.get(idx)
        {
            self.observe_bitemporal_ordinal(*ordinal);
        }
    }
}

/// The ordinal row `row` of an insert stamped from `first` carries.
pub(in crate::data::executor) fn carried_row_ordinal(first: i64, row: usize) -> i64 {
    first.saturating_add(i64::try_from(row).unwrap_or(i64::MAX))
}

/// `ordinal`, or one above `newest` when `newest` sits at or above
/// `ordinal`: the stamp of a version that sorts after the newest stored
/// version of its row.
pub(in crate::data::executor) fn raised_above(ordinal: i64, newest: Option<i64>) -> i64 {
    match newest {
        Some(newest) if newest >= ordinal => newest.saturating_add(1),
        _ => ordinal,
    }
}

/// The newest stamp each key of one bitemporal statement took: the one
/// raise rule every document, columnar, and resolve write stamps by (see
/// the module doc).
pub(in crate::data::executor) struct KeyStamps<K = Vec<u8>> {
    newest: HashMap<K, i64>,
}

impl<K> Default for KeyStamps<K> {
    fn default() -> Self {
        Self {
            newest: HashMap::new(),
        }
    }
}

impl<K: Eq + Hash + Ord> KeyStamps<K> {
    /// The stamp of a row that touches `keys`: `base`, raised one above the
    /// newest version any of `keys` holds. A key an earlier row stamped holds
    /// that stamp, any other key holds `stored(key)`. Every key of the row
    /// then holds the returned stamp. A key listed twice counts once.
    ///
    /// `Err` when `stored` fails.
    pub(in crate::data::executor) fn stamp_row(
        &mut self,
        base: i64,
        mut keys: Vec<K>,
        mut stored: impl FnMut(&K) -> crate::Result<Option<i64>>,
    ) -> crate::Result<i64> {
        keys.sort_unstable();
        keys.dedup();
        let mut newest: Option<i64> = None;
        for key in &keys {
            let held = match self.newest.get(key) {
                Some(stamp) => Some(*stamp),
                None => stored(key)?,
            };
            newest = newest.max(held);
        }
        let stamp = raised_above(base, newest);
        for key in keys {
            self.newest.insert(key, stamp);
        }
        Ok(stamp)
    }
}

#[cfg(test)]
#[path = "bitemporal_time_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "document_ordinal_txn_tests.rs"]
mod document_ordinal_txn_tests;
