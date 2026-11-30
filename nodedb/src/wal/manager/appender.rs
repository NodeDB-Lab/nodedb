// SPDX-License-Identifier: BUSL-1.1

//! The handle every WAL append goes through.
//!
//! A record's header carries an apply key: the idempotency key of the
//! replicated proposal whose apply appended it, [`NO_APPLY_KEY`] for a record
//! no proposal owns. The apply loop rebuilds which proposals applied from
//! these keys. The key is part of the append call: a caller names it when it
//! takes an appender, so no append can read a key another caller set and no
//! caller has a key to clear.
//!
//! A row-write record (Put, Delete, TransactionRedo, WriteGroup,
//! TimeseriesBatch, graph node-label) also
//! carries the event source its write ran with, so WAL replay rebuilds the
//! event the live write emitted. The caller names the source with
//! [`WalAppender::with_event_source`]. A row-write append from an appender
//! with no source is refused: no row write is stored without one.
//!
//! Every record carries a commit HLC. A record that belongs to a write
//! carries the write's commit instant, which the caller names with
//! [`WalAppender::with_commit_hlc`]. Every other record carries the node's HLC
//! at its append.
//!
//! A record of a write that stamps system time carries the write's
//! system-time ordinal, which the caller names with
//! [`WalAppender::with_system_ordinal`]. The live apply and every replay of
//! the record stamp that ordinal.

use std::sync::Mutex;

use nodedb_wal::RecordTarget;
use nodedb_wal::record::RecordType;

use super::core::WalManager;
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};

/// The apply key of a record no replicated proposal owns.
pub const NO_APPLY_KEY: u64 = 0;

/// One record a recording appender wrote: its LSN and the header fields
/// that place it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordedAppend {
    pub lsn: Lsn,
    pub tenant_id: TenantId,
    pub vshard_id: VShardId,
    pub database_id: DatabaseId,
}

/// Where a recording appender reports each record it writes. The report
/// runs while the WAL lock is held, so no reader sees the record before its
/// recorder does.
pub trait AppendSink: Sync {
    fn record(&self, append: RecordedAppend);
}

impl AppendSink for Mutex<Vec<RecordedAppend>> {
    fn record(&self, append: RecordedAppend) {
        self.lock().unwrap_or_else(|p| p.into_inner()).push(append);
    }
}

/// Appends WAL records that all carry one apply key, and row-write records
/// that carry one event source.
#[derive(Clone, Copy)]
pub struct WalAppender<'a> {
    wal: &'a WalManager,
    apply_key: u64,
    /// The event source code row-write records carry.
    /// `nodedb_wal::NO_EVENT_SOURCE` until the caller names one.
    event_source: u8,
    /// The commit HLC every record carries. `None` stamps each record with the
    /// node's HLC at its append.
    commit_hlc: Option<u64>,
    /// The system-time ordinal every record carries.
    /// `nodedb_wal::NO_SYSTEM_ORDINAL` until the caller names one.
    system_ordinal: i64,
    /// Collects every record this appender writes, when set.
    sink: Option<&'a dyn AppendSink>,
}

impl WalManager {
    /// An appender whose records carry `apply_key`. A replicated proposal's
    /// apply passes the proposal's idempotency key. Every other append passes
    /// [`NO_APPLY_KEY`].
    pub fn appender(&self, apply_key: u64) -> WalAppender<'_> {
        WalAppender {
            wal: self,
            apply_key,
            event_source: nodedb_wal::NO_EVENT_SOURCE,
            commit_hlc: None,
            system_ordinal: nodedb_wal::NO_SYSTEM_ORDINAL,
            sink: None,
        }
    }

    /// An appender that also reports every record it writes to `sink`, in
    /// append order.
    pub fn recording_appender<'a>(
        &'a self,
        apply_key: u64,
        sink: &'a dyn AppendSink,
    ) -> WalAppender<'a> {
        WalAppender {
            wal: self,
            apply_key,
            event_source: nodedb_wal::NO_EVENT_SOURCE,
            commit_hlc: None,
            system_ordinal: nodedb_wal::NO_SYSTEM_ORDINAL,
            sink: Some(sink),
        }
    }
}

impl WalAppender<'_> {
    /// The apply key every record this appender writes carries.
    pub fn apply_key(&self) -> u64 {
        self.apply_key
    }

    /// This appender, with row-write records carrying `source`.
    pub fn with_event_source(self, source: crate::event::EventSource) -> Self {
        Self {
            event_source: source.wal_code(),
            ..self
        }
    }

    /// This appender, with every record carrying `commit_hlc`: the HLC wall
    /// time, in nanoseconds, the write the records belong to committed at.
    pub fn with_commit_hlc(self, commit_hlc: u64) -> Self {
        Self {
            commit_hlc: Some(commit_hlc),
            ..self
        }
    }

    /// This appender, with every record carrying `ordinal`: the system-time
    /// ordinal the write the records belong to stamps. `None` leaves the
    /// records without one.
    pub fn with_system_ordinal(self, ordinal: Option<i64>) -> Self {
        Self {
            system_ordinal: ordinal.unwrap_or(nodedb_wal::NO_SYSTEM_ORDINAL),
            ..self
        }
    }

    /// The largest payload one record takes (see
    /// [`WalManager::max_payload`]).
    pub fn max_payload(&self) -> usize {
        self.wal.max_payload()
    }

    /// The millisecond of a fresh ordinal of the node's shared system-time
    /// clock: the stamp a timeseries ingest takes when no replicated entry
    /// carries one. See [`stamp_ms_of_ordinal`] for its refusal.
    pub fn ordinal_now_ms(&self) -> crate::Result<u64> {
        stamp_ms_of_ordinal(self.wal.ordinal_clock().next_ordinal())
    }

    /// The commit HLC the next record carries: its write's, else the stamp
    /// of the metadata entry this task applies, else `0`. A cluster restore
    /// judges a record with `0` by its WAL position, never by a clock.
    fn record_hlc(&self) -> u64 {
        self.commit_hlc
            .or_else(super::effect_stamp::effect_stamp)
            .unwrap_or(0)
    }

    /// Append one record of `record_type` that carries no row write.
    pub(super) fn append_record(
        &self,
        record_type: RecordType,
        tenant_id: TenantId,
        vshard_id: VShardId,
        database_id: DatabaseId,
        payload: &[u8],
    ) -> crate::Result<Lsn> {
        let target = RecordTarget {
            record_type: record_type as u32,
            tenant_id: tenant_id.as_u64(),
            vshard_id: vshard_id.as_u32(),
            database_id: database_id.as_u64(),
            event_source: nodedb_wal::NO_EVENT_SOURCE,
            commit_hlc: self.record_hlc(),
            system_ordinal: self.system_ordinal,
        };
        self.append_target(target, tenant_id, vshard_id, database_id, payload)
    }

    /// Append one row-write record of `record_type`, carrying this
    /// appender's event source. Refused when the caller named no source.
    pub(super) fn append_row_record(
        &self,
        record_type: RecordType,
        tenant_id: TenantId,
        vshard_id: VShardId,
        database_id: DatabaseId,
        payload: &[u8],
    ) -> crate::Result<Lsn> {
        if self.event_source == nodedb_wal::NO_EVENT_SOURCE {
            return Err(crate::Error::Internal {
                detail: format!(
                    "WAL append: a {record_type:?} row-write record needs the event source \
                     of its write; the appender names none"
                ),
            });
        }
        let target = RecordTarget {
            record_type: record_type as u32,
            tenant_id: tenant_id.as_u64(),
            vshard_id: vshard_id.as_u32(),
            database_id: database_id.as_u64(),
            event_source: self.event_source,
            commit_hlc: self.record_hlc(),
            system_ordinal: self.system_ordinal,
        };
        self.append_target(target, tenant_id, vshard_id, database_id, payload)
    }

    /// Append the records `build` returns one after another under one WAL
    /// lock, so no other record lands between them. `build` receives the
    /// LSN the first record takes. Each item names its record type, whether
    /// it is a row-write record, and its payload. Only a row-write record
    /// carries this appender's apply key: the rest of a run marks no
    /// proposal applied. `run_bytes` bounds the run's size on disk: a run
    /// that does not fit the active segment starts a new one. Returns each
    /// record's LSN.
    pub(super) fn append_contiguous(
        &self,
        tenant_id: TenantId,
        vshard_id: VShardId,
        database_id: DatabaseId,
        run_bytes: u64,
        build: impl FnOnce(u64) -> crate::Result<Vec<(RecordType, bool, Vec<u8>)>>,
    ) -> crate::Result<Vec<Lsn>> {
        self.wal.check_writable()?;
        let mut wal = self.wal.wal.lock().unwrap_or_else(|p| p.into_inner());
        self.wal.check_writable()?;
        // A roll inside the run would put the roll's time anchor between its
        // records. It runs first, so the run's LSNs follow `next_lsn`.
        wal.roll_for_run(run_bytes)
            .map_err(|e| self.wal.map_wal_write_error(e))?;
        let items = build(wal.next_lsn())?;
        // A refused item refuses the whole run before any record lands.
        if let Some((record_type, _, _)) = items
            .iter()
            .find(|(_, row, _)| *row && self.event_source == nodedb_wal::NO_EVENT_SOURCE)
        {
            return Err(crate::Error::Internal {
                detail: format!(
                    "WAL append: a {record_type:?} row-write record needs the event source \
                     of its write; the appender names none"
                ),
            });
        }
        let mut lsns = Vec::with_capacity(items.len());
        for (record_type, row, payload) in items {
            let target = RecordTarget {
                record_type: record_type as u32,
                tenant_id: tenant_id.as_u64(),
                vshard_id: vshard_id.as_u32(),
                database_id: database_id.as_u64(),
                event_source: if row {
                    self.event_source
                } else {
                    nodedb_wal::NO_EVENT_SOURCE
                },
                commit_hlc: self.record_hlc(),
                system_ordinal: self.system_ordinal,
            };
            let lsn = Lsn::new(
                wal.append_keyed_in_run(
                    target,
                    &payload,
                    if row { self.apply_key } else { NO_APPLY_KEY },
                )
                .map_err(|e| self.wal.map_wal_write_error(e))?,
            );
            if let Some(sink) = self.sink {
                sink.record(RecordedAppend {
                    lsn,
                    tenant_id,
                    vshard_id,
                    database_id,
                });
            }
            lsns.push(lsn);
        }
        Ok(lsns)
    }

    /// The system-time ordinal every record this appender writes carries.
    /// `None` when it names none.
    pub fn system_ordinal(&self) -> Option<i64> {
        (self.system_ordinal != nodedb_wal::NO_SYSTEM_ORDINAL).then_some(self.system_ordinal)
    }

    fn append_target(
        &self,
        target: RecordTarget,
        tenant_id: TenantId,
        vshard_id: VShardId,
        database_id: DatabaseId,
        payload: &[u8],
    ) -> crate::Result<Lsn> {
        self.wal.check_writable()?;
        let mut wal = self.wal.wal.lock().unwrap_or_else(|p| p.into_inner());
        self.wal.check_writable()?;
        let lsn = wal
            .append_keyed(target, payload, self.apply_key)
            .map_err(|e| self.wal.map_wal_write_error(e))?;
        let lsn = Lsn::new(lsn);
        if let Some(sink) = self.sink {
            sink.record(RecordedAppend {
                lsn,
                tenant_id,
                vshard_id,
                database_id,
            });
        }
        drop(wal);
        Ok(lsn)
    }
}

/// The millisecond stamp of `ordinal`. An ordinal with no millisecond past the
/// epoch is an error: the node's clock reads before the epoch, and a reader
/// takes a stored `0` for a real time.
fn stamp_ms_of_ordinal(ordinal: i64) -> crate::Result<u64> {
    let ms = nodedb_types::ordinal_to_ms(ordinal);
    u64::try_from(ms)
        .ok()
        .filter(|ms| *ms > 0)
        .ok_or_else(|| crate::Error::Internal {
            detail: format!(
                "system-time ordinal {ordinal} has no millisecond past the epoch; correct the \
                 node's clock and retry the ingest"
            ),
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A clock before the epoch draws low ordinals, whose millisecond is `0`.
    /// A reader takes epoch 0 for a real time, so the stamp is refused.
    #[test]
    fn an_ordinal_with_no_real_millisecond_is_refused() {
        assert_eq!(stamp_ms_of_ordinal(5_000_000).expect("a real time"), 5);
        assert!(stamp_ms_of_ordinal(1).is_err());
        assert!(stamp_ms_of_ordinal(-1).is_err());
    }

    #[test]
    fn each_record_carries_the_key_of_the_appender_that_wrote_it() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
        let (t, v, db) = (TenantId::new(1), VShardId::new(0), DatabaseId::DEFAULT);

        let keyed = wal
            .appender(0xAB)
            .with_event_source(crate::event::EventSource::User);
        keyed.append_put(t, v, db, b"keyed").expect("keyed append");
        wal.appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User)
            .append_put(t, v, db, b"unkeyed")
            .expect("unkeyed append");
        keyed
            .append_put(t, v, db, b"keyed again")
            .expect("keyed append");
        wal.sync().expect("sync");

        let keys: Vec<u64> = wal
            .replay()
            .expect("replay")
            .iter()
            .map(|record| record.apply_key())
            .collect();
        assert_eq!(keys, vec![0xAB, NO_APPLY_KEY, 0xAB]);
    }

    #[tokio::test]
    async fn a_record_carries_its_write_hlc_or_its_metadata_entry_stamp_or_zero() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
        let (t, v, db) = (TenantId::new(1), VShardId::new(0), DatabaseId::DEFAULT);
        let appender = || {
            wal.appender(NO_APPLY_KEY)
                .with_event_source(crate::event::EventSource::User)
        };
        appender()
            .with_commit_hlc(77)
            .append_put(t, v, db, b"stamped")
            .expect("append");
        super::super::effect_stamp::with_effect_stamp(Some(55), async {
            appender().append_put(t, v, db, b"effect").expect("append");
            appender()
                .with_commit_hlc(66)
                .append_put(t, v, db, b"own stamp wins")
                .expect("append");
        })
        .await;
        appender()
            .append_put(t, v, db, b"unstamped")
            .expect("append");
        wal.sync().expect("sync");

        let hlcs: Vec<u64> = wal
            .replay()
            .expect("replay")
            .iter()
            .map(|record| record.header.commit_hlc)
            .collect();
        assert_eq!(hlcs, [77, 55, 66, 0]);
    }

    #[test]
    fn a_recording_appender_collects_every_lsn_it_writes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
        let (t, v, db) = (TenantId::new(1), VShardId::new(0), DatabaseId::DEFAULT);
        let sink = Mutex::new(Vec::new());

        let recording = wal
            .recording_appender(NO_APPLY_KEY, &sink)
            .with_event_source(crate::event::EventSource::User);
        let first = recording.append_put(t, v, db, b"a").expect("append");
        wal.appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User)
            .append_put(t, v, db, b"unrecorded")
            .expect("append");
        let second = recording.append_put(t, v, db, b"b").expect("append");

        let recorded: Vec<Lsn> = sink
            .lock()
            .expect("sink")
            .iter()
            .map(|record| record.lsn)
            .collect();
        assert_eq!(recorded, vec![first, second]);
    }
}
