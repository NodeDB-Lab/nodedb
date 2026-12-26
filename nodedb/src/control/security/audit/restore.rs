// SPDX-License-Identifier: BUSL-1.1

//! Boot-time rebuild of the in-memory audit log from the catalog and the audit WAL.
//!
//! Every recorded entry reaches the audit WAL before its record call returns.
//! A crash can leave WAL entries that no flush committed.
//! Boot commits those entries to the catalog before the server takes traffic.
//! A WAL record that does not decode reaches the catalog as a quarantine row that holds its bytes.
//! The log then continues the seq counter and the hash chain from the newest persisted entry.

use std::ops::ControlFlow;
use std::sync::Arc;

use tracing::{info, warn};

use super::entry::{AuditEntry, hash_entry, now_us};
use super::event::AuditEvent;
use super::flush_control::DEFAULT_FLUSH_BOUND;
use super::log::AuditLog;
use super::wal_sink::AuditWalSink;
use crate::control::security::catalog::SystemCatalog;
use crate::wal::WalManager;

/// Commit unflushed audit WAL entries to the catalog and build the live audit log.
///
/// The returned log appends every new entry to `wal`.
pub fn restore_audit_log(
    catalog: &SystemCatalog,
    wal: &Arc<WalManager>,
) -> crate::Result<AuditLog> {
    let persisted_max = catalog.load_audit_max_seq()?;

    // WAL order equals seq order, so a crash during these commits leaves a prefix committed.
    // The next boot starts above that prefix.
    let mut chunk: Vec<AuditEntry> = Vec::with_capacity(DEFAULT_FLUSH_BOUND);
    let mut committed = 0usize;
    let mut malformed: Vec<(u64, Vec<u8>)> = Vec::new();
    wal.scan_audit_entries(|data_lsn, bytes| {
        match zerompk::from_msgpack::<AuditEntry>(bytes) {
            Ok(entry) if entry.seq > persisted_max => chunk.push(entry),
            Ok(_) => {}
            Err(e) => {
                warn!(error = %e, data_lsn, "quarantining malformed audit WAL record");
                malformed.push((data_lsn, bytes.to_vec()));
            }
        }
        if chunk.len() >= DEFAULT_FLUSH_BOUND {
            catalog.append_audit_entries(&chunk)?;
            committed += chunk.len();
            chunk.clear();
        }
        Ok(ControlFlow::Continue(()))
    })?;
    catalog.append_audit_entries(&chunk)?;
    committed += chunk.len();
    if committed > 0 {
        info!(
            count = committed,
            "committed unflushed audit WAL entries to the catalog"
        );
    }
    // An error here returns before the truncation, so the WAL keeps every record.
    quarantine_records(catalog, &malformed)?;
    // The catalog now holds every WAL record, decoded or quarantined, so the WAL drops them all.
    wal.truncate_audit_through(wal.audit_last_lsn()?)?;

    let mut log = AuditLog::new(DEFAULT_FLUSH_BOUND);
    if let Some(newest) = catalog.load_audit_newest()? {
        log.set_next_seq(newest.seq.saturating_add(1));
        log.set_last_hash(hash_entry(&newest));
    }
    log.set_wal_sink(Arc::clone(wal) as Arc<dyn AuditWalSink>);
    Ok(log)
}

/// The detail of the quarantine row for the undecodable audit WAL record `bytes` at `data_lsn`.
pub(crate) fn quarantine_detail(data_lsn: u64, bytes: &[u8]) -> String {
    format!(
        "undecodable audit WAL record, data_lsn {data_lsn}, {} bytes: {}",
        bytes.len(),
        hex::encode(bytes)
    )
}

/// Commit one `AuditRecordQuarantined` row per record in `records`, chained after the newest
/// persisted entry.
fn quarantine_records(catalog: &SystemCatalog, records: &[(u64, Vec<u8>)]) -> crate::Result<()> {
    if records.is_empty() {
        return Ok(());
    }
    let newest = catalog.load_audit_newest()?;
    let mut next_seq = newest
        .as_ref()
        .map_or(1, |entry| entry.seq.saturating_add(1));
    let mut prev_hash = newest.as_ref().map(hash_entry).unwrap_or_default();
    let mut rows = Vec::with_capacity(records.len());
    for (data_lsn, bytes) in records {
        let row = AuditEntry {
            seq: next_seq,
            timestamp_us: now_us(),
            event: AuditEvent::AuditRecordQuarantined,
            tenant_id: None,
            database_id: None,
            auth_user_id: String::new(),
            auth_user_name: String::new(),
            session_id: String::new(),
            source: "audit_restore".to_string(),
            detail: quarantine_detail(*data_lsn, bytes),
            prev_hash,
        };
        prev_hash = hash_entry(&row);
        next_seq = next_seq.saturating_add(1);
        rows.push(row);
    }
    catalog.append_audit_entries(&rows)?;
    warn!(
        count = rows.len(),
        "quarantined undecodable audit WAL records in the catalog"
    );
    Ok(())
}

/// Test support: an audit log whose WAL sink is a fresh on-disk WAL in `dir`.
#[cfg(test)]
pub(crate) fn audit_with_test_wal(
    dir: &std::path::Path,
) -> (Arc<std::sync::Mutex<AuditLog>>, Arc<WalManager>) {
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.join("audit-site.wal")).expect("open audit site WAL"),
    );
    let mut log = AuditLog::new(DEFAULT_FLUSH_BOUND);
    log.set_wal_sink(Arc::clone(&wal) as Arc<dyn AuditWalSink>);
    (Arc::new(std::sync::Mutex::new(log)), wal)
}

/// Test support: the entries boot restores from `wal` after a crash that lost every buffer.
///
/// The fresh catalog holds nothing, so only the WAL can supply the entries.
#[cfg(test)]
pub(crate) fn replay_after_crash(wal: &Arc<WalManager>) -> Vec<AuditEntry> {
    let catalog = SystemCatalog::open_in_memory().expect("open fresh catalog");
    restore_audit_log(&catalog, wal).expect("replay audit WAL");
    catalog
        .load_recent_audit_entries(usize::MAX, |_| true)
        .expect("read replayed entries")
}

#[cfg(test)]
#[path = "restore_tests.rs"]
mod tests;
