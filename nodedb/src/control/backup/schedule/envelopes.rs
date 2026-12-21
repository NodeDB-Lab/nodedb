// SPDX-License-Identifier: BUSL-1.1

//! The envelopes a scheduled backup writes under its target, and `keep`
//! retention over them.
//!
//! An envelope is named `<database>-<unix_ms>.ndbb`, the time zero-padded to
//! 20 digits. Retention reads only names of that shape, for the schedule's
//! own database, directly under the target. It never deletes anything else.
//! On a local root it lists and deletes through directory fds and follows no
//! symlink, so a symlink under the target is never listed and never deleted
//! through.

use object_store::path::Path as ObjectPath;

use crate::control::backup::store::BackupStore;

/// File extension of a database backup envelope.
const ENVELOPE_EXTENSION: &str = ".ndbb";

/// Digits of the zero-padded time in an envelope name.
const TIME_DIGITS: usize = 20;

/// The name of the envelope of `database` taken at `at_unix_ms`.
pub fn envelope_name(database: &str, at_unix_ms: u64) -> String {
    format!("{database}-{at_unix_ms:020}{ENVELOPE_EXTENSION}")
}

/// The time an envelope name of `database` carries, or `None` when `name` is
/// no envelope of `database`.
fn envelope_time(database: &str, name: &str) -> Option<u64> {
    let time = name
        .strip_prefix(database)?
        .strip_prefix('-')?
        .strip_suffix(ENVELOPE_EXTENSION)?;
    if time.len() != TIME_DIGITS || !time.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    time.parse().ok()
}

/// One envelope under a target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Envelope {
    pub path: ObjectPath,
    pub at_unix_ms: u64,
}

/// Every envelope of `database` directly under `prefix`, oldest first.
pub async fn list_envelopes(
    store: &BackupStore,
    prefix: &ObjectPath,
    database: &str,
) -> crate::Result<Vec<Envelope>> {
    let listed = store.list_files(prefix).await?;
    let mut envelopes: Vec<Envelope> = listed
        .into_iter()
        .filter_map(|path| {
            let at_unix_ms = envelope_time(database, path.filename()?)?;
            Some(Envelope { path, at_unix_ms })
        })
        .collect();
    envelopes.sort_by(|a, b| (a.at_unix_ms, &a.path).cmp(&(b.at_unix_ms, &b.path)));
    Ok(envelopes)
}

/// The envelopes beyond the newest `keep`, oldest first.
fn expired(mut envelopes: Vec<Envelope>, keep: u64) -> Vec<Envelope> {
    let keep = usize::try_from(keep).unwrap_or(usize::MAX);
    let excess = envelopes.len().saturating_sub(keep);
    envelopes.truncate(excess);
    envelopes
}

/// Delete the envelopes of `database` under `prefix` beyond the newest
/// `keep`, oldest first. Returns the number deleted.
pub async fn apply_keep(
    store: &BackupStore,
    prefix: &ObjectPath,
    database: &str,
    keep: u64,
) -> crate::Result<u64> {
    let mut deleted = 0;
    for envelope in expired(list_envelopes(store, prefix, database).await?, keep) {
        store.delete(&envelope.path).await?;
        deleted += 1;
    }
    Ok(deleted)
}

#[cfg(test)]
#[path = "envelopes_tests.rs"]
mod tests;
