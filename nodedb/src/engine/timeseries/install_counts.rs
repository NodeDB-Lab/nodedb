// SPDX-License-Identifier: BUSL-1.1

//! The counts each install of a resolved timeseries batch stored and
//! rejected.
//!
//! An install rejects the rows whose value conflicts with the schema at its
//! log position, beyond the lines its resolve rejected. Only the install
//! knows that count. A committed redo install answers these counts in its
//! response payload, so the writer that waits on the apply reports the
//! apply's count, not the resolve's.
//!
//! The payload has the shape an ingest answers, `accepted`, `rejected` and
//! `collection`, so every reader of an ingest's counts reads it, and adds
//! `ts_installs`, the count of each install.

use std::collections::BTreeMap;

/// What one install of one resolved batch stored.
#[derive(Debug, Clone, PartialEq, Eq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
#[msgpack(map)]
pub struct TsInstallCount {
    pub collection: String,
    /// The rows that landed.
    pub accepted: u64,
    /// The lines the resolve rejected plus the rows the install rejected.
    pub rejected: u64,
}

/// The counts of every resolved batch one apply installed, in install order,
/// with their totals.
#[derive(
    Debug, Clone, Default, PartialEq, Eq, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
#[msgpack(map)]
pub struct TsInstallCounts {
    /// The rows every install stored.
    pub accepted: u64,
    /// The lines and rows every install rejected.
    pub rejected: u64,
    /// The collection of the first install.
    pub collection: String,
    pub ts_installs: Vec<TsInstallCount>,
    /// The statement's affected count: `accepted` plus the count of the plain
    /// writes beside these installs. Every reader of an affected count reads
    /// this field first.
    pub affected: u64,
}

impl TsInstallCounts {
    /// The counts of `installs`, with their totals.
    pub fn new(ts_installs: Vec<TsInstallCount>) -> Self {
        let (accepted, rejected) = ts_installs.iter().fold((0u64, 0u64), |(a, r), install| {
            (
                a.saturating_add(install.accepted),
                r.saturating_add(install.rejected),
            )
        });
        let collection = ts_installs
            .first()
            .map(|install| install.collection.clone())
            .unwrap_or_default();
        Self {
            accepted,
            rejected,
            collection,
            ts_installs,
            affected: accepted,
        }
    }

    /// These counts with `plain` more rows from writes beside the installs.
    pub fn with_plain_count(mut self, plain: u64) -> Self {
        self.affected = self.affected.saturating_add(plain);
        self
    }

    /// The rows of the plain writes beside the installs.
    fn plain_count(&self) -> u64 {
        self.affected.saturating_sub(self.accepted)
    }

    pub fn is_empty(&self) -> bool {
        self.ts_installs.is_empty()
    }

    pub fn to_bytes(&self) -> crate::Result<Vec<u8>> {
        zerompk::to_msgpack_vec(self).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("timeseries install counts: {e}"),
        })
    }

    /// The counts `payload` carries. `None` when `payload` is not an encoded
    /// [`TsInstallCounts`] with at least one install.
    pub fn from_payload(payload: &[u8]) -> Option<Self> {
        zerompk::from_msgpack::<Self>(payload)
            .ok()
            .filter(|counts| !counts.is_empty())
    }

    /// The accepted and rejected totals, by collection.
    pub fn by_collection(&self) -> BTreeMap<String, (u64, u64)> {
        let mut out: BTreeMap<String, (u64, u64)> = BTreeMap::new();
        for install in &self.ts_installs {
            let entry = out.entry(install.collection.clone()).or_default();
            entry.0 = entry.0.saturating_add(install.accepted);
            entry.1 = entry.1.saturating_add(install.rejected);
        }
        out
    }
}

/// The counts both `first` and `second` carry, encoded. `None` when neither
/// payload carries install counts. A payload that carries none contributes
/// nothing.
pub fn merge_count_payloads(first: &[u8], second: &[u8]) -> Option<Vec<u8>> {
    let merged = match (
        TsInstallCounts::from_payload(first),
        TsInstallCounts::from_payload(second),
    ) {
        (None, None) => return None,
        (Some(counts), None) | (None, Some(counts)) => counts,
        (Some(counts), Some(more)) => {
            let plain = counts.plain_count().saturating_add(more.plain_count());
            let mut installs = counts.ts_installs;
            installs.extend(more.ts_installs);
            TsInstallCounts::new(installs).with_plain_count(plain)
        }
    };
    merged.to_bytes().ok()
}

/// `payload`'s install counts with `plain` more rows. `None` when `payload`
/// carries no install counts.
pub fn add_plain_count(payload: &[u8], plain: u64) -> Option<Vec<u8>> {
    TsInstallCounts::from_payload(payload)?
        .with_plain_count(plain)
        .to_bytes()
        .ok()
}

#[cfg(test)]
#[path = "install_counts_tests.rs"]
mod tests;
