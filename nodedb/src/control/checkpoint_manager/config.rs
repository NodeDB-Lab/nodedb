// SPDX-License-Identifier: BUSL-1.1

//! The checkpoint manager's intervals and WAL-size pressure threshold.

use std::time::Duration;

const DEFAULT_MAX_WAL_BYTES: u64 = 256 * 1024 * 1024;

/// Configuration for the checkpoint manager. Intervals and `max_wal_bytes` are
/// non-zero by construction: a zero period makes the tick timer panic, and a
/// zero WAL threshold would trigger pressure checkpoints continuously.
#[derive(Debug, Clone)]
pub struct CheckpointManagerConfig {
    interval: Duration,
    core_timeout: Duration,
    archive_interval: Duration,
    max_wal_bytes: u64,
}

impl CheckpointManagerConfig {
    /// Fails with `Error::Config` naming the setting when an interval or
    /// `max_wal_bytes` is zero.
    pub fn new(
        interval: Duration,
        core_timeout: Duration,
        archive_interval: Duration,
        max_wal_bytes: u64,
    ) -> crate::Result<Self> {
        for (value, field) in [
            (interval, "checkpoint.interval_secs"),
            (archive_interval, "checkpoint.wal_archive_interval_secs"),
        ] {
            if value.is_zero() {
                return Err(crate::Error::Config {
                    detail: format!("invalid value '0' for {field}: expected a positive integer"),
                });
            }
        }
        if max_wal_bytes == 0 {
            return Err(crate::Error::Config {
                detail:
                    "invalid value '0' for checkpoint.max_wal_size_mb: expected a positive integer"
                        .to_string(),
            });
        }
        Ok(Self {
            interval,
            core_timeout,
            archive_interval,
            max_wal_bytes,
        })
    }

    /// Interval between checkpoint cycles.
    pub fn interval(&self) -> Duration {
        self.interval
    }

    /// Timeout for individual core checkpoint responses.
    pub fn core_timeout(&self) -> Duration {
        self.core_timeout
    }

    /// Interval between WAL archive passes. Bounds the archive lag of a
    /// sealed segment.
    pub fn archive_interval(&self) -> Duration {
        self.archive_interval
    }

    /// Sealed WAL byte threshold that triggers an early checkpoint cycle.
    pub fn max_wal_bytes(&self) -> u64 {
        self.max_wal_bytes
    }
}

impl Default for CheckpointManagerConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(300),
            core_timeout: Duration::from_secs(30),
            archive_interval: Duration::from_secs(10),
            max_wal_bytes: DEFAULT_MAX_WAL_BYTES,
        }
    }
}

#[cfg(test)]
#[path = "config_tests.rs"]
mod tests;
