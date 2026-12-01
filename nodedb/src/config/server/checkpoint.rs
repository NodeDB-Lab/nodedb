// SPDX-License-Identifier: BUSL-1.1

use serde::{Deserialize, Serialize};

/// Checkpoint and WAL segment management configuration.
///
/// Controls how often engine state is flushed to disk and how the WAL
/// is segmented and truncated. All intervals are in seconds.
///
/// Example TOML:
/// ```toml
/// [checkpoint]
/// interval_secs = 300
/// core_timeout_secs = 30
/// wal_segment_target_mb = 64
/// max_wal_size_mb = 256
/// wal_archive_interval_secs = 10
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckpointSettings {
    /// How often the checkpoint manager runs (seconds). Each cycle:
    /// dispatches `Checkpoint` to all cores, collects watermark LSNs,
    /// writes a WAL checkpoint marker, and truncates old WAL segments.
    /// Default: 300 (5 minutes).
    #[serde(default = "default_checkpoint_interval")]
    pub interval_secs: u64,

    /// Maximum time to wait for each Data Plane core to complete its
    /// checkpoint flush (seconds). Cores that don't respond in time are
    /// skipped — the global checkpoint LSN uses only responding cores.
    /// Default: 30.
    #[serde(default = "default_core_timeout")]
    pub core_timeout_secs: u64,

    /// Target WAL segment file size in MiB. When the active segment
    /// exceeds this, the writer rolls to a new segment. Old segments
    /// are deleted after checkpoint confirmation.
    /// This is a soft limit — the current record is always completed
    /// before rolling.
    /// Default: 64 MiB.
    #[serde(default = "default_wal_segment_target_mb")]
    pub wal_segment_target_mb: u64,

    /// Maximum sealed WAL size in MiB before an early checkpoint is triggered
    /// to bound WAL growth, independent of `interval_secs`.
    /// Default: 256 MiB (4x `wal_segment_target_mb` default).
    #[serde(default = "default_max_wal_size_mb")]
    pub max_wal_size_mb: u64,

    /// How often sealed WAL segments are uploaded to cold storage (seconds).
    /// Runs only when `[cold_storage]` is configured. A sealed segment
    /// reaches the archive within one interval.
    /// Default: 10.
    #[serde(default = "default_wal_archive_interval")]
    pub wal_archive_interval_secs: u64,

    /// How often each Data Plane core runs automatic compaction (seconds).
    /// Compaction removes tombstoned vectors from HNSW indexes, compacts
    /// CSR write buffers, and sweeps dangling edges.
    /// Default: 600 (10 minutes).
    #[serde(default = "default_compaction_interval")]
    pub compaction_interval_secs: u64,

    /// Tombstone ratio threshold for automatic vector compaction (0.0–1.0).
    /// Collections with tombstone ratio below this are skipped during
    /// periodic compaction. On-demand compaction (`COMPACT`) ignores this.
    /// Default: 0.2 (20%).
    #[serde(default = "default_compaction_tombstone_threshold")]
    pub compaction_tombstone_threshold: f64,
}

impl Default for CheckpointSettings {
    fn default() -> Self {
        Self {
            interval_secs: default_checkpoint_interval(),
            core_timeout_secs: default_core_timeout(),
            wal_segment_target_mb: default_wal_segment_target_mb(),
            max_wal_size_mb: default_max_wal_size_mb(),
            wal_archive_interval_secs: default_wal_archive_interval(),
            compaction_interval_secs: default_compaction_interval(),
            compaction_tombstone_threshold: default_compaction_tombstone_threshold(),
        }
    }
}

impl CheckpointSettings {
    /// Convert to the checkpoint manager config used by the Control Plane.
    ///
    /// Fails with `Error::Config` when `interval_secs`,
    /// `wal_archive_interval_secs`, or `max_wal_size_mb` is zero, whatever path
    /// set it.
    pub fn to_manager_config(
        &self,
    ) -> crate::Result<crate::control::checkpoint_manager::CheckpointManagerConfig> {
        crate::control::checkpoint_manager::CheckpointManagerConfig::new(
            std::time::Duration::from_secs(self.interval_secs),
            std::time::Duration::from_secs(self.core_timeout_secs),
            std::time::Duration::from_secs(self.wal_archive_interval_secs),
            self.max_wal_size_bytes(),
        )
    }

    /// WAL segment target size in bytes.
    pub fn wal_segment_target_bytes(&self) -> u64 {
        self.wal_segment_target_mb * 1024 * 1024
    }

    /// Maximum sealed WAL size in bytes before triggering a pressure checkpoint.
    pub fn max_wal_size_bytes(&self) -> u64 {
        self.max_wal_size_mb.saturating_mul(1024 * 1024)
    }

    /// Compaction interval as `Duration`.
    pub fn compaction_interval(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.compaction_interval_secs)
    }
}

fn default_checkpoint_interval() -> u64 {
    300
}

fn default_core_timeout() -> u64 {
    30
}

fn default_wal_segment_target_mb() -> u64 {
    64
}

fn default_max_wal_size_mb() -> u64 {
    256
}

fn default_wal_archive_interval() -> u64 {
    10
}

fn default_compaction_interval() -> u64 {
    600
}

fn default_compaction_tombstone_threshold() -> f64 {
    0.2
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::server::ServerConfig;

    #[test]
    fn defaults_and_manager_config_conversion() {
        let settings = CheckpointSettings::default();
        assert_eq!(settings.max_wal_size_mb, 256);
        assert_eq!(settings.max_wal_size_bytes(), 256 * 1024 * 1024);

        let manager = settings
            .to_manager_config()
            .expect("default CheckpointSettings converts cleanly");
        assert_eq!(manager.max_wal_bytes(), 256 * 1024 * 1024);
    }

    #[test]
    fn max_wal_size_bytes_saturates_on_overflow() {
        let settings = CheckpointSettings {
            max_wal_size_mb: u64::MAX,
            ..Default::default()
        };
        assert_eq!(settings.max_wal_size_bytes(), u64::MAX);
    }

    #[test]
    fn zero_max_wal_size_mb_is_rejected_by_domain_and_manager_config() {
        let cfg: ServerConfig =
            toml::from_str("[checkpoint]\nmax_wal_size_mb = 0\n").expect("deserialize");
        let err = cfg.validate().unwrap_err();
        assert!(
            err.to_string().contains("checkpoint.max_wal_size_mb"),
            "{err}"
        );

        let mgr_err = cfg.checkpoint.to_manager_config().unwrap_err();
        assert!(
            mgr_err.to_string().contains("checkpoint.max_wal_size_mb"),
            "{mgr_err}"
        );
    }
}
