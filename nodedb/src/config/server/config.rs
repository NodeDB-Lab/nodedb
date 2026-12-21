// SPDX-License-Identifier: BUSL-1.1

//! Root configuration for the NodeDB server.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;

use nodedb_types::config::TuningConfig;
use serde::{Deserialize, Serialize};

use super::backup::BackupSettings;
use super::backup_storage::BackupStorageSettings;
use super::checkpoint::CheckpointSettings;
use super::cluster::ClusterSettings;
use super::cold_storage::ColdStorageSettings;
use super::egress::{CredentialEncryptionSettings, EgressSettings};
use super::observability::ObservabilityConfig;
use super::pitr::PitrSettings;
use super::retention::RetentionSettings;
use super::scheduler::SchedulerConfig;
use super::section::ServerSection;
use super::snapshot_storage::SnapshotStorageSettings;
use super::tls::{BackupEncryptionSettings, EncryptionSettings};
use crate::config::EngineConfig;

/// Root configuration for the NodeDB server.
///
/// On disk this is a TOML document with `[server]` for runtime fields and
/// independent subsystem tables (`[auth]`, `[tls]`, `[cluster]`, `[engines]`,
/// …) as siblings at the root. `deny_unknown_fields` rejects typos and
/// stray tables so misconfiguration surfaces at startup instead of being
/// silently ignored.
///
/// Example:
///
/// ```toml
/// [server]
/// host         = "0.0.0.0"
/// data_dir     = "/var/lib/nodedb"
/// memory_limit = "4GiB"
///
/// [server.ports]
/// pgwire = 6432
/// native = 6433
/// http   = 6480
/// sync   = 9090
///
/// [auth]
/// # ...
/// ```
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    /// Server-level runtime fields (bind address, ports, resource budgets,
    /// on-disk location, log format).
    #[serde(default)]
    pub server: ServerSection,

    /// Per-engine budget configuration. Lives under `[engines]`.
    #[serde(default)]
    pub engines: EngineConfig,

    /// Authentication and authorization configuration.
    #[serde(default)]
    pub auth: crate::config::AuthConfig,

    /// Encryption at rest configuration. If present, WAL payloads are encrypted.
    #[serde(default)]
    pub encryption: Option<EncryptionSettings>,

    /// Per-backup encryption configuration. If present, every backup envelope
    /// is encrypted with a per-backup DEK wrapped by this KEK. If absent, a
    /// warning is emitted once per process at the first backup operation.
    /// The key MUST differ from the WAL key; a matching path triggers a warning.
    #[serde(default)]
    pub backup_encryption: Option<BackupEncryptionSettings>,

    /// Hosts a remote `COPY` source may reach. Absent = strict: `https://`,
    /// DNS names, global unicast addresses only.
    #[serde(default)]
    pub egress: EgressSettings,

    /// The key `CREATE CREDENTIAL` seals secrets under. Absent = `CREATE
    /// CREDENTIAL` is refused.
    #[serde(default)]
    pub credential_encryption: Option<CredentialEncryptionSettings>,

    /// Object-store access for `BACKUP DATABASE` and `RESTORE DATABASE`.
    /// Absent = every `file://` URI is refused, and `s3://` URIs use IAM
    /// credentials against AWS.
    #[serde(default)]
    pub backup_storage: Option<BackupStorageSettings>,

    /// Scheduled logical backups: `[[backup.schedule]]` entries.
    #[serde(default)]
    pub backup: BackupSettings,

    /// Checkpoint and WAL management settings.
    #[serde(default)]
    pub checkpoint: CheckpointSettings,

    /// Collection-lifecycle retention settings. Drives when the
    /// Event-Plane collection-GC sweeper hard-deletes a soft-deleted
    /// collection, and how often it evaluates candidates.
    #[serde(default)]
    pub retention: RetentionSettings,

    /// Cluster mode settings. When present, the node participates in a
    /// distributed cluster via Multi-Raft consensus over QUIC transport.
    /// When absent (default), the node synthesizes a one-node cluster and runs
    /// the single-node Calvin sequencer, so cross-core transactions commit
    /// atomically.
    #[serde(default)]
    pub cluster: Option<ClusterSettings>,

    /// Cold storage (L2 tiering) configuration.
    /// When present, old L1 segments are promoted to S3-compatible cold storage.
    #[serde(default)]
    pub cold_storage: Option<ColdStorageSettings>,

    /// Point-in-time recovery. `enabled = true` requires `cold_storage`.
    #[serde(default)]
    pub pitr: PitrSettings,

    /// This cluster as a mirror's source, and as a mirror of others.
    #[serde(default)]
    pub mirror: super::mirror::MirrorSettings,

    /// Snapshot storage configuration.
    /// Controls where warm-tier snapshots are persisted. When absent, defaults
    /// to local filesystem at `{data_dir}/snapshots`.
    #[serde(default)]
    pub snapshot_storage: Option<SnapshotStorageSettings>,

    /// Performance tuning knobs for engines, query execution, WAL, bridge,
    /// network, and cluster transport. All fields have sensible defaults;
    /// override selectively via the `[tuning]` TOML section.
    #[serde(default)]
    pub tuning: TuningConfig,

    /// Observability integrations: PromQL, OTLP receiver/export.
    /// All capabilities are always compiled in; toggled at runtime via this config.
    #[serde(default)]
    pub observability: ObservabilityConfig,

    /// Cron scheduler settings (timezone offset, future tuning knobs).
    #[serde(default)]
    pub scheduler: SchedulerConfig,

    /// `EMERGENCY LOCKDOWN` default mode, break-glass route and two-party
    /// operations.
    #[serde(default)]
    pub emergency: super::emergency::EmergencySettings,
}

/// Rejects a startup bound written at `[server]`, where nothing reads it, and
/// names the path that is read instead. `deny_unknown_fields` catches the key
/// anyway, but its message lists every valid field instead of the replacement.
fn reject_startup_bounds_at_the_server_path(content: &str) -> crate::Result<()> {
    let Ok(doc) = toml::from_str::<toml::Table>(content) else {
        // A malformed document fails in the real parse below; nothing to
        // inspect here.
        return Ok(());
    };
    let Some(server) = doc.get("server").and_then(|v| v.as_table()) else {
        return Ok(());
    };
    for key in ["raft_ready_timeout_ms", "data_group_recovery_timeout_ms"] {
        if server.contains_key(key) {
            return Err(crate::Error::Config {
                detail: format!(
                    "`[server] {key}` is not read; set `[tuning.startup] {key}` instead"
                ),
            });
        }
    }
    Ok(())
}

impl ServerConfig {
    /// Load configuration from a TOML file, falling back to defaults.
    pub fn from_file(path: &std::path::Path) -> crate::Result<Self> {
        let content = std::fs::read_to_string(path).map_err(|e| crate::Error::Config {
            detail: format!("failed to read config file {}: {e}", path.display()),
        })?;
        // A `${NODEDB_*}` placeholder here reads the same variable
        // `apply_env_overrides` reads later. The override still wins for
        // that field — this is textual substitution before parsing, not a
        // second, competing expansion.
        let content = super::env_expand::expand_env(path, &content)?;
        reject_startup_bounds_at_the_server_path(&content)?;
        let parsed: Self = toml::from_str(&content).map_err(|e| crate::Error::Config {
            detail: format!("invalid TOML config: {e}"),
        })?;
        parsed.validate()?;
        Ok(parsed)
    }

    /// Validate cross-field invariants that serde cannot express. Called
    /// from [`Self::from_file`] so misconfiguration fails startup.
    pub fn validate(&self) -> crate::Result<()> {
        let egress = self.egress.checked_policy()?;
        if let Some(ref encryption) = self.encryption {
            encryption.source()?;
        }
        if let Some(ref jwt) = self.auth.jwt {
            jwt.validate(&egress)?;
        }
        self.emergency.validate()?;
        super::domain::validate_domain(self)
    }

    /// Build a `SocketAddr` from the shared host and a port.
    pub fn addr(&self, port: u16) -> SocketAddr {
        SocketAddr::new(self.server.host, port)
    }

    /// Native protocol listen address.
    pub fn native_addr(&self) -> SocketAddr {
        self.addr(self.server.ports.native)
    }

    /// pgwire listen address.
    pub fn pgwire_addr(&self) -> SocketAddr {
        self.addr(self.server.ports.pgwire)
    }

    /// HTTP API listen address.
    pub fn http_addr(&self) -> SocketAddr {
        self.addr(self.server.ports.http)
    }

    /// Sync WebSocket listen address (NodeDB-Lite clients).
    ///
    /// Does not follow a routable `server.host`: `bind_sync_listener` refuses
    /// a non-loopback bind, so deriving it from `0.0.0.0` could not boot. A
    /// loopback `server.host` passes through unchanged; an explicit
    /// `sync_host` passes through even when it will be refused.
    pub fn sync_addr(&self) -> SocketAddr {
        let host = self
            .server
            .sync_host
            .unwrap_or(if self.server.host.is_loopback() {
                self.server.host
            } else {
                IpAddr::V4(Ipv4Addr::LOCALHOST)
            });
        SocketAddr::new(host, self.server.ports.sync)
    }

    /// RESP listen address (None if disabled).
    pub fn resp_addr(&self) -> Option<SocketAddr> {
        self.server.ports.resp.map(|p| self.addr(p))
    }

    /// ILP listen address (None if disabled).
    pub fn ilp_addr(&self) -> Option<SocketAddr> {
        self.server.ports.ilp.map(|p| self.addr(p))
    }

    /// WAL directory within the data directory.
    pub fn wal_dir(&self) -> PathBuf {
        self.server.data_dir.join("wal")
    }

    /// Segments directory within the data directory.
    pub fn segments_dir(&self) -> PathBuf {
        self.server.data_dir.join("segments")
    }

    /// System catalog (auth, roles, tenants) redb file.
    pub fn catalog_path(&self) -> PathBuf {
        self.server.data_dir.join("system.redb")
    }
}

#[cfg(test)]
#[path = "config_tests.rs"]
mod tests;
