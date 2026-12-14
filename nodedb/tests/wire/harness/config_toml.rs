// SPDX-License-Identifier: BUSL-1.1

//! Writes the TOML config file the spawned server reads via `NODEDB_CONFIG`.
//!
//! pgwire authentication mode has no environment-variable override — it is
//! TOML only (`[auth] mode = "..."`). `ServerConfig` derives `[auth]` from
//! `#[serde(default)]` only when the `[auth]` table is absent entirely; once
//! the table is written, every one of its fields that lacks its own
//! `#[serde(default = ...)]` must be present or parsing fails. This writes
//! the full required set every time, never a bare `mode` line.

use std::path::{Path, PathBuf};

/// Fixed 32-byte backup KEK written to every spawned test server's key
/// file. Test cases that hand-craft an encrypted envelope (rather than
/// going through `BACKUP TENANT`) must encrypt with this exact key or the
/// server rejects it as `WrongBackupKek` before reaching the check under
/// test.
pub(crate) const TEST_BACKUP_KEK: [u8; 32] = [0x42u8; 32];

/// Which pgwire authentication mode the spawned server boots into.
#[derive(Clone, Copy)]
pub(super) enum AuthMode {
    /// No authentication, lockout disabled — `TestServer::start`'s default.
    Trust,
    /// SCRAM-SHA-256 with a lockout policy of 5 failures / 300s, matching
    /// `TestServer::start_password`.
    Password,
}

/// `[tuning]` overrides a test asks the spawned server to boot with.
///
/// Each field is `None` for the shipped default. One struct keeps the spawn
/// path from growing a positional argument per knob.
#[derive(Clone, Copy, Default)]
pub(super) struct TuningOverrides {
    /// Overrides `[tuning.query] columnar_flush_threshold` so a test can
    /// observe segment flushes without inserting 65k rows.
    pub(super) columnar_flush_threshold: Option<usize>,
    /// Overrides `[tuning.maintenance] auto_analyze_min_mutations` so a test
    /// can trip auto-ANALYZE without issuing 1000 writes.
    pub(super) auto_analyze_min_mutations: Option<u64>,
    /// Overrides `[tuning.query] stream_chunk_size` so a test can drive the
    /// chunked-streaming scan path without seeding 1000 rows.
    pub(super) stream_chunk_size: Option<usize>,
    /// Overrides `[tuning.timeseries] memtable_budget_bytes` so a test can
    /// observe timeseries partition flushes on a handful of rows. It also
    /// sets `merge_groups_per_tick = 0`, so those partitions do not merge.
    pub(super) timeseries_memtable_budget_bytes: Option<usize>,
    /// Overrides `[tuning.vector] seal_threshold` so a test can observe HNSW
    /// segment builds on a few hundred vectors.
    pub(super) vector_seal_threshold: Option<usize>,
    /// Overrides `[tuning.calvin] max_redo_entry_bytes` so a test can drive
    /// chunked redo with a commit of a few hundred kilobytes.
    pub(super) max_redo_entry_bytes: Option<usize>,
    /// Enables `[observability.otlp.export]` to a collector at
    /// `http://localhost:<port>`, pushing metrics every second.
    pub(super) otlp_collector_port: Option<u16>,
    /// Takes the `[encryption]` WAL key from a Vault transit engine at
    /// `http://localhost:<port>`. The token and wrapped-key files live in
    /// the data directory.
    pub(super) vault_port: Option<u16>,
    /// Overrides `[tuning.network] max_returning_rows` so a test can exceed
    /// the `RETURNING` row limit with a single row.
    pub(super) max_returning_rows: Option<u64>,
    /// Sets every `[tuning.network]` `RETURNING` limit and
    /// `max_query_result_bytes` to the largest value a config file holds,
    /// which reads as no limit.
    pub(super) unlimited_returning: bool,
    /// Overrides `[tuning.query] max_txn_overlay_bytes` so a test can pass
    /// the transaction staging budget with a few small rows.
    pub(super) max_txn_overlay_bytes: Option<usize>,
    /// Overrides `[tuning.query] max_scan_result_bytes` so a test can pass
    /// the per-core scan memory budget with a few hundred rows.
    pub(super) max_scan_result_bytes: Option<usize>,
    /// Runs the version cleanup pass every 200 ms with a short history
    /// window: `txn_snapshot_max_age_secs = 2` and 5 s statement deadlines,
    /// so a superseded version leaves about 12 s after its successor.
    pub(super) fast_version_cleanup: bool,
    /// Overrides `[server] memory_limit`.
    pub(super) memory_limit: Option<usize>,
    /// Overrides `[engines] document_strict_budget_fraction`.
    pub(super) document_strict_budget_fraction: Option<f64>,
    /// Overrides `[auth] ddl_authorization` (`"open"`, `"tenant_admin"`,
    /// `"permission"`, `"owner"`, or `"mix"`), so a test can exercise a DDL
    /// permission check without the shipped `open` default admitting
    /// every caller.
    pub(super) ddl_authorization: Option<&'static str>,
    /// Writes `[auth.metering] enabled = true`, so usage and scope quotas
    /// account the work a test runs.
    pub(super) metering: bool,
    /// Overrides `[server.sql] txn_wrapper_stateless`.
    pub(super) txn_wrapper_stateless: Option<bool>,
    /// The body of an `[emergency]` table, as TOML key lines.
    pub(super) emergency: Option<&'static str>,
}

impl TuningOverrides {
    /// Boot with every tuning knob at its shipped default.
    pub(super) fn none() -> Self {
        Self::default()
    }

    /// Boot with a lowered columnar flush threshold.
    pub(super) fn columnar_flush(threshold: usize) -> Self {
        Self {
            columnar_flush_threshold: Some(threshold),
            ..Self::default()
        }
    }

    /// Boot with a lowered auto-ANALYZE mutation floor.
    pub(super) fn auto_analyze(min_mutations: u64) -> Self {
        Self {
            auto_analyze_min_mutations: Some(min_mutations),
            ..Self::default()
        }
    }

    /// Boot with a lowered scan streaming chunk size.
    pub(super) fn stream_chunk(rows: usize) -> Self {
        Self {
            stream_chunk_size: Some(rows),
            ..Self::default()
        }
    }

    /// Boot with a lowered timeseries memtable budget.
    pub(super) fn timeseries_memtable_budget(bytes: usize) -> Self {
        Self {
            timeseries_memtable_budget_bytes: Some(bytes),
            ..Self::default()
        }
    }

    /// Boot with a lowered redo entry limit.
    pub(super) fn max_redo_entry_bytes(bytes: usize) -> Self {
        Self {
            max_redo_entry_bytes: Some(bytes),
            ..Self::default()
        }
    }

    /// Boot with OTLP export to a collector on `port`.
    pub(super) fn otlp_collector(port: u16) -> Self {
        Self {
            otlp_collector_port: Some(port),
            ..Self::default()
        }
    }

    /// Boot with the WAL key from a Vault on `port`.
    pub(super) fn vault(port: u16) -> Self {
        Self {
            vault_port: Some(port),
            ..Self::default()
        }
    }

    /// Boot with a fast version cleanup and a short history window.
    pub(super) fn fast_version_cleanup() -> Self {
        Self {
            fast_version_cleanup: true,
            ..Self::default()
        }
    }

    /// Boot with a lowered `RETURNING` row limit.
    pub(super) fn max_returning_rows(rows: u64) -> Self {
        Self {
            max_returning_rows: Some(rows),
            ..Self::default()
        }
    }

    /// Boot with no `RETURNING` response limit.
    pub(super) fn unlimited_returning() -> Self {
        Self {
            unlimited_returning: true,
            ..Self::default()
        }
    }

    /// Boot with a lowered transaction staging budget.
    pub(super) fn max_txn_overlay_bytes(bytes: usize) -> Self {
        Self {
            max_txn_overlay_bytes: Some(bytes),
            ..Self::default()
        }
    }

    /// Boot with a lowered scan memory budget.
    pub(super) fn max_scan_result_bytes(bytes: usize) -> Self {
        Self {
            max_scan_result_bytes: Some(bytes),
            ..Self::default()
        }
    }

    /// Boot with a lowered vector seal threshold.
    pub(super) fn vector_seal_threshold(vectors: usize) -> Self {
        Self {
            vector_seal_threshold: Some(vectors),
            ..Self::default()
        }
    }

    /// Boot with an explicit `[server] memory_limit` and `[engines] document_strict_budget_fraction`.
    pub(super) fn document_strict_budget(
        memory_limit: usize,
        fraction: f64,
        fast_version_cleanup: bool,
    ) -> Self {
        Self {
            memory_limit: Some(memory_limit),
            document_strict_budget_fraction: Some(fraction),
            fast_version_cleanup,
            ..Self::default()
        }
    }

    /// Boot with an `[emergency]` table made of `body`, TOML key lines.
    /// The text lives for the test run, so the override stays `Copy`.
    pub(super) fn emergency(body: String) -> Self {
        Self {
            emergency: Some(Box::leak(body.into_boxed_str())),
            ..Self::default()
        }
    }

    /// Boot with `[auth] ddl_authorization` set to `mode`.
    pub(super) fn ddl_authorization(mode: &'static str) -> Self {
        Self {
            ddl_authorization: Some(mode),
            ..Self::default()
        }
    }

    /// Boot with usage metering on.
    pub(super) fn metering() -> Self {
        Self {
            metering: true,
            ..Self::default()
        }
    }
}

/// Write `nodedb.toml` into `dir` and return its path.
pub(super) fn write_config(dir: &Path, auth_mode: AuthMode, tuning: TuningOverrides) -> PathBuf {
    let (mode, max_failed_logins, lockout_duration_secs) = match auth_mode {
        AuthMode::Trust => ("trust", 0u32, 0u64),
        AuthMode::Password => ("password", 5u32, 300u64),
    };
    let mut toml = String::new();
    if let Some(memory_limit) = tuning.memory_limit {
        toml.push_str(&format!("[server]\nmemory_limit = {memory_limit}\n\n"));
    }
    if let Some(enabled) = tuning.txn_wrapper_stateless {
        toml.push_str(&format!(
            "[server.sql]\ntxn_wrapper_stateless = {enabled}\n\n"
        ));
    }
    if let Some(fraction) = tuning.document_strict_budget_fraction {
        toml.push_str(&format!(
            "[engines]\ndocument_strict_budget_fraction = {fraction}\n\n"
        ));
    }
    toml.push_str(&format!(
        "[auth]\n\
         mode = \"{mode}\"\n\
         superuser_name = \"nodedb\"\n\
         min_password_length = 8\n\
         max_failed_logins = {max_failed_logins}\n\
         lockout_duration_secs = {lockout_duration_secs}\n\
         idle_timeout_secs = 0\n\
         max_connections_per_user = 0\n\
         password_expiry_days = 0\n\
         audit_retention_days = 0\n"
    ));
    if let Some(mode) = tuning.ddl_authorization {
        toml.push_str(&format!("ddl_authorization = \"{mode}\"\n"));
    }
    if let Some(body) = tuning.emergency {
        // A table that follows `[auth]` keys would swallow them, so it is
        // written after the metering table and before `[tuning.*]`.
        toml.push_str(&format!("\n[emergency]\n{body}\n"));
    }
    if tuning.metering {
        toml.push_str("\n[auth.metering]\nenabled = true\n");
    }
    // A test's own client connections are still open at shutdown. The
    // production drain outlives the harness's 20s SIGTERM patience, so the
    // server would be force-killed instead of exiting gracefully.
    toml.push_str("\n[tuning.network]\ndrain_timeout_secs = 2\n");
    if let Some(rows) = tuning.max_returning_rows {
        toml.push_str(&format!("max_returning_rows = {rows}\n"));
    }
    if tuning.unlimited_returning {
        let most = i64::MAX;
        toml.push_str(&format!(
            "max_returning_rows = {most}\nmax_returning_columns = {most}\n\
             max_returning_cells = {most}\nmax_query_result_bytes = {most}\n"
        ));
    }
    if tuning.fast_version_cleanup {
        toml.push_str(
            "txn_snapshot_max_age_secs = 5\ndefault_deadline_secs = 5\ncopy_deadline_secs = 5\n\
             \n[tuning.version_cleanup]\ninterval_ms = 200\n",
        );
    }
    // TOML refuses a table header written twice, so every `[tuning.query]`
    // key goes under one header.
    let query_keys: Vec<String> = [
        tuning
            .columnar_flush_threshold
            .map(|threshold| format!("columnar_flush_threshold = {threshold}")),
        tuning
            .max_txn_overlay_bytes
            .map(|bytes| format!("max_txn_overlay_bytes = {bytes}")),
        tuning
            .stream_chunk_size
            .map(|rows| format!("stream_chunk_size = {rows}")),
        tuning
            .max_scan_result_bytes
            .map(|bytes| format!("max_scan_result_bytes = {bytes}")),
    ]
    .into_iter()
    .flatten()
    .collect();
    if !query_keys.is_empty() {
        toml.push_str(&format!("\n[tuning.query]\n{}\n", query_keys.join("\n")));
    }
    if let Some(min_mutations) = tuning.auto_analyze_min_mutations {
        toml.push_str(&format!(
            "\n[tuning.maintenance]\nauto_analyze_min_mutations = {min_mutations}\n"
        ));
    }
    // Partitions do not merge under this override: a test that flushes every
    // ingest reads the partition layout of its flushes, not of a merge the
    // maintenance tick ran in between.
    if let Some(bytes) = tuning.timeseries_memtable_budget_bytes {
        toml.push_str(&format!(
            "\n[tuning.timeseries]\nmemtable_budget_bytes = {bytes}\nmerge_groups_per_tick = 0\n"
        ));
    }
    if let Some(vectors) = tuning.vector_seal_threshold {
        toml.push_str(&format!("\n[tuning.vector]\nseal_threshold = {vectors}\n"));
    }
    if let Some(bytes) = tuning.max_redo_entry_bytes {
        toml.push_str(&format!(
            "\n[tuning.calvin]\nmax_redo_entry_bytes = {bytes}\n"
        ));
    }
    if let Some(port) = tuning.otlp_collector_port {
        toml.push_str(&format!(
            "\n[observability.otlp.export]\nenabled = true\n\
             endpoint = \"http://localhost:{port}\"\nmetrics_interval_secs = 1\n"
        ));
    }
    if let Some(port) = tuning.vault_port {
        let (token_path, blob_path) = write_vault_files(dir);
        toml.push_str(&format!(
            "\n[encryption.key_derivation]\ntype = \"vault\"\n\
             addr = \"http://localhost:{port}\"\ntoken_path = {}\n\
             key_name = \"nodedb-wal\"\nmount = \"transit\"\n\
             ciphertext_blob_path = {}\n",
            toml_quote(&token_path),
            toml_quote(&blob_path)
        ));
    }
    toml.push_str(&format!(
        "\n[backup_encryption]\nkey_path = {}\n",
        toml_quote(&write_backup_kek(dir))
    ));
    toml.push_str(&format!(
        "\n[backup_storage]\nlocal_root = {}\n",
        toml_quote(&backup_root(dir))
    ));
    toml.push_str(&format!(
        "\n[credential_encryption]\nkey_path = {}\n",
        toml_quote(&write_credential_key(dir))
    ));
    // Remote COPY tests serve rasters from this process on loopback.
    toml.push_str(
        "\n[egress]\nallow_http = true\nallow_hosts = [\"localhost\"]\n\
         allow_cidrs = [\"127.0.0.0/8\", \"::1/128\"]\n",
    );
    let path = dir.join("nodedb.toml");
    std::fs::write(&path, toml).expect("write test server config file");
    path
}

/// Write the Vault token and the wrapped WAL key with mode `0600`, as the
/// key-file checks require. A restarted server reads the same files.
fn write_vault_files(dir: &Path) -> (PathBuf, PathBuf) {
    use std::os::unix::fs::PermissionsExt as _;
    let token_path = dir.join("vault.token");
    let blob_path = dir.join("wal-key.wrapped");
    for (path, body) in [
        (&token_path, "test-vault-token"),
        (&blob_path, "vault:v1:test-wrapped-wal-key"),
    ] {
        if !path.exists() {
            std::fs::write(path, body).expect("write vault file");
        }
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
            .expect("restrict vault file");
    }
    (token_path, blob_path)
}

/// Write the 32-byte key that wraps each backup's data key.
///
/// The server refuses plaintext backup envelopes, so without this every backup
/// test fails on config before reaching the behaviour under test. Nothing
/// outside this temp dir reads these backups.
fn write_backup_kek(dir: &Path) -> PathBuf {
    let path = dir.join("backup.key");
    std::fs::write(&path, TEST_BACKUP_KEK).expect("write backup key file");
    path
}

/// Fixed 32-byte key that seals `CREATE CREDENTIAL` secrets. A restarted
/// server reads the same key, so its credentials still open.
const TEST_CREDENTIAL_KEY: [u8; 32] = [0x5au8; 32];

/// Write the credential key with mode `0600`: the server refuses a key file
/// any other user can read.
fn write_credential_key(dir: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt as _;
    let path = dir.join("credential.key");
    std::fs::write(&path, TEST_CREDENTIAL_KEY).expect("write credential key file");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
        .expect("restrict credential key file");
    path
}

/// The directory `file://` backup URIs of this server resolve inside.
pub(crate) fn backup_root(dir: &Path) -> PathBuf {
    let path = dir.join("backups");
    std::fs::create_dir_all(&path).expect("create backup root");
    path
}

impl super::TestServer {
    /// The `[backup_storage] local_root` of this server.
    pub fn backup_root(&self) -> PathBuf {
        self._dir.path().join("backups")
    }

    /// A `file://` URI of `name` inside this server's backup root.
    pub fn backup_uri(&self, name: &str) -> String {
        format!("file://{}/{name}", self.backup_root().display())
    }
}

/// Render a path as a TOML string. Temp dir names come from the OS, so do not
/// assume they are free of backslashes or quotes.
fn toml_quote(path: &Path) -> String {
    let raw = path.display().to_string();
    let escaped = raw.replace('\\', "\\\\").replace('"', "\\\"");
    format!("\"{escaped}\"")
}
