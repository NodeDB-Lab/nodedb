// SPDX-License-Identifier: BUSL-1.1

//! `start*` / `open_on_path*` constructors, `take_dir`, and
//! `graceful_shutdown` on [`TestServer`].
//!
//! Each constructor spawns a real `nodedb` subprocess (see `process.rs`)
//! against a temp directory and connects a `tokio_postgres::Client` to it.

use std::time::Duration;

use super::config_toml::{AuthMode, TuningOverrides};
use super::process::{self, SpawnedServer};
use super::types::{TestClient, TestDataDir, TestServer};

impl TestServer {
    /// Spawn a single-core NodeDB server and connect via pgwire (trust mode).
    /// The `/healthz` wait in `process.rs` covers Calvin sequencer readiness,
    /// so a cross-shard write issued right after this returns cannot lose the
    /// post-boot election race.
    pub async fn start() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(dir.path(), AuthMode::Trust, TuningOverrides::none(), 1);
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// Spawn a NodeDB server with `cores` Data Plane cores and connect via
    /// pgwire (trust mode). Exercises fan-out/gather across cores, which a
    /// single-core server cannot.
    pub async fn start_multicores(cores: usize) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(dir.path(), AuthMode::Trust, TuningOverrides::none(), cores);
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// [`Self::start_multicores`] with `[tuning.network] max_returning_rows`
    /// lowered to `rows`.
    pub async fn start_multicores_with_max_returning_rows(cores: usize, rows: u64) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::max_returning_rows(rows),
            cores,
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// [`Self::start_multicores`] with `[tuning.query] max_scan_result_bytes`
    /// lowered to `bytes`.
    pub async fn start_multicores_with_max_scan_result_bytes(cores: usize, bytes: usize) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::max_scan_result_bytes(bytes),
            cores,
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// A server with no `RETURNING` response limit: every limit is the
    /// largest value a config file holds.
    pub async fn start_with_unlimited_returning() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::unlimited_returning(),
            1,
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// A server whose `[tuning.query] max_txn_overlay_bytes` is `bytes`.
    pub async fn start_with_max_txn_overlay_bytes(bytes: usize) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::max_txn_overlay_bytes(bytes),
            1,
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// [`Self::start_with_failpoints`] with `cores` Data Plane cores, for a
    /// test whose collections must land on different cores.
    #[cfg(feature = "failpoints")]
    pub async fn start_multicores_with_failpoints(cores: usize, spec: &str) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn_with_failpoints(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::none(),
            cores,
            Some(spec),
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// Spawn a single-core server whose version cleanup runs every 200 ms
    /// with a history window of about 12 s (`TuningOverrides`).
    pub async fn start_with_fast_version_cleanup() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::fast_version_cleanup(),
            1,
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// Spawn a single-core server in pgwire password mode (SCRAM-SHA-256)
    /// with the credential lockout policy enabled (`5` failures -> `300s`).
    /// The harness user `nodedb` keeps password `nodedb`.
    pub async fn start_password() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(dir.path(), AuthMode::Password, TuningOverrides::none(), 1);
        Self::connect_and_build(spawned, dir, AuthMode::Password).await
    }

    /// Spawn a single-core NodeDB server with `NODEDB_FAILPOINTS=spec` set on
    /// the subprocess (see `nodedb_types::fail_point::FAILPOINTS_ENV`
    /// format), so a fail point compiled in under the `failpoints` Cargo
    /// feature fires inside the spawned server. Only meaningful when the
    /// `nodedb` binary under test was itself built with `--features
    /// failpoints` — a plain build ignores the variable and the fail point
    /// never fires, since `fail_point_err!` compiles to nothing without it.
    #[cfg(feature = "failpoints")]
    pub async fn start_with_failpoints(spec: &str) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn_with_failpoints(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::none(),
            1,
            Some(spec),
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// Spawn a single-core NodeDB server with a lowered
    /// `columnar_flush_threshold` so tests can observe segment-flush
    /// behaviour on small datasets without inserting 65k rows.
    pub async fn start_with_columnar_flush_threshold(flush_threshold: usize) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::columnar_flush(flush_threshold),
            1,
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// Spawn a single-core NodeDB server with a lowered auto-ANALYZE
    /// mutation floor so a test can trip the trigger on a small write count.
    pub async fn start_with_auto_analyze_threshold(min_mutations: u64) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::auto_analyze(min_mutations),
            1,
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// Spawn a single-core NodeDB server with a lowered scan streaming chunk
    /// size so a test drives the chunked-streaming scan path on a small seed.
    pub async fn start_with_stream_chunk_size(rows: usize) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::stream_chunk(rows),
            1,
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// Spawn a single-core NodeDB server with a lowered timeseries memtable
    /// budget so every ingest flushes its rows to a partition, and a read
    /// exercises the partition path on a handful of rows.
    pub async fn start_with_timeseries_memtable_budget(bytes: usize) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::timeseries_memtable_budget(bytes),
            1,
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// Reopen `dir` with the lowered timeseries memtable budget a server
    /// started by [`Self::start_with_timeseries_memtable_budget`] used.
    pub async fn open_on_path_with_timeseries_memtable_budget(
        dir: TestDataDir,
        bytes: usize,
    ) -> (Self, TestDataDir) {
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::timeseries_memtable_budget(bytes),
            1,
        );
        let placeholder = tempfile::tempdir().expect("placeholder tempdir");
        let server = Self::connect_and_build(spawned, placeholder, AuthMode::Trust).await;
        (server, dir)
    }

    /// Spawn a single-core NodeDB server with a lowered vector seal threshold,
    /// so a few hundred inserts seal segments and queue HNSW builds.
    pub async fn start_with_vector_seal_threshold(vectors: usize) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::vector_seal_threshold(vectors),
            1,
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// Reopen `dir` with the lowered vector seal threshold a server started
    /// by [`Self::start_with_vector_seal_threshold`] used.
    pub async fn open_on_path_with_vector_seal_threshold(
        dir: TestDataDir,
        vectors: usize,
    ) -> (Self, TestDataDir) {
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::vector_seal_threshold(vectors),
            1,
        );
        let placeholder = tempfile::tempdir().expect("placeholder tempdir");
        let server = Self::connect_and_build(spawned, placeholder, AuthMode::Trust).await;
        (server, dir)
    }

    /// Spawn a single-core NodeDB server with a lowered redo entry limit, so
    /// a commit of a few hundred kilobytes travels as a chunked redo.
    pub async fn start_with_max_redo_entry_bytes(bytes: usize) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::max_redo_entry_bytes(bytes),
            1,
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// [`Self::start_with_max_redo_entry_bytes`] with a staging overlay that
    /// spills past `overlay_bytes`, so a large commit resolves a spilled
    /// overlay into a chunked redo.
    pub async fn start_with_redo_and_overlay_bytes(
        redo_bytes: usize,
        overlay_bytes: usize,
    ) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides {
                max_redo_entry_bytes: Some(redo_bytes),
                max_txn_overlay_bytes: Some(overlay_bytes),
                ..TuningOverrides::default()
            },
            1,
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// Spawn a single-core server with `[tuning.query] max_scan_result_bytes`
    /// set to `scan_bytes` and `max_txn_overlay_bytes` set to `overlay_bytes`.
    pub async fn start_with_scan_and_overlay_bytes(
        scan_bytes: usize,
        overlay_bytes: usize,
    ) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides {
                max_scan_result_bytes: Some(scan_bytes),
                max_txn_overlay_bytes: Some(overlay_bytes),
                ..TuningOverrides::default()
            },
            1,
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// [`Self::start_with_max_redo_entry_bytes`] with `NODEDB_FAILPOINTS=spec`
    /// set on the server (see [`Self::start_with_failpoints`]).
    #[cfg(feature = "failpoints")]
    pub async fn start_with_max_redo_entry_bytes_and_failpoints(bytes: usize, spec: &str) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn_with_failpoints(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::max_redo_entry_bytes(bytes),
            1,
            Some(spec),
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// Reopen `dir` with the lowered redo entry limit a server started by
    /// [`Self::start_with_max_redo_entry_bytes`] used.
    pub async fn open_on_path_with_max_redo_entry_bytes(
        dir: TestDataDir,
        bytes: usize,
    ) -> (Self, TestDataDir) {
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::max_redo_entry_bytes(bytes),
            1,
        );
        let placeholder = tempfile::tempdir().expect("placeholder tempdir");
        let server = Self::connect_and_build(spawned, placeholder, AuthMode::Trust).await;
        (server, dir)
    }

    /// Spawn a single-core NodeDB server that pushes OTLP metrics every
    /// second to a collector at `http://localhost:<port>`.
    pub async fn start_with_otlp_collector(port: u16) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::otlp_collector(port),
            1,
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// Spawn a single-core NodeDB server whose WAL key a Vault transit engine
    /// at `http://localhost:<port>` unwraps.
    pub async fn start_with_vault(port: u16) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(dir.path(), AuthMode::Trust, TuningOverrides::vault(port), 1);
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// Spawn a single-core server with explicit `memory_limit` and `document_strict_budget_fraction`.
    pub async fn start_with_document_strict_budget(
        memory_limit: usize,
        fraction: f64,
        fast_version_cleanup: bool,
    ) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::document_strict_budget(memory_limit, fraction, fast_version_cleanup),
            1,
        );
        Self::connect_and_build(spawned, dir, AuthMode::Trust).await
    }

    /// Reopen `dir` with explicit `memory_limit` and `document_strict_budget_fraction`.
    pub async fn open_on_path_with_document_strict_budget(
        dir: TestDataDir,
        memory_limit: usize,
        fraction: f64,
        fast_version_cleanup: bool,
    ) -> (Self, TestDataDir) {
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::document_strict_budget(memory_limit, fraction, fast_version_cleanup),
            1,
        );
        let placeholder = tempfile::tempdir().expect("placeholder tempdir");
        let server = Self::connect_and_build(spawned, placeholder, AuthMode::Trust).await;
        (server, dir)
    }

    /// Reopen `dir` with the Vault key source a server started by
    /// [`Self::start_with_vault`] used.
    pub async fn open_on_path_with_vault(dir: TestDataDir, port: u16) -> (Self, TestDataDir) {
        let spawned = process::spawn(dir.path(), AuthMode::Trust, TuningOverrides::vault(port), 1);
        let placeholder = tempfile::tempdir().expect("placeholder tempdir");
        let server = Self::connect_and_build(spawned, placeholder, AuthMode::Trust).await;
        (server, dir)
    }

    /// Open a server backed by an existing data directory, reopened in place
    /// so a previous server's data is visible after boot. `dir` is not
    /// consumed — ownership stays with the caller.
    pub async fn open_on_path(dir: TestDataDir) -> (Self, TestDataDir) {
        Self::open_on_path_multicores(dir, 1).await
    }

    /// Reopen an existing data directory with the same Data Plane core count
    /// that originally initialized it.
    pub async fn open_on_path_multicores(dir: TestDataDir, cores: usize) -> (Self, TestDataDir) {
        let spawned = process::spawn(dir.path(), AuthMode::Trust, TuningOverrides::none(), cores);
        let placeholder = tempfile::tempdir().expect("placeholder tempdir");
        let server = Self::connect_and_build(spawned, placeholder, AuthMode::Trust).await;
        (server, dir)
    }

    /// Open a server backed by an existing data directory with a custom
    /// `columnar_flush_threshold`. Pass the same value the original server
    /// used to keep flush behaviour consistent across the restart boundary.
    pub async fn open_on_path_with_columnar_flush_threshold(
        dir: TestDataDir,
        flush_threshold: usize,
    ) -> (Self, TestDataDir) {
        let spawned = process::spawn(
            dir.path(),
            AuthMode::Trust,
            TuningOverrides::columnar_flush(flush_threshold),
            1,
        );
        let placeholder = tempfile::tempdir().expect("placeholder tempdir");
        let server = Self::connect_and_build(spawned, placeholder, AuthMode::Trust).await;
        (server, dir)
    }

    /// Consume the data directory from a live server so it outlives the
    /// server's lifetime, surviving the `Drop` of `TestServer`.
    pub fn take_dir(mut self) -> (Self, TestDataDir) {
        let placeholder = tempfile::tempdir().expect("placeholder tempdir");
        let original_dir = std::mem::replace(&mut self._dir, placeholder);
        (self, TestDataDir(original_dir))
    }

    /// Consume the server, close the harness connection, and send `SIGTERM`
    /// to the subprocess, waiting for its own graceful shutdown (WAL sync)
    /// to complete before returning.
    pub async fn graceful_shutdown(mut self) {
        let _ = self.client.take();
        if let Some(h) = self.conn_handle.take() {
            h.abort();
            let _ = h.await;
        }
        if let Some(spawned) = self.spawned.take() {
            spawned.graceful_shutdown().await;
        }
    }

    /// Connect the harness client to a just-spawned server and assemble the
    /// `TestServer`. `dir` becomes the new `_dir` field.
    pub(super) async fn connect_and_build(
        spawned: SpawnedServer,
        dir: tempfile::TempDir,
        auth_mode: AuthMode,
    ) -> Self {
        let conn_str = match auth_mode {
            AuthMode::Password => format!(
                "host=127.0.0.1 port={} user=nodedb password=nodedb dbname=default",
                spawned.ports.pgwire
            ),
            AuthMode::Trust => format!(
                "host=127.0.0.1 port={} user=nodedb dbname=default",
                spawned.ports.pgwire
            ),
        };
        // /healthz reports ready before pgwire finishes its own startup gate;
        // retry briefly rather than treating a refused connection as fatal.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let (client, connection) = loop {
            match tokio_postgres::connect(&conn_str, tokio_postgres::NoTls).await {
                Ok(pair) => break pair,
                Err(_) if std::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(e) => panic!("pgwire connect failed: {e}"),
            }
        };
        let conn_handle = tokio::spawn(async move {
            let _ = connection.await;
        });

        Self {
            client: TestClient::new(client),
            pg_port: spawned.ports.pgwire,
            native_port: spawned.ports.native,
            http_port: spawned.ports.http,
            resp_port: spawned.ports.resp,
            ilp_port: spawned.ports.ilp,
            spawned: Some(spawned),
            conn_handle: Some(conn_handle),
            _dir: dir,
        }
    }
}
