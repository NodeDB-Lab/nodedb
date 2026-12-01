// SPDX-License-Identifier: BUSL-1.1

//! Real process-kill regression for WAL-size pressure checkpointing:
//! when `interval_secs` is far longer than each process lifetime (e.g. 3600s
//! across repeated `kill -9` restarts), sealed WAL segments exceeding
//! `max_wal_size_mb` must still trigger an early checkpoint and truncation so
//! the WAL tail stays bounded while every committed row survives.

mod crash_harness;

use std::time::{Duration, Instant};

use crash_harness::CrashHarness;
use crash_harness::diagnostics::log_tail_section;

/// Periodic checkpoint interval set far longer than the test runtime so only
/// the WAL-size pressure trigger can fire a checkpoint before `kill -9`.
const CHECKPOINT_INTERVAL_SECS: &str = "3600";

/// Smallest segment target accepted by config (1 MiB) so each round rolls
/// segments quickly.
const WAL_SEGMENT_TARGET_MB: &str = "1";

/// Pressure threshold: 2 MiB of sealed WAL segments triggers an early cycle.
const CHECKPOINT_MAX_WAL_MB: &str = "2";
const MAX_WAL_BYTES: u64 = 2 * 1024 * 1024;

/// Total WAL size ceiling once pressure truncation fires (well under the
/// ~4.5 MiB total written across 3 rounds).
const BOUNDED_WAL_BYTES: u64 = 3 * 1024 * 1024;

/// 512 KiB filler payload per insert so 3 rows write ~1.5 MiB per round.
const FILLER_VALUE_BYTES: usize = 512 * 1024;
const FILLER_ROWS_PER_ROUND: usize = 3;
const ROUNDS: usize = 3;

/// Bound on waiting for the pressure trigger and WAL unlink after crossing
/// `MAX_WAL_BYTES`.
const TRUNCATION_TIMEOUT: Duration = Duration::from_secs(30);

fn tuned_harness() -> CrashHarness {
    CrashHarness::new()
        .with_env("NODEDB_CHECKPOINT_INTERVAL_SECS", CHECKPOINT_INTERVAL_SECS)
        .with_env("NODEDB_WAL_SEGMENT_TARGET_MB", WAL_SEGMENT_TARGET_MB)
        .with_env("NODEDB_CHECKPOINT_MAX_WAL_MB", CHECKPOINT_MAX_WAL_MB)
        .with_env(
            "RUST_LOG",
            "warn,nodedb::control::checkpoint_manager=debug,nodedb::control::checkpoint_task=info,nodedb::bootstrap=info",
        )
}

fn wal_segments_with_sizes(h: &CrashHarness) -> Vec<(String, u64)> {
    let dir = h.data_dir().join("wal");
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return Vec::new();
    };
    let mut out: Vec<(String, u64)> = entries
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            if !name.ends_with(".seg") {
                return None;
            }
            let size = entry.metadata().ok()?.len();
            Some((name, size))
        })
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

fn total_wal_bytes(h: &CrashHarness) -> u64 {
    wal_segments_with_sizes(h)
        .iter()
        .map(|(_, size)| *size)
        .sum()
}

fn sealed_bytes_from(segs: &[(String, u64)]) -> u64 {
    if segs.len() <= 1 {
        return 0;
    }
    segs[..segs.len() - 1].iter().map(|(_, size)| *size).sum()
}

fn sealed_wal_bytes(h: &CrashHarness) -> u64 {
    sealed_bytes_from(&wal_segments_with_sizes(h))
}

/// Poll until `oldest_before` is unlinked and sealed WAL bytes drop below
/// `MAX_WAL_BYTES`, panicking if the bounded window expires.
fn await_pressure_truncation(h: &CrashHarness, oldest_before: &str) {
    let deadline = Instant::now() + TRUNCATION_TIMEOUT;
    loop {
        let live = wal_segments_with_sizes(h);
        let oldest_gone = !live.iter().any(|(name, _)| name == oldest_before);
        let sealed = sealed_wal_bytes(h);
        if oldest_gone && sealed < MAX_WAL_BYTES {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "WAL pressure checkpoint did not unlink old segment {oldest_before} and drop \
             sealed bytes below {MAX_WAL_BYTES} within {TRUNCATION_TIMEOUT:?} (sealed={sealed}, \
             segments={live:?}).{}\n{}",
            h.keep_data_dir_note(),
            log_tail_section(&h.server_log())
        );
        std::thread::sleep(Duration::from_millis(250));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn wal_tail_stays_bounded_across_repeated_kill_9_restarts() {
    let mut h = tuned_harness();
    h.spawn();
    h.wait_ready();

    h.exec("CREATE COLLECTION wal_tail_kv (k STRING PRIMARY KEY, v STRING) WITH (engine='kv')")
        .await;

    let filler = "x".repeat(FILLER_VALUE_BYTES);
    let mut expected_keys = Vec::with_capacity(ROUNDS * FILLER_ROWS_PER_ROUND);
    let mut observed_truncation = false;

    for round in 0..ROUNDS {
        let before_round = wal_segments_with_sizes(&h);
        for i in 0..FILLER_ROWS_PER_ROUND {
            let key = format!("r{round}_k{i}");
            h.exec(&format!(
                "INSERT INTO wal_tail_kv (k, v) VALUES ('{key}', '{filler}')"
            ))
            .await;
            expected_keys.push(key);
        }

        let after_writes = wal_segments_with_sizes(&h);
        if let Some((oldest_before_round, _)) = before_round.first()
            && !after_writes
                .iter()
                .any(|(name, _)| name == oldest_before_round)
        {
            observed_truncation = true;
        }

        if sealed_bytes_from(&after_writes) >= MAX_WAL_BYTES {
            let oldest = after_writes
                .first()
                .map(|(name, _)| name.as_str())
                .unwrap_or_else(|| panic!("expected WAL segments when sealed bytes >= threshold"));
            await_pressure_truncation(&h, oldest);
            observed_truncation = true;
            let total = total_wal_bytes(&h);
            assert!(
                total <= BOUNDED_WAL_BYTES,
                "total WAL bytes ({total}) exceeded bound ({BOUNDED_WAL_BYTES}) after pressure truncation"
            );
        }

        h.kill_9();
        h.reopen();
    }

    assert!(
        observed_truncation,
        "expected WAL pressure checkpoint to trigger and unlink old segments inside the 3600s \
         periodic interval across {ROUNDS} rounds (segments={:?})",
        wal_segments_with_sizes(&h)
    );

    let final_wal_bytes = total_wal_bytes(&h);
    let total_payload_written = (ROUNDS * FILLER_ROWS_PER_ROUND * FILLER_VALUE_BYTES) as u64;
    assert!(
        final_wal_bytes <= BOUNDED_WAL_BYTES && final_wal_bytes < total_payload_written,
        "WAL tail was not bounded after repeated kill -9 restarts: final={final_wal_bytes}, \
         bound={BOUNDED_WAL_BYTES}, written={total_payload_written}, segments={:?}",
        wal_segments_with_sizes(&h)
    );

    expected_keys.sort();
    let recovered_keys = h
        .query_col("SELECT k FROM wal_tail_kv ORDER BY k", "k")
        .await;
    assert_eq!(
        recovered_keys, expected_keys,
        "all committed rows must survive pressure truncation and repeated kill -9 restarts"
    );

    let earliest = h
        .query_col("SELECT v FROM wal_tail_kv WHERE k = 'r0_k0'", "v")
        .await;
    assert_eq!(
        earliest,
        vec![filler.clone()],
        "row from truncated earliest segment must survive via checkpoint"
    );
    let latest = h
        .query_col("SELECT v FROM wal_tail_kv WHERE k = 'r2_k2'", "v")
        .await;
    assert_eq!(
        latest,
        vec![filler],
        "row from latest WAL tail must survive via replay"
    );
}
