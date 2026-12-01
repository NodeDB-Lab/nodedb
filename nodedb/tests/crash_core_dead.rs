// SPDX-License-Identifier: BUSL-1.1

//! An unexpected panic on a Data Plane core thread outside `catch_unwind` must
//! be reaped by the Control Plane core-liveness monitor, latch into
//! `CoreFailStops`, and flip `/healthz` to 503 `data_plane_core_fail_stopped`
//! without flapping back to 200.
//!
//! Requires `--features failpoints`.

#![cfg(feature = "failpoints")]

mod crash_harness;

use std::time::{Duration, Instant};

use crash_harness::CrashHarness;

/// Maximum time allowed for the 500ms core-liveness monitor to reap the dead
/// core thread and surface 503 on `/healthz`.
const DEAD_CORE_DETECT_DEADLINE: Duration = Duration::from_secs(5);

/// Subsequent `/healthz` polls to verify the 503 state stays latched (6s total,
/// spanning past the 5s core-stall sampling window as well).
const LATCH_POLL_COUNT: usize = 12;
const LATCH_POLL_INTERVAL: Duration = Duration::from_millis(500);

fn parse_healthz(resp: &str) -> Option<(u16, serde_json::Value)> {
    let (head, body) = resp.split_once("\r\n\r\n")?;
    let status_line = head.lines().next()?;
    let code = status_line.split_whitespace().nth(1)?.parse::<u16>().ok()?;
    let json = sonic_rs::from_str::<serde_json::Value>(body).ok()?;
    Some((code, json))
}

fn assert_fail_stopped_body(code: u16, body: &serde_json::Value, raw: &str) {
    assert_eq!(code, 503, "expected HTTP 503, got:\n{raw}");
    assert_eq!(
        body["status"], "degraded",
        "expected degraded status in:\n{raw}"
    );
    assert_eq!(
        body["reason"], "data_plane_core_fail_stopped",
        "expected data_plane_core_fail_stopped reason in:\n{raw}"
    );
    assert_eq!(
        body["cause"], "thread_panicked",
        "expected thread_panicked cause in:\n{raw}"
    );
    assert_eq!(body["core_id"], 0, "expected core_id 0 in:\n{raw}");
    assert_eq!(
        body["stopped_cores"], 1,
        "expected stopped_cores 1 in:\n{raw}"
    );
    assert!(
        body["error"]
            .as_str()
            .is_some_and(|e| e.contains("failpoint: data_core::fatal_panic")),
        "expected fatal_panic failpoint detail in error field:\n{raw}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn dead_core_flips_healthz_to_503_and_latches() {
    let mut h = CrashHarness::new();
    let trigger = h.data_dir().join("trigger-core0-panic");

    h.set_env("NODEDB_DATA_PLANE_CORES", "2");
    h.set_env(
        "NODEDB_FAILPOINTS",
        &format!("data_core::fatal_panic=wait_file({})", trigger.display()),
    );
    h.spawn();
    h.wait_ready();

    let initial = crash_harness::fetch_healthz(h.http_port)
        .expect("/healthz must respond immediately after wait_ready");
    let (initial_code, _) = parse_healthz(&initial)
        .unwrap_or_else(|| panic!("unparseable initial /healthz response:\n{initial}"));
    assert_eq!(
        initial_code, 200,
        "expected /healthz 200 before triggering core panic:\n{initial}"
    );

    std::fs::write(&trigger, b"panic").expect("write fatal panic trigger file");

    let start = Instant::now();
    let mut last = String::new();
    let (detected_raw, detected_code, detected_body) = loop {
        if let Some(resp) = crash_harness::fetch_healthz(h.http_port) {
            if let Some((code, body)) = parse_healthz(&resp)
                && code == 503
                && body["reason"] == "data_plane_core_fail_stopped"
            {
                break (resp, code, body);
            }
            last = resp;
        }
        assert!(
            start.elapsed() < DEAD_CORE_DETECT_DEADLINE,
            "/healthz did not transition to 503 data_plane_core_fail_stopped within {:?}; \
             last response:\n{last}\n{}{}",
            DEAD_CORE_DETECT_DEADLINE,
            h.keep_data_dir_note(),
            crash_harness::diagnostics::log_tail_section(&h.server_log()),
        );
        std::thread::sleep(Duration::from_millis(100));
    };
    assert_fail_stopped_body(detected_code, &detected_body, &detected_raw);

    for poll in 0..LATCH_POLL_COUNT {
        std::thread::sleep(LATCH_POLL_INTERVAL);
        let resp = crash_harness::fetch_healthz(h.http_port).unwrap_or_else(|| {
            panic!(
                "/healthz stopped responding on latch poll {poll}\n{}",
                crash_harness::diagnostics::log_tail_section(&h.server_log()),
            )
        });
        let (code, body) = parse_healthz(&resp).unwrap_or_else(|| {
            panic!("unparseable /healthz response on latch poll {poll}:\n{resp}")
        });
        assert_fail_stopped_body(code, &body, &resp);
    }
}
