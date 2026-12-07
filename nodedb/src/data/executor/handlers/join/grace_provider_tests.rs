// SPDX-License-Identifier: BUSL-1.1

use std::collections::HashSet;
use std::io::Write as _;
use std::path::{Path, PathBuf};

use nodedb_physical::physical_plan::{PhysicalPlan, QueryOp};
use nodedb_types::{Surrogate, TenantId};

use crate::bridge::envelope::{ErrorCode, Response, Status};
use crate::control::server::shared::ddl::sqlstate::error_code_to_sqlstate;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::join::{HashJoinParams, JoinParams};
use crate::data::executor::response_codec::{RowContext, encode_binary_rows, scan_rows_in_context};
use crate::data::executor::task::ExecutionTask;
use crate::types::RequestId;

fn row_map(fields: &[(&str, serde_json::Value)]) -> Vec<u8> {
    let mut map = serde_json::Map::new();
    for (k, v) in fields {
        map.insert((*k).to_string(), v.clone());
    }
    nodedb_types::json_to_msgpack(&serde_json::Value::Object(map)).expect("encode msgpack row")
}

fn insert_sparse_row(
    core: &mut CoreLoop,
    collection: &str,
    surrogate: Surrogate,
    fields: &[(&str, serde_json::Value)],
) {
    let key = nodedb_types::StorageKey::for_surrogate(surrogate);
    let msgpack = row_map(fields);
    core.sparse
        .put(0, 1, collection, &key, &msgpack, core.bitemporal_ordinal())
        .expect("sparse put");
}

fn bare_provider_plan(rows: Vec<u8>, spill_path: Option<String>) -> PhysicalPlan {
    PhysicalPlan::Query(QueryOp::ProviderScan {
        provider: None,
        rows,
        sources: Vec::new(),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        system_time: nodedb_types::SystemTimeScope::Current,
        spill_path,
    })
}

fn write_coord_spill(
    core: &CoreLoop,
    data_dir: &Path,
    name: &str,
    rows: &[Vec<u8>],
    charge_lease: bool,
) -> PathBuf {
    let spill_dir = data_dir.join("join-spill");
    std::fs::create_dir_all(&spill_dir).expect("create join-spill dir");
    let path = spill_dir.join(name);
    let mut f = std::fs::File::create(&path).expect("create coord spill file");
    let mut total_bytes: u64 = 0;
    for row in rows {
        let len = u32::try_from(row.len()).expect("row length fits u32");
        f.write_all(&len.to_le_bytes()).expect("write frame length");
        f.write_all(row).expect("write frame body");
        total_bytes += 4 + row.len() as u64;
    }
    f.flush().expect("flush coord spill file");
    if charge_lease {
        let mut lease = core.spill_quota.lease(TenantId::new(1), true);
        lease
            .try_charge(total_bytes)
            .expect("charge coord spill lease");
        core.spill_quota.register_file_lease(path.clone(), lease);
    }
    path
}

fn task_with_id(id: u64) -> ExecutionTask {
    let mut task = make_default_task();
    task.request.request_id = RequestId::new(id);
    task.request.deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    task
}

fn run_join(
    core: &mut CoreLoop,
    req_id: &mut u64,
    cols: (&str, &str),
    on: &[(String, String)],
    join_type: &str,
    inputs: (Option<&PhysicalPlan>, Option<&PhysicalPlan>),
) -> Response {
    let task = task_with_id(*req_id);
    *req_id += 1;
    core.execute_hash_join(HashJoinParams {
        join: JoinParams {
            task: &task,
            on,
            join_type,
            limit: 500,
            projection: &[],
            computed_projection_bytes: &[],
            join_filter_bytes: &[],
            post_filter_bytes: &[],
        },
        tid: 1,
        left_collection: cols.0,
        right_collection: cols.1,
        left_alias: None,
        right_alias: None,
        left_input: inputs.0,
        right_input: inputs.1,
        left_bitmap: None,
        right_bitmap: None,
        left_rls_filters: &[],
        right_rls_filters: &[],
        left_scan_filters: &[],
        right_scan_filters: &[],
    })
}

fn decode_multiset(resp: &Response, label: &str) -> Vec<Vec<u8>> {
    assert_eq!(
        resp.status,
        Status::Ok,
        "{label}: expected Status::Ok, got error {:?}",
        resp.error_code
    );
    let mut rows: Vec<Vec<u8>> = scan_rows_in_context(&resp.payload, RowContext::Flat)
        .expect("decode join rows")
        .into_iter()
        .map(|(_, bytes)| bytes)
        .collect();
    rows.sort();
    rows
}

fn collect_remaining_files(dir: &Path, out: &mut Vec<PathBuf>) {
    if !dir.exists() {
        return;
    }
    for entry in std::fs::read_dir(dir).expect("read spill dir") {
        let entry = entry.expect("spill dir entry");
        let p = entry.path();
        if p.is_dir() {
            collect_remaining_files(&p, out);
        } else {
            out.push(p);
        }
    }
}

fn assert_no_spill_files(core: &CoreLoop, data_dir: &Path) {
    let mut leftovers = Vec::new();
    collect_remaining_files(&data_dir.join("join-spill"), &mut leftovers);
    assert!(
        leftovers.is_empty(),
        "expected all join spill files cleaned, found {leftovers:?}"
    );
    assert_eq!(
        core.spill_quota.active_bytes(TenantId::new(1)),
        0,
        "spill quota active bytes must return to 0"
    );
}

fn build_side_rows(qualified_key: Option<&str>) -> Vec<Vec<u8>> {
    let pad = "p".repeat(120);
    let key_name = qualified_key.unwrap_or("k");
    let mut rows = vec![
        row_map(&[
            (key_name, serde_json::json!(1)),
            ("rv", serde_json::json!("r1_a")),
            ("rpad", serde_json::json!(pad)),
        ]),
        row_map(&[
            (key_name, serde_json::json!(1)),
            ("rv", serde_json::json!("r1_b")),
            ("rpad", serde_json::json!(pad)),
        ]),
    ];
    for k in 2..=80 {
        rows.push(row_map(&[
            (key_name, serde_json::json!(k)),
            ("rv", serde_json::json!(format!("r{k}"))),
            ("rpad", serde_json::json!(pad)),
        ]));
    }
    for k in 500..512 {
        rows.push(row_map(&[
            (key_name, serde_json::json!(k)),
            ("rv", serde_json::json!(format!("r_unmatched_{k}"))),
            ("rpad", serde_json::json!(pad)),
        ]));
    }
    rows.push(row_map(&[
        ("rv", serde_json::json!("r_missing_key")),
        ("rpad", serde_json::json!(pad)),
    ]));
    rows
}

fn seed_local_side(core: &mut CoreLoop, collection: &str, extra_offset: i64) {
    let pad = "q".repeat(120);
    let mut surr = 1u32;
    let mut put = |fields: &[(&str, serde_json::Value)]| {
        insert_sparse_row(core, collection, Surrogate::new(surr), fields);
        surr += 1;
    };
    put(&[
        ("k", serde_json::json!(1)),
        ("lv", serde_json::json!("l1_a")),
        ("lpad", serde_json::json!(pad)),
    ]);
    put(&[
        ("k", serde_json::json!(1)),
        ("lv", serde_json::json!("l1_b")),
        ("lpad", serde_json::json!(pad)),
    ]);
    for k in 2..=80 {
        put(&[
            ("k", serde_json::json!(k)),
            ("lv", serde_json::json!(format!("l{k}"))),
            ("lpad", serde_json::json!(pad)),
        ]);
    }
    for k in extra_offset..(extra_offset + 10) {
        put(&[
            ("k", serde_json::json!(k)),
            ("lv", serde_json::json!(format!("l_unmatched_{k}"))),
            ("lpad", serde_json::json!(pad)),
        ]);
    }
    put(&[
        ("lv", serde_json::json!("l_missing_key")),
        ("lpad", serde_json::json!(pad)),
    ]);
}

#[test]
fn provider_inline_and_spill_build_match_unlimited_across_join_types() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed_local_side(&mut core, "local_left", 900);

    let right_rows = build_side_rows(Some("src_r.k"));
    let right_payload = encode_binary_rows(&right_rows);
    assert!(right_payload.len() > 2_048);

    let on = vec![("k".to_string(), "k".to_string())];
    let mut req_id = 10u64;

    for jt in ["inner", "left", "right", "full", "semi", "anti"] {
        core.query_tuning.max_scan_result_bytes = 0;
        let ref_right = bare_provider_plan(right_payload.clone(), None);
        let expected = decode_multiset(
            &run_join(
                &mut core,
                &mut req_id,
                ("local_left", "src_r"),
                &on,
                jt,
                (None, Some(&ref_right)),
            ),
            &format!("ref {jt}"),
        );
        if jt == "inner" {
            // Two key=1 rows per side (4) plus 79 matched rows for 2..=80.
            assert_eq!(expected.len(), 83);
        }

        core.query_tuning.max_scan_result_bytes = 2_048;
        let inline_right = bare_provider_plan(right_payload.clone(), None);
        let inline_got = decode_multiset(
            &run_join(
                &mut core,
                &mut req_id,
                ("local_left", "src_r"),
                &on,
                jt,
                (None, Some(&inline_right)),
            ),
            &format!("inline build {jt}"),
        );
        assert_eq!(
            inline_got, expected,
            "inline ProviderScan build mismatch for {jt}"
        );
        assert_no_spill_files(&core, dir.path());

        let spill_file = write_coord_spill(
            &core,
            dir.path(),
            &format!("coord-build-{jt}.frames"),
            &right_rows,
            true,
        );
        let spilled_right =
            bare_provider_plan(Vec::new(), Some(spill_file.to_string_lossy().into_owned()));
        let spill_got = decode_multiset(
            &run_join(
                &mut core,
                &mut req_id,
                ("local_left", "src_r"),
                &on,
                jt,
                (None, Some(&spilled_right)),
            ),
            &format!("spilled build {jt}"),
        );
        assert_eq!(
            spill_got, expected,
            "spilled ProviderScan build mismatch for {jt}"
        );
        assert_no_spill_files(&core, dir.path());
    }
}

#[test]
fn provider_probe_and_both_sides_spill_match_unlimited_across_join_types() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed_local_side(&mut core, "local_right", 900);

    let left_rows = build_side_rows(Some("src_l.k"));
    let right_only_rows = build_side_rows(Some("src_r.k"));
    let left_payload = encode_binary_rows(&left_rows);
    let right_payload = encode_binary_rows(&right_only_rows);
    let on = vec![("k".to_string(), "k".to_string())];
    let mut req_id = 100u64;

    for jt in ["inner", "left", "right", "full", "semi", "anti"] {
        core.query_tuning.max_scan_result_bytes = 0;
        let ref_left = bare_provider_plan(left_payload.clone(), None);
        let expected = decode_multiset(
            &run_join(
                &mut core,
                &mut req_id,
                ("src_l", "local_right"),
                &on,
                jt,
                (Some(&ref_left), None),
            ),
            &format!("probe ref {jt}"),
        );

        core.query_tuning.max_scan_result_bytes = 2_048;
        let spill_left = write_coord_spill(
            &core,
            dir.path(),
            &format!("coord-probe-{jt}.frames"),
            &left_rows,
            true,
        );
        let probe_plan =
            bare_provider_plan(Vec::new(), Some(spill_left.to_string_lossy().into_owned()));
        let probe_got = decode_multiset(
            &run_join(
                &mut core,
                &mut req_id,
                ("src_l", "local_right"),
                &on,
                jt,
                (Some(&probe_plan), None),
            ),
            &format!("spilled probe {jt}"),
        );
        assert_eq!(
            probe_got, expected,
            "spilled ProviderScan probe mismatch for {jt}"
        );
        assert_no_spill_files(&core, dir.path());

        core.query_tuning.max_scan_result_bytes = 0;
        let ref_l2 = bare_provider_plan(left_payload.clone(), None);
        let ref_r2 = bare_provider_plan(right_payload.clone(), None);
        let ref_both = decode_multiset(
            &run_join(
                &mut core,
                &mut req_id,
                ("src_l", "src_r"),
                &on,
                jt,
                (Some(&ref_l2), Some(&ref_r2)),
            ),
            &format!("both ref {jt}"),
        );

        core.query_tuning.max_scan_result_bytes = 2_048;
        let both_l_path = write_coord_spill(
            &core,
            dir.path(),
            &format!("coord-both-l-{jt}.frames"),
            &left_rows,
            true,
        );
        let both_r_path = write_coord_spill(
            &core,
            dir.path(),
            &format!("coord-both-r-{jt}.frames"),
            &right_only_rows,
            true,
        );
        let both_l =
            bare_provider_plan(Vec::new(), Some(both_l_path.to_string_lossy().into_owned()));
        let both_r =
            bare_provider_plan(Vec::new(), Some(both_r_path.to_string_lossy().into_owned()));
        let got_both = decode_multiset(
            &run_join(
                &mut core,
                &mut req_id,
                ("src_l", "src_r"),
                &on,
                jt,
                (Some(&both_l), Some(&both_r)),
            ),
            &format!("both spill {jt}"),
        );
        assert_eq!(
            got_both, ref_both,
            "both-spilled ProviderScan mismatch {jt}"
        );
        assert_no_spill_files(&core, dir.path());
    }
}

#[test]
fn provider_grace_join_tight_spill_quota_returns_54000_and_cleans_up() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed_local_side(&mut core, "local_left", 900);

    let right_rows = build_side_rows(None);
    let right_payload = encode_binary_rows(&right_rows);
    let on = vec![("k".to_string(), "k".to_string())];
    let mut req_id = 500u64;

    core.query_tuning.max_scan_result_bytes = 2_048;
    // Allow initial build buffer, then fail mid-partition spill (total build > 15 KiB).
    core.spill_quota.set_tenant_limit(TenantId::new(1), 512);

    let inline_right = bare_provider_plan(right_payload.clone(), None);
    let err_inline = run_join(
        &mut core,
        &mut req_id,
        ("local_left", "src_r"),
        &on,
        "inner",
        (None, Some(&inline_right)),
    );
    assert_eq!(err_inline.status, Status::Error);
    let code = err_inline.error_code.as_deref().expect("error code");
    assert!(
        matches!(code, ErrorCode::ExecutionLimitExceeded { .. }),
        "got {code:?}"
    );
    assert_eq!(error_code_to_sqlstate(code).1, "54000");
    assert_no_spill_files(&core, dir.path());

    // Coordinator spill file + partition spill fail with 54000 and clean both.
    let coord_len: u64 = right_rows.iter().map(|r| 4 + r.len() as u64).sum();
    core.spill_quota
        .set_tenant_limit(TenantId::new(1), coord_len + 256);
    let spill_path = write_coord_spill(
        &core,
        dir.path(),
        "coord-quota-fail.frames",
        &right_rows,
        true,
    );
    let spill_plan =
        bare_provider_plan(Vec::new(), Some(spill_path.to_string_lossy().into_owned()));
    let err_spill = run_join(
        &mut core,
        &mut req_id,
        ("local_left", "src_r"),
        &on,
        "inner",
        (None, Some(&spill_plan)),
    );
    assert_eq!(err_spill.status, Status::Error);
    let spill_code = err_spill.error_code.as_deref().expect("spill error code");
    assert!(matches!(
        spill_code,
        ErrorCode::ExecutionLimitExceeded { .. }
    ));
    assert_eq!(error_code_to_sqlstate(spill_code).1, "54000");
    assert_no_spill_files(&core, dir.path());

    // budget == 0 stays unlimited (no partition spill dir created even under cap).
    core.query_tuning.max_scan_result_bytes = 0;
    let unlim_right = bare_provider_plan(right_payload, None);
    let ok = run_join(
        &mut core,
        &mut req_id,
        ("local_left", "src_r"),
        &on,
        "inner",
        (None, Some(&unlim_right)),
    );
    assert_eq!(decode_multiset(&ok, "unlimited budget").len(), 83);
    let core_spill = dir.path().join("join-spill").join("core-0");
    let entries: HashSet<PathBuf> = if core_spill.exists() {
        std::fs::read_dir(&core_spill)
            .expect("read core-0 spill")
            .filter_map(|e| e.ok().map(|v| v.path()))
            .collect()
    } else {
        HashSet::new()
    };
    assert!(entries.is_empty(), "expected no spill dirs with budget=0");
    assert_no_spill_files(&core, dir.path());
}
