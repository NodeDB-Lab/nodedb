// SPDX-License-Identifier: BUSL-1.1

//! Real process-kill (`kill -9`) crash recovery for spilled large statements
//! (`INSERT ... SELECT`, `MERGE`), interrupted `BEGIN` transactions, orphan
//! spill cleanup under `txn-spill/`, and atomic vs interrupted multi-chunk
//! `COPY <array> FROM STDIN`.

mod crash_harness;

use std::collections::HashMap;
use std::path::Path;
use std::time::{Duration, Instant};

use bytes::Bytes;
use crash_harness::CrashHarness;
use futures::SinkExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const NO_CHECKPOINT_SECS: &str = "3600";
const SCAN_BUDGET_BYTES: usize = 64 * 1024;
const OVERLAY_BUDGET_BYTES: usize = 16 * 1024;
const PAGE_ROWS: usize = 4_096;
const SIDE: u64 = 256;
const ARRAY_COPY_ROWS: u64 = 40_000;

fn harness() -> CrashHarness {
    let h = CrashHarness::new().with_env("NODEDB_CHECKPOINT_INTERVAL_SECS", NO_CHECKPOINT_SECS);
    let config = h.data_dir().join("spill_crash.toml");
    std::fs::write(
        &config,
        format!(
            "[tuning.query]\n\
             max_scan_result_bytes = {SCAN_BUDGET_BYTES}\n\
             max_txn_overlay_bytes = {OVERLAY_BUDGET_BYTES}\n"
        ),
    )
    .expect("write spill crash config");
    let path = config.to_string_lossy().to_string();
    h.with_env("NODEDB_CONFIG", &path)
}

async fn connect_pg(h: &CrashHarness) -> (tokio_postgres::Client, tokio::task::JoinHandle<()>) {
    let (client, connection) = tokio_postgres::connect(&h.pgwire_conn_str(), tokio_postgres::NoTls)
        .await
        .expect("pgwire connect");
    let handle = tokio::spawn(async move {
        let _ = connection.await;
    });
    (client, handle)
}

async fn simple_rows(client: &tokio_postgres::Client, sql: &str) -> Vec<Vec<String>> {
    let msgs = client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    msgs.into_iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| row.get(i).unwrap_or("").to_string())
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

async fn simple_named_rows(
    client: &tokio_postgres::Client,
    sql: &str,
) -> Vec<HashMap<String, String>> {
    let msgs = client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    msgs.into_iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(row) => {
                let mut map = HashMap::with_capacity(row.len());
                for (i, col) in row.columns().iter().enumerate() {
                    map.insert(col.name().to_string(), row.get(i).unwrap_or("").to_string());
                }
                Some(map)
            }
            _ => None,
        })
        .collect()
}

async fn count_of(client: &tokio_postgres::Client, coll: &str) -> usize {
    let rows = simple_rows(client, &format!("SELECT COUNT(*) FROM {coll}")).await;
    assert_eq!(rows.len(), 1, "COUNT(*) on {coll}: {rows:?}");
    rows[0][0]
        .parse()
        .unwrap_or_else(|_| panic!("COUNT(*) on {coll} not a number: {:?}", rows[0]))
}

async fn seed_rows(
    client: &tokio_postgres::Client,
    coll: &str,
    range: std::ops::Range<usize>,
    n_offset: usize,
    tag: &str,
) {
    let pad = "x".repeat(48);
    let mut start = range.start;
    while start < range.end {
        let end = (start + 250).min(range.end);
        let values: Vec<String> = (start..end)
            .map(|i| format!("('r{i:05}', {}, '{tag}', '{pad}')", i + n_offset))
            .collect();
        client
            .simple_query(&format!(
                "INSERT INTO {coll} (id, n, tag, b) VALUES {}",
                values.join(", ")
            ))
            .await
            .unwrap_or_else(|e| panic!("seed {coll}: {e}"));
        start = end;
    }
}

fn dir_has_files(root: &Path) -> bool {
    let Ok(entries) = std::fs::read_dir(root) else {
        return false;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_file() || (path.is_dir() && dir_has_files(&path)) {
            return true;
        }
    }
    false
}

fn assert_no_spill_artifacts(spill_root: &Path) {
    if !spill_root.exists() {
        return;
    }
    let entries: Vec<_> = std::fs::read_dir(spill_root)
        .unwrap_or_else(|e| panic!("read_dir {}: {e}", spill_root.display()))
        .collect();
    assert!(
        entries.is_empty(),
        "orphan spill entries remain under {} after restart: {entries:?}",
        spill_root.display()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn spilled_committed_statements_survive_kill_9_and_orphans_are_swept() {
    let mut h = harness();
    h.spawn();
    h.wait_ready();

    let (client, conn) = connect_pg(&h).await;
    for coll in ["sp_src", "sp_is_dst", "sp_m_tgt", "sp_m_src", "sp_uncomm"] {
        client
            .simple_query(&format!(
                "CREATE COLLECTION {coll} (id TEXT PRIMARY KEY, n INT, tag TEXT, b TEXT)"
            ))
            .await
            .unwrap_or_else(|e| panic!("CREATE COLLECTION {coll}: {e}"));
    }

    let is_count = PAGE_ROWS + 404; // 4_500 rows > 1 scan page, > 64 KiB scan, >> 16 KiB overlay
    seed_rows(&client, "sp_src", 0..is_count, 0, "src").await;
    let copied = client
        .execute(
            "INSERT INTO sp_is_dst (id, n, tag, b) SELECT id, n, tag, b FROM sp_src",
            &[],
        )
        .await
        .expect("spilled INSERT ... SELECT");
    assert_eq!(copied, is_count as u64);

    let src_end = PAGE_ROWS + 500; // 4_596
    seed_rows(&client, "sp_m_tgt", 0..1_000, 0, "orig").await;
    seed_rows(&client, "sp_m_src", 0..750, 10_000, "src").await;
    seed_rows(&client, "sp_m_src", 1_000..src_end, 10_000, "src").await;
    let merged = client
        .execute(
            "MERGE INTO sp_m_tgt t \
             USING sp_m_src s ON t.id = s.id \
             WHEN MATCHED AND n >= 500 THEN DELETE \
             WHEN MATCHED THEN UPDATE SET n = s.n, tag = 'merged_upd', b = s.b \
             WHEN NOT MATCHED THEN INSERT (id, n, tag, b) VALUES (s.id, s.n, 'merged_ins', s.b) \
             WHEN NOT MATCHED BY SOURCE THEN DELETE",
            &[],
        )
        .await
        .expect("spilled MERGE");
    let expected_surviving = 500 + (src_end - 1_000);
    assert_eq!(merged, (500 + 250 + 250 + (src_end - 1_000)) as u64);
    drop(client);
    conn.abort();

    // Leave an uncommitted spilled BEGIN; INSERT ... SELECT in-flight, plus an orphan spill file.
    let (in_flight_client, in_flight_conn) = connect_pg(&h).await;
    in_flight_client
        .simple_query("BEGIN")
        .await
        .expect("BEGIN uncommitted");
    in_flight_client
        .simple_query(
            "INSERT INTO sp_uncomm (id, n, tag, b) SELECT id, n, tag, b FROM sp_src WHERE n < 800",
        )
        .await
        .expect("in-flight spilled INSERT ... SELECT");

    let core0_spill = h.data_dir().join("txn-spill").join("core-0");
    assert!(
        dir_has_files(&core0_spill),
        "expected spilled files in {} before kill -9",
        core0_spill.display()
    );
    let orphan_dir = core0_spill.join("orphan-999");
    std::fs::create_dir_all(&orphan_dir).expect("create orphan dir");
    std::fs::write(orphan_dir.join("orphan.spill"), b"orphan").expect("write orphan file");

    h.kill_9();
    drop(in_flight_client);
    in_flight_conn.abort();
    h.reopen();

    assert_no_spill_artifacts(&h.data_dir().join("txn-spill"));

    let (post, post_conn) = connect_pg(&h).await;
    assert_eq!(
        count_of(&post, "sp_uncomm").await,
        0,
        "interrupted BEGIN block must leave 0 rows visible"
    );

    // Verify every committed row in bounded slices (< 64 KiB scan budget).
    let extra_is = simple_rows(
        &post,
        &format!("SELECT id FROM sp_is_dst WHERE id >= 'r{is_count:05}'"),
    )
    .await;
    assert!(
        extra_is.is_empty(),
        "unexpected rows beyond is_count in sp_is_dst: {extra_is:?}"
    );
    let extra_m = simple_rows(
        &post,
        &format!("SELECT id FROM sp_m_tgt WHERE id >= 'r{src_end:05}'"),
    )
    .await;
    assert!(
        extra_m.is_empty(),
        "unexpected rows beyond src_end in sp_m_tgt: {extra_m:?}"
    );
    let mut got_is = Vec::with_capacity(is_count);
    for lo in (0..is_count).step_by(250) {
        let hi = lo + 250;
        let mut slice = simple_rows(
            &post,
            &format!("SELECT id, n FROM sp_is_dst WHERE id >= 'r{lo:05}' AND id < 'r{hi:05}'"),
        )
        .await;
        got_is.append(&mut slice);
    }
    got_is.sort_by(|a, b| a[0].cmp(&b[0]));
    let expected_is: Vec<Vec<String>> = (0..is_count)
        .map(|i| vec![format!("r{i:05}"), i.to_string()])
        .collect();
    assert_eq!(got_is, expected_is);

    let deleted_gap = simple_rows(
        &post,
        "SELECT id FROM sp_m_tgt WHERE id >= 'r00500' AND id < 'r01000'",
    )
    .await;
    assert!(
        deleted_gap.is_empty(),
        "MERGE-deleted range must remain empty after crash: {deleted_gap:?}"
    );

    let mut got_m = Vec::with_capacity(expected_surviving);
    for lo in (0..src_end).step_by(250) {
        let hi = lo + 250;
        let mut slice = simple_rows(
            &post,
            &format!("SELECT id, n, tag FROM sp_m_tgt WHERE id >= 'r{lo:05}' AND id < 'r{hi:05}'"),
        )
        .await;
        got_m.append(&mut slice);
    }
    got_m.sort_by(|a, b| a[0].cmp(&b[0]));
    let expected_m: Vec<Vec<String>> = (0..500)
        .map(|i| {
            vec![
                format!("r{i:05}"),
                (i + 10_000).to_string(),
                "merged_upd".to_owned(),
            ]
        })
        .chain((1_000..src_end).map(|i| {
            vec![
                format!("r{i:05}"),
                (i + 10_000).to_string(),
                "merged_ins".to_owned(),
            ]
        }))
        .collect();
    assert_eq!(got_m, expected_m);

    drop(post);
    post_conn.abort();
}

fn band(y: u64, x: u64, k: u64) -> f64 {
    ((y * SIDE + x) * k) as f64 + 0.5
}

fn scene_csv(rows: u64) -> String {
    let mut csv = String::with_capacity(rows as usize * 40);
    for i in 0..rows {
        let (y, x) = (i / SIDE, i % SIDE);
        csv.push_str(&format!(
            "{y},{x},{},{},{}\n",
            band(y, x, 1),
            band(y, x, 2),
            band(y, x, 3)
        ));
    }
    csv
}

async fn array_count(client: &tokio_postgres::Client, name: &str) -> u64 {
    let rows = simple_named_rows(
        client,
        &format!("SELECT * FROM ARRAY_AGG('{name}', 'b1', 'count')"),
    )
    .await;
    let Some(text) = rows.first().and_then(|r| r.get("result")) else {
        return 0;
    };
    if text.is_empty() {
        return 0;
    }
    text.parse::<f64>()
        .unwrap_or_else(|_| panic!("ARRAY_AGG count '{text}' is not a number")) as u64
}

async fn fetch_metric(http_port: u16, token: &str, name: &str) -> u64 {
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", http_port))
        .await
        .expect("connect to /metrics");
    let req = format!(
        "GET /metrics HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"
    );
    stream
        .write_all(req.as_bytes())
        .await
        .expect("write metrics request");
    let mut body = String::new();
    stream
        .read_to_string(&mut body)
        .await
        .expect("read metrics");
    for line in body.lines() {
        if let Some(rest) = line.strip_prefix(name)
            && rest.starts_with(' ')
            && let Ok(v) = rest.trim().parse::<u64>()
        {
            return v;
        }
    }
    panic!("metric {name} not found in /metrics response: {body}");
}

async fn poll_overlay_spilled(
    h: &CrashHarness,
    token: &str,
    spill_dir: &Path,
    deadline: Duration,
) -> (u64, bool) {
    let start = Instant::now();
    loop {
        let active = fetch_metric(h.http_port, token, "nodedb_active_txn_overlays").await;
        let spilled = dir_has_files(spill_dir);
        if (active > 0 && spilled) || start.elapsed() >= deadline {
            return (active, spilled);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn atomic_array_copy_survives_kill_9_while_interrupted_copy_rolls_back() {
    let mut h = harness();
    h.spawn();
    h.wait_ready();

    let (client, conn) = connect_pg(&h).await;
    for (name, tile) in [("arr_committed", 64), ("arr_interrupted", 256)] {
        client
            .simple_query(&format!(
                "CREATE ARRAY {name} \
                 DIMS (y INT64 [0..255], x INT64 [0..255]) \
                 ATTRS (b1 FLOAT64, b2 FLOAT64, b3 FLOAT64) \
                 TILE_EXTENTS ({tile}, {tile})"
            ))
            .await
            .unwrap_or_else(|e| panic!("CREATE ARRAY {name}: {e}"));
    }

    let data = scene_csv(ARRAY_COPY_ROWS);
    let sink = client
        .copy_in::<_, Bytes>("COPY arr_committed FROM STDIN WITH (FORMAT csv)")
        .await
        .expect("open committed COPY");
    let mut sink = std::pin::pin!(sink);
    for part in data.as_bytes().chunks(512 * 1024) {
        sink.as_mut()
            .send(Bytes::copy_from_slice(part))
            .await
            .expect("send committed CopyData");
    }
    let loaded = sink.as_mut().finish().await.expect("finish committed COPY");
    assert_eq!(loaded, ARRAY_COPY_ROWS);
    assert_eq!(array_count(&client, "arr_committed").await, ARRAY_COPY_ROWS);
    let token = h
        .query_col("CREATE API KEY FOR nodedb", "api_key")
        .await
        .into_iter()
        .next()
        .expect("CREATE API KEY returns token");
    drop(client);
    conn.abort();

    // Start a second multi-chunk COPY on its own connection and kill -9 mid-stream.
    let (copy_client, copy_conn) = connect_pg(&h).await;
    let copy_sink = copy_client
        .copy_in::<_, Bytes>("COPY arr_interrupted FROM STDIN WITH (FORMAT csv)")
        .await
        .expect("open interrupted COPY");
    let mut copy_sink = Box::pin(copy_sink);
    for part in data.as_bytes().chunks(512 * 1024) {
        copy_sink
            .as_mut()
            .send(Bytes::copy_from_slice(part))
            .await
            .expect("send interrupted CopyData");
    }
    copy_sink
        .as_mut()
        .flush()
        .await
        .expect("flush interrupted CopyData");

    let core0_spill = h.data_dir().join("txn-spill").join("core-0");
    let (active, spilled) =
        poll_overlay_spilled(&h, &token, &core0_spill, Duration::from_secs(5)).await;
    assert!(
        active > 0,
        "chunk 1 must materialize ArrayTxnOverlay before kill -9"
    );
    assert!(
        spilled,
        "expected spilled ArrayTxnOverlay files under {} before kill -9",
        core0_spill.display()
    );

    h.kill_9();
    drop(copy_sink);
    drop(copy_client);
    copy_conn.abort();
    h.reopen();

    assert_no_spill_artifacts(&h.data_dir().join("txn-spill"));

    let (post, post_conn) = connect_pg(&h).await;
    assert_eq!(
        array_count(&post, "arr_committed").await,
        ARRAY_COPY_ROWS,
        "committed multi-chunk COPY must survive kill -9"
    );
    assert_eq!(
        array_count(&post, "arr_interrupted").await,
        0,
        "interrupted COPY must leave 0 cells after kill -9"
    );

    for row_y in [0u64, 64, 156] {
        let rows = simple_named_rows(
            &post,
            &format!(
                "SELECT * FROM ARRAY_SLICE(\
                 'arr_committed', '{{\"y\":[{row_y},{row_y}],\"x\":[0,15]}}', '*', 100)"
            ),
        )
        .await;
        assert_eq!(rows.len(), 16, "row y={row_y} slice len");
        for row in rows {
            let y: u64 = row["y"].parse::<f64>().expect("y") as u64;
            let x: u64 = row["x"].parse::<f64>().expect("x") as u64;
            assert_eq!(y, row_y);
            for (k, col) in [(1u64, "b1"), (2, "b2"), (3, "b3")] {
                let got: f64 = row[col].parse().expect(col);
                assert_eq!(got, band(y, x, k), "cell ({y}, {x}) {col}");
            }
        }
    }

    drop(post);
    post_conn.abort();
}
