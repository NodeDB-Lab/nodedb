// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying that conditional expressions over typed aggregates
//! (such as `coalesce(max(ts), '2024-02-02')`) coerce untyped fallback string
//! literals to the aggregate's PostgreSQL type and advertise the typed OID on
//! the pgwire `RowDescription` for both empty and populated tables.

use crate::harness::TestServer;
use crate::harness::raw_pgwire::RawPgConn;

const OID_TIMESTAMP: u32 = 1114;
const OID_TIMESTAMPTZ: u32 = 1184;
const ENGINES: [&str; 4] = ["document_strict", "document_schemaless", "columnar", "kv"];

fn read_cstr(body: &[u8], pos: &mut usize) -> String {
    let start = *pos;
    while body[*pos] != 0 {
        *pos += 1;
    }
    let s = String::from_utf8_lossy(&body[start..*pos]).into_owned();
    *pos += 1;
    s
}

fn read_i16(body: &[u8], pos: &mut usize) -> i16 {
    let v = i16::from_be_bytes([body[*pos], body[*pos + 1]]);
    *pos += 2;
    v
}

fn read_i32(body: &[u8], pos: &mut usize) -> i32 {
    let v = i32::from_be_bytes([body[*pos], body[*pos + 1], body[*pos + 2], body[*pos + 3]]);
    *pos += 4;
    v
}

async fn raw_simple_query(port: u16, sql: &str) -> (Vec<u32>, Vec<Vec<Option<String>>>) {
    let mut conn = RawPgConn::connect(port, "nodedb", "default").await;
    let messages = conn.simple_query(sql).await;
    let mut oids = Vec::new();
    let mut rows = Vec::new();
    for (tag, body) in messages {
        match tag {
            b'T' => {
                let mut pos = 0usize;
                let n = read_i16(&body, &mut pos);
                for _ in 0..n {
                    let _name = read_cstr(&body, &mut pos);
                    let _table_oid = read_i32(&body, &mut pos);
                    let _col = read_i16(&body, &mut pos);
                    let type_oid = read_i32(&body, &mut pos) as u32;
                    let _type_len = read_i16(&body, &mut pos);
                    let _type_mod = read_i32(&body, &mut pos);
                    let _format = read_i16(&body, &mut pos);
                    oids.push(type_oid);
                }
            }
            b'D' => {
                let mut pos = 0usize;
                let n = read_i16(&body, &mut pos);
                let mut row = Vec::with_capacity(n as usize);
                for _ in 0..n {
                    let flen = read_i32(&body, &mut pos);
                    if flen < 0 {
                        row.push(None);
                    } else {
                        let flen = flen as usize;
                        row.push(Some(
                            String::from_utf8_lossy(&body[pos..pos + flen]).into_owned(),
                        ));
                        pos += flen;
                    }
                }
                rows.push(row);
            }
            _ => {}
        }
    }
    (oids, rows)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn coalesce_max_timestamp_preserves_oid_and_pg_format() {
    let server = TestServer::start().await;

    for engine in ENGINES {
        let tbl = format!("cmts_{engine}");
        // Schemaless and columnar collections advertise a declared
        // TIMESTAMPTZ column as TIMESTAMP.
        let (tstz_oid, zone) = match engine {
            "document_schemaless" | "columnar" => (OID_TIMESTAMP, ""),
            _ => (OID_TIMESTAMPTZ, "+00"),
        };
        server
            .exec(&format!(
                "CREATE COLLECTION {tbl} (id INT PRIMARY KEY, g TEXT, ts TIMESTAMP, tstz TIMESTAMPTZ) \
                 WITH (engine = '{engine}')"
            ))
            .await
            .expect("create table");

        // Empty table: fallback string literal coerces to Timestamp / Timestamptz.
        let (oids, rows) = raw_simple_query(
            server.pg_port,
            &format!(
                "SELECT coalesce(max(ts), '2024-02-02'), coalesce(max(tstz), '2024-02-02') FROM {tbl}"
            ),
        )
        .await;
        assert_eq!(oids, vec![OID_TIMESTAMP, tstz_oid], "{engine} empty oids");
        assert_eq!(
            rows,
            vec![vec![
                Some("2024-02-02 00:00:00".to_string()),
                Some(format!("2024-02-02 00:00:00{zone}")),
            ]],
            "{engine} empty rows"
        );

        server
            .exec(&format!(
                "INSERT INTO {tbl} (id, g, ts, tstz) VALUES \
                 (1, 'a', TIMESTAMP '2024-01-01 05:00:00', TIMESTAMPTZ '2024-01-01 05:00:00+00'), \
                 (2, 'b', NULL, NULL)"
            ))
            .await
            .expect("insert");

        // Populated ungrouped aggregate: formatted as PG timestamp, not raw ISO-8601.
        let (oids, rows) = raw_simple_query(
            server.pg_port,
            &format!(
                "SELECT coalesce(max(ts), '2024-02-02'), coalesce(max(tstz), '2024-02-02') FROM {tbl}"
            ),
        )
        .await;
        assert_eq!(oids, vec![OID_TIMESTAMP, tstz_oid], "{engine} filled oids");
        assert_eq!(
            rows,
            vec![vec![
                Some("2024-01-01 05:00:00".to_string()),
                Some(format!("2024-01-01 05:00:00{zone}")),
            ]],
            "{engine} filled rows"
        );

        // Grouped query with one non-null group and one NULL group.
        let (oids, rows) = raw_simple_query(
            server.pg_port,
            &format!("SELECT g, coalesce(max(ts), '2024-02-02') FROM {tbl} GROUP BY g ORDER BY g"),
        )
        .await;
        assert_eq!(oids[1], OID_TIMESTAMP, "{engine} grouped oid");
        assert_eq!(
            rows,
            vec![
                vec![
                    Some("a".to_string()),
                    Some("2024-01-01 05:00:00".to_string())
                ],
                vec![
                    Some("b".to_string()),
                    Some("2024-02-02 00:00:00".to_string())
                ],
            ],
            "{engine} grouped rows"
        );
    }
}
