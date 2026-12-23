// SPDX-License-Identifier: BUSL-1.1

//! Regression guard for NodeDB-Lab/nodedb#447: pgwire simple-query
//! `RETURNING` statements must emit the DML command tag (`INSERT 0 <n>`,
//! `UPDATE <n>`, `DELETE <n>`, `UPSERT <n>`) and never emit a trailing `OK`
//! tag from derived side-effect tasks (such as `MATERIALIZED_SUM` balance
//! moves), plus earlier statements' tags before an error.

use futures::StreamExt;
use nodedb_types::id::DatabaseId;
use tokio_postgres::SimpleQueryMessage;

use crate::harness::TestServer;
use crate::harness::raw_pgwire::{RawPgConn, command_tags};

const CO_RESIDENT: (&str, &str) = ("ret447_uo_accounts", "ret447_uo_entries_195");
const CROSS_SHARD: (&str, &str) = ("ret447_ptv_acct", "ret447_ptv_post");

fn vshard(name: &str) -> u32 {
    nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, name)
        .vshard()
        .as_u32()
}

fn data_row_count(messages: &[(u8, Vec<u8>)]) -> usize {
    messages.iter().filter(|(tag, _)| *tag == b'D').count()
}

async fn sum_pair(server: &TestServer, target: &str, source: &str) {
    server
        .exec(&format!(
            "CREATE COLLECTION {target} (id TEXT PRIMARY KEY, owner TEXT) \
             WITH (engine='document_strict')"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "CREATE COLLECTION {source} (id TEXT PRIMARY KEY, account_id TEXT, amount DECIMAL) \
             WITH (engine='document_strict')"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "ALTER COLLECTION {target} ADD COLUMN balance DECIMAL \
             MATERIALIZED_SUM SOURCE {source} \
             ON {source}.account_id = {target}.id VALUE {source}.amount"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "INSERT INTO {target} (id, owner, balance) VALUES ('acc', 'alice', '0')"
        ))
        .await
        .unwrap();
    server
        .exec(&format!(
            "INSERT INTO {source} (id, account_id, amount) VALUES ('e0', 'acc', '10')"
        ))
        .await
        .unwrap();
}

#[test]
fn pairs_cover_co_resident_and_cross_shard_paths() {
    assert_eq!(vshard(CO_RESIDENT.0), vshard(CO_RESIDENT.1));
    assert_ne!(vshard(CROSS_SHARD.0), vshard(CROSS_SHARD.1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plain_table_returning_emits_dml_command_tags_with_no_trailing_ok() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION plain_447 (id TEXT PRIMARY KEY, v INT) WITH (engine='document_strict')")
        .await
        .unwrap();

    let mut conn = RawPgConn::connect(server.pg_port, "nodedb", "default").await;

    let multi_row_insert = conn
        .simple_query("INSERT INTO plain_447 (id, v) VALUES ('a', 10), ('b', 20) RETURNING id")
        .await;
    assert_eq!(data_row_count(&multi_row_insert), 2);
    assert_eq!(
        command_tags(&multi_row_insert),
        vec!["INSERT 0 2".to_string()]
    );

    let batch = conn
        .simple_query(
            "INSERT INTO plain_447 (id, v) VALUES ('c', 30) RETURNING id; \
             UPDATE plain_447 SET v = v + 5 WHERE id = 'c' RETURNING v; \
             DELETE FROM plain_447 WHERE id = 'a' RETURNING id",
        )
        .await;
    assert_eq!(data_row_count(&batch), 3);
    assert_eq!(
        command_tags(&batch),
        vec![
            "INSERT 0 1".to_string(),
            "UPDATE 1".to_string(),
            "DELETE 1".to_string(),
        ]
    );

    let upsert = conn
        .simple_query("UPSERT INTO plain_447 (id, v) VALUES ('d', 40) RETURNING id")
        .await;
    assert_eq!(data_row_count(&upsert), 1);
    assert_eq!(command_tags(&upsert), vec!["UPSERT 1".to_string()]);

    let obj_insert = conn
        .simple_query("INSERT INTO plain_447 { id: 'e', v: 50 } RETURNING id")
        .await;
    assert_eq!(data_row_count(&obj_insert), 1);
    assert_eq!(command_tags(&obj_insert), vec!["INSERT 0 1".to_string()]);

    let on_conflict = conn
        .simple_query(
            "INSERT INTO plain_447 (id, v) VALUES ('c', 0) \
             ON CONFLICT (id) DO UPDATE SET v = 99 RETURNING v",
        )
        .await;
    assert_eq!(data_row_count(&on_conflict), 1);
    assert_eq!(command_tags(&on_conflict), vec!["INSERT 0 1".to_string()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn materialized_sum_returning_emits_dml_tags_with_no_trailing_ok() {
    let server = TestServer::start().await;
    let mut conn = RawPgConn::connect(server.pg_port, "nodedb", "default").await;

    for (target, source) in [CO_RESIDENT, CROSS_SHARD] {
        sum_pair(&server, target, source).await;

        let autocommit = conn
            .simple_query(&format!(
                "INSERT INTO {source} (id, account_id, amount) VALUES ('e1', 'acc', '4') RETURNING id; \
                 UPDATE {source} SET amount = '7' WHERE id = 'e1' RETURNING amount"
            ))
            .await;
        assert_eq!(data_row_count(&autocommit), 2);
        assert_eq!(
            command_tags(&autocommit),
            vec!["INSERT 0 1".to_string(), "UPDATE 1".to_string()],
            "autocommit RETURNING on sum source {source} must emit DML tags only, zero trailing OK"
        );

        let txn_block = conn
            .simple_query(&format!(
                "BEGIN; \
                 INSERT INTO {source} (id, account_id, amount) VALUES ('e2', 'acc', '3') RETURNING id; \
                 DELETE FROM {source} WHERE id = 'e0' RETURNING id; \
                 COMMIT"
            ))
            .await;
        assert_eq!(data_row_count(&txn_block), 2);
        assert_eq!(
            command_tags(&txn_block),
            vec![
                "BEGIN".to_string(),
                "INSERT 0 1".to_string(),
                "DELETE 1".to_string(),
                "COMMIT".to_string(),
            ],
            "in-block RETURNING on sum source {source} must emit DML tags only, zero trailing OK"
        );

        let balance = server
            .query_text(&format!("SELECT balance FROM {target} WHERE id = 'acc'"))
            .await
            .unwrap();
        assert_eq!(balance, vec!["10".to_string()]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn simple_query_emits_earlier_returning_tag_before_later_error() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION err_ret_447 (id TEXT PRIMARY KEY, v INT) WITH (engine='document_strict')")
        .await
        .unwrap();

    let stream = server
        .client
        .simple_query_raw(
            "INSERT INTO err_ret_447 (id, v) VALUES ('r1', 1) RETURNING id; \
             SELECT id FROM missing_447",
        )
        .await
        .expect("simple_query_raw");
    let mut stream = Box::pin(stream);
    let mut events = Vec::new();
    while let Some(item) = stream.next().await {
        match item {
            Ok(SimpleQueryMessage::Row(_)) => events.push("row".to_string()),
            Ok(SimpleQueryMessage::CommandComplete(n)) => events.push(format!("tag:{n}")),
            Ok(_) => {}
            Err(e) => {
                let code = e
                    .as_db_error()
                    .expect("DbError expected")
                    .code()
                    .code()
                    .to_string();
                events.push(format!("err:{code}"));
                break;
            }
        }
    }
    assert_eq!(
        events,
        vec![
            "row".to_string(),
            "tag:1".to_string(),
            "err:42P01".to_string()
        ]
    );
}
