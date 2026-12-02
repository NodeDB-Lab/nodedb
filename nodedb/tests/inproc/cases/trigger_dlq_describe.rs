// SPDX-License-Identifier: BUSL-1.1

//! A prepared `SHOW TRIGGER DLQ` announces the columns it returns. The trigger
//! DLQ exists only where the Event Plane runs, so this case lives with the
//! in-process server and fills the DLQ directly.

use nodedb::event::action::{ActionContext, ActionId, ActionKey, ActionPayload, FailedAction};
use nodedb::types::DatabaseId;
use nodedb_test_support::pgwire_harness::TestServer;
use tokio_postgres::SimpleQueryMessage;

/// One dead-lettered event action of the default database.
fn dead_lettered() -> FailedAction {
    FailedAction {
        key: ActionKey {
            source_lsn: 1,
            source_sequence: 1,
            source_vshard: 0,
            action: ActionId::EventAction {
                event_name: "describe_event".into(),
                index: 0,
            },
        },
        payload: ActionPayload::EventAction {
            sql: "SELECT 1".into(),
        },
        context: ActionContext {
            database_id: DatabaseId::DEFAULT,
            tenant_id: 1,
            collection: "dlq_src".into(),
            row_id: "row".into(),
            cascade_depth: 0,
        },
        attempts: 5,
        last_error: "timeout".into(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn describe_announces_the_columns_of_show_trigger_dlq() {
    let server = TestServer::start().await;
    server
        .shared
        .trigger_dlq
        .get()
        .expect("the Event Plane runs")
        .lock()
        .expect("DLQ lock")
        .enqueue(dead_lettered())
        .expect("enqueue");

    let sql = "SHOW TRIGGER DLQ";
    let messages = server
        .client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut returned: Option<Vec<String>> = None;
    let mut row_count = 0;
    for message in messages {
        match message {
            SimpleQueryMessage::RowDescription(columns) => {
                returned = Some(columns.iter().map(|c| c.name().to_string()).collect());
            }
            SimpleQueryMessage::Row(_) => row_count += 1,
            _ => {}
        }
    }
    let returned = returned.expect("the simple protocol sent a RowDescription");
    assert_eq!(row_count, 1, "the one dead-lettered action is listed");

    let statement = server
        .client
        .prepare(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: prepare: {e}"));
    let announced: Vec<String> = statement
        .columns()
        .iter()
        .map(|c| c.name().to_string())
        .collect();
    assert_eq!(announced, returned, "Describe announces the rows' columns");

    let rows = server
        .client
        .query(&statement, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: execute: {e}"));
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].len(), returned.len());
}
