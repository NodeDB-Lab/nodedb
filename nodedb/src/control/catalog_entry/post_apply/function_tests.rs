// SPDX-License-Identifier: BUSL-1.1

use std::sync::Arc;

use nodedb_types::sync::wire::{DefinitionSyncMsg, SyncFrame};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::catalog::FunctionLanguage;
use crate::types::DatabaseId;
use crate::wal::WalManager;

/// The `(action, body_sql)` of each message `run` sends to a Lite session of
/// tenant 1.
fn messages(run: impl FnOnce(&SharedState)) -> Vec<(String, Option<String>)> {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("function.wal")).expect("wal"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let shared = SharedState::new(dispatcher, wal).expect("state");
    let mut session = shared
        .definition_sync_fanout
        .register("lite".into(), 1, DatabaseId::DEFAULT);
    run(&shared);
    let mut heard = Vec::new();
    while let Ok(frame) = session.try_recv() {
        let frame = SyncFrame::from_bytes(&frame.bytes).expect("frame");
        let message: DefinitionSyncMsg = frame.decode_body().expect("body");
        assert_eq!(
            (message.definition_type.as_str(), message.name.as_str()),
            ("function", "f")
        );
        let body = sonic_rs::from_slice::<serde_json::Value>(&message.payload).ok();
        let sql = body.and_then(|b| b["body_sql"].as_str().map(str::to_string));
        heard.push((message.action, sql));
    }
    heard
}

#[test]
fn lite_gets_the_body_of_a_sql_function() {
    let mut stored = StoredFunction::wasm_for_test("f", None, None);
    stored.language = FunctionLanguage::Sql;
    stored.body_sql = "x + 1".into();
    assert_eq!(
        messages(|shared| put(stored, shared)),
        [("put".to_string(), Some("x + 1".to_string()))]
    );
}

/// Lite has no body to run for a WASM function, so it keeps no function at all.
#[test]
fn lite_drops_a_function_replaced_by_wasm() {
    let stored = StoredFunction::wasm_for_test("f", Some("hash".into()), None);
    assert_eq!(
        messages(|shared| put(stored, shared)),
        [("delete".to_string(), None)]
    );
}

#[test]
fn lite_drops_a_dropped_function() {
    assert_eq!(
        messages(|shared| delete(DatabaseId::DEFAULT, 1, "f".into(), shared)),
        [("delete".to_string(), None)]
    );
}
