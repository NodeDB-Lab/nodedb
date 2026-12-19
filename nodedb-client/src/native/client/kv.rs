// SPDX-License-Identifier: Apache-2.0

//! Zero-parse binary KV point RPCs (`OpCode::KvGet`, `KvPut`, `KvDel`) for `NativeClient`.

use nodedb_types::Value;
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::protocol::{NativeResponse, OpCode, TextFields};

use super::core::{NativeClient, with_pooled_conn_request_auth};
use crate::native::connection::check_error;

impl NativeClient {
    /// Get a KV entry by key using binary `OpCode::KvGet`.
    pub async fn kv_get(&self, collection: &str, key: &str) -> NodeDbResult<Option<Value>> {
        self.kv_get_with_request_auth(collection, key, None).await
    }

    /// Get a KV entry by key with an optional per-request actor JWT (`FID_REQUEST_AUTH = 99`).
    pub async fn kv_get_with_request_auth(
        &self,
        collection: &str,
        key: &str,
        request_auth: Option<&str>,
    ) -> NodeDbResult<Option<Value>> {
        with_pooled_conn_request_auth!(self, request_auth.is_some(), |conn| {
            let resp = conn
                .send(
                    OpCode::KvGet,
                    TextFields {
                        collection: Some(collection.to_string()),
                        key: Some(key.to_string()),
                        request_auth: request_auth.map(str::to_string),
                        ..Default::default()
                    },
                )
                .await?;
            decode_kv_get_response(resp)
        })
    }

    /// Put a KV entry using binary `OpCode::KvPut` with an optional TTL in milliseconds.
    ///
    /// On collections with write RLS policies, `value` must be a MessagePack object/map
    /// containing the columns referenced by the policy; non-map values fail closed.
    pub async fn kv_put(
        &self,
        collection: &str,
        key: &str,
        value: Value,
        ttl_ms: Option<u64>,
    ) -> NodeDbResult<()> {
        self.kv_put_with_request_auth(collection, key, value, ttl_ms, None)
            .await
    }

    /// Put a KV entry with an optional TTL and per-request actor JWT (`FID_REQUEST_AUTH = 99`).
    ///
    /// On collections with write RLS policies, `value` must be a MessagePack object/map
    /// containing the columns referenced by the policy; non-map values fail closed.
    pub async fn kv_put_with_request_auth(
        &self,
        collection: &str,
        key: &str,
        value: Value,
        ttl_ms: Option<u64>,
        request_auth: Option<&str>,
    ) -> NodeDbResult<()> {
        let data = nodedb_types::value_to_msgpack(&value).map_err(|e| {
            NodeDbError::serialization("msgpack", format!("failed to encode KV value: {e}"))
        })?;
        with_pooled_conn_request_auth!(self, request_auth.is_some(), |conn| {
            let resp = conn
                .send(
                    OpCode::KvPut,
                    TextFields {
                        collection: Some(collection.to_string()),
                        key: Some(key.to_string()),
                        data: Some(data.clone()),
                        ttl_ms,
                        request_auth: request_auth.map(str::to_string),
                        ..Default::default()
                    },
                )
                .await?;
            check_error(&resp)?;
            Ok(())
        })
    }

    /// Delete a KV entry by key using binary `OpCode::KvDel`. Missing keys are a clean no-op.
    pub async fn kv_del(&self, collection: &str, key: &str) -> NodeDbResult<()> {
        self.kv_del_with_request_auth(collection, key, None).await
    }

    /// Delete a KV entry by key with an optional per-request actor JWT (`FID_REQUEST_AUTH = 99`).
    pub async fn kv_del_with_request_auth(
        &self,
        collection: &str,
        key: &str,
        request_auth: Option<&str>,
    ) -> NodeDbResult<()> {
        with_pooled_conn_request_auth!(self, request_auth.is_some(), |conn| {
            let resp = conn
                .send(
                    OpCode::KvDel,
                    TextFields {
                        collection: Some(collection.to_string()),
                        key: Some(key.to_string()),
                        request_auth: request_auth.map(str::to_string),
                        ..Default::default()
                    },
                )
                .await?;
            check_error(&resp)?;
            Ok(())
        })
    }
}

fn decode_kv_get_response(resp: NativeResponse) -> NodeDbResult<Option<Value>> {
    check_error(&resp)?;
    let columns = resp.columns.unwrap_or_default();
    let mut rows = resp.rows.unwrap_or_default().into_iter();
    let Some(row) = rows.next() else {
        return Ok(None);
    };
    if rows.next().is_some() {
        return Err(NodeDbError::serialization(
            "native_response",
            "expected at most 1 row for KvGet response",
        ));
    }
    if columns.len() != row.len() {
        return Err(NodeDbError::serialization(
            "native_response",
            format!(
                "KvGet response column/cell mismatch: {} columns vs {} cells",
                columns.len(),
                row.len()
            ),
        ));
    }
    if columns.len() == 1 && columns[0] == "value" {
        let cell = row.into_iter().next().unwrap_or(Value::Null);
        return if matches!(cell, Value::Null) {
            Ok(None)
        } else {
            Ok(Some(cell))
        };
    }
    let map = columns.into_iter().zip(row).collect();
    Ok(Some(Value::Object(map)))
}
