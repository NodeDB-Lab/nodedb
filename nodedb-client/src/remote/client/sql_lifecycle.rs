// SPDX-License-Identifier: Apache-2.0

//! SQL execution and collection lifecycle implementations for `NodeDbRemote`.

use tokio_postgres::{Client, SimpleQueryMessage};

use nodedb_types::dropped_collection::DroppedCollection;
use nodedb_types::error::{NodeDbError, NodeDbResult, sqlstate};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::row_decode::parse_dropped_collection_rows;
use crate::sql_escape::quote_identifier;

use super::core::{NodeDbRemote, is_row_query, pg_error_detail, typed_rows};
use super::sql_params::{param_types, typed_params};

/// Convert a `tokio_postgres::Error` into a typed [`NodeDbError`], mapping
/// SQLSTATE `40001` (`serialization_failure`) to
/// [`NodeDbError::transaction_rollback`] so retry helpers detect conflicts.
pub(in crate::remote) fn pg_error_to_nodedb(op: &str, e: &tokio_postgres::Error) -> NodeDbError {
    let detail = format!("pgwire {op} failed: {}", pg_error_detail(e));
    if e.as_db_error()
        .is_some_and(|db_err| db_err.code().code() == sqlstate::SERIALIZATION_FAILURE)
    {
        NodeDbError::transaction_rollback(detail)
    } else {
        NodeDbError::storage(detail)
    }
}

/// Execute a SQL statement directly on a locked `tokio_postgres::Client`,
/// sharing typed-parameter binding, row-query preparation, and simple-query
/// decoding between `NodeDbRemote::execute_sql` and `RemoteTx::execute_sql`.
pub(in crate::remote) async fn execute_sql_on_client(
    client: &Client,
    query: &str,
    params: &[Value],
) -> NodeDbResult<QueryResult> {
    let (columns, rows) = if params.is_empty() {
        execute_parameterless_on_client(client, query).await?
    } else {
        let typed = typed_params(params)?;
        let refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = typed
            .iter()
            .map(|(value, _)| {
                let upcast: &(dyn tokio_postgres::types::ToSql + Sync) = value.as_ref();
                upcast
            })
            .collect();
        let types = param_types(&typed);
        let statement = client
            .prepare_typed(query, &types)
            .await
            .map_err(|e| pg_error_to_nodedb("prepare", &e))?;
        let rows = client
            .query(&statement, &refs)
            .await
            .map_err(|e| pg_error_to_nodedb("query", &e))?;
        if rows.is_empty() {
            (Vec::new(), Vec::new())
        } else {
            let columns: Vec<String> = rows[0]
                .columns()
                .iter()
                .map(|c| c.name().to_string())
                .collect();
            (columns, typed_rows(&rows)?)
        }
    };

    Ok(QueryResult {
        columns,
        rows,
        rows_affected: 0,
        command: None,
    })
}

async fn execute_parameterless_on_client(
    client: &Client,
    sql: &str,
) -> NodeDbResult<(Vec<String>, Vec<Vec<Value>>)> {
    if is_row_query(sql) {
        let statement = client
            .prepare(sql)
            .await
            .map_err(|e| pg_error_to_nodedb("prepare", &e))?;
        if !statement.columns().is_empty() {
            let rows = client
                .query(&statement, &[])
                .await
                .map_err(|e| pg_error_to_nodedb("query", &e))?;
            let columns = statement
                .columns()
                .iter()
                .map(|c| c.name().to_string())
                .collect();
            return Ok((columns, typed_rows(&rows)?));
        }
    }

    let messages = client
        .simple_query(sql)
        .await
        .map_err(|e| pg_error_to_nodedb("simple_query", &e))?;
    let mut columns: Vec<String> = Vec::new();
    let mut rows: Vec<Vec<Value>> = Vec::new();

    for msg in messages {
        match msg {
            SimpleQueryMessage::RowDescription(fields) => {
                columns = fields.iter().map(|f| f.name().to_string()).collect();
            }
            SimpleQueryMessage::Row(row) => {
                let mut vals = Vec::with_capacity(row.len());
                for i in 0..row.len() {
                    match row.get(i) {
                        Some(s) => vals.push(Value::String(s.to_string())),
                        None => vals.push(Value::Null),
                    }
                }
                rows.push(vals);
            }
            SimpleQueryMessage::CommandComplete(_) => {}
            _ => {}
        }
    }
    Ok((columns, rows))
}

impl NodeDbRemote {
    pub(super) async fn execute_sql_impl(
        &self,
        query: &str,
        params: &[Value],
    ) -> NodeDbResult<QueryResult> {
        let client = self.client.lock().await;
        execute_sql_on_client(&client, query, params).await
    }

    pub(super) async fn undrop_collection_impl(&self, name: &str) -> NodeDbResult<()> {
        let sql = format!("UNDROP COLLECTION {}", quote_identifier(name));
        self.execute_raw(&sql, &[]).await?;
        Ok(())
    }

    pub(super) async fn drop_collection_purge_impl(&self, name: &str) -> NodeDbResult<()> {
        let sql = format!("DROP COLLECTION {} PURGE", quote_identifier(name));
        self.execute_raw(&sql, &[]).await?;
        Ok(())
    }

    pub(super) async fn list_dropped_collections_impl(
        &self,
    ) -> NodeDbResult<Vec<DroppedCollection>> {
        let sql = "SELECT tenant_id, name, owner, engine_type, \
                   deactivated_at_ns, retention_expires_at_ns \
                   FROM _system.dropped_collections";
        let (_columns, rows) = self.query_raw(sql, &[]).await?;
        parse_dropped_collection_rows(&rows)
    }
}
