// SPDX-License-Identifier: Apache-2.0

//! SQL execution and collection lifecycle implementations for `NativeClient`.

use nodedb_types::error::NodeDbResult;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use super::core::{NativeClient, SessionExec, SessionStatement, with_pooled_conn};

impl NativeClient {
    pub(super) async fn execute_sql_impl(
        &self,
        query: &str,
        params: &[Value],
    ) -> NodeDbResult<QueryResult> {
        // Bound parameters travel through `TextFields::sql_params` as a
        // zerompk-MessagePack `Vec<Value>`. The server-side `handle_sql`
        // decodes them and inlines each value as a SQL literal before
        // planning, so `$1`, `$2`, … placeholders resolve to the
        // caller's values without round-tripping through a brittle
        // client-side rewrite.
        if let Some(kind) = SessionStatement::classify(query)? {
            return self
                .session_sql(query, kind, SessionExec::Sql(params))
                .await;
        }
        with_pooled_conn!(self, |conn| conn
            .execute_sql_with_params(query, params)
            .await)
    }

    /// Execute a SQL query with bound parameters and an optional per-request
    /// authentication token (`FID_REQUEST_AUTH = 99`).
    ///
    /// Does not alter the pool's handshake identity. Per-request assertion
    /// failures return SQLSTATE `28000` (`AUTHENTICATION_FAILED`) and leave the healthy
    /// pooled socket intact, while transport failures and pool-handshake
    /// `AUTH_EXPIRED` errors are recovered via `with_pooled_conn!`.
    pub async fn execute_sql_with_request_auth(
        &self,
        query: &str,
        params: &[Value],
        request_auth: Option<&str>,
    ) -> NodeDbResult<QueryResult> {
        with_pooled_conn!(self, |conn| conn
            .execute_sql_with_params_and_auth(query, params, request_auth)
            .await)
    }
}
