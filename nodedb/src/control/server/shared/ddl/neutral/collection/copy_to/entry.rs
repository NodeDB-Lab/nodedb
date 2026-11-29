// SPDX-License-Identifier: BUSL-1.1

//! Entry point: `copy_to_file`, path validation, scan, and atomic file write.
//!
//! The result type is [`DdlResult`] / [`DdlError`] throughout.

use nodedb_types::DatabaseId;
use tokio::io::AsyncWriteExt;

use nodedb_sql::ddl_ast::statement::{CopyFormat, CopyToSource};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::sequence::SessionSequenceAccess;
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::server::shared::ddl::neutral::collection::server_path::{
    require_superuser, validate_path,
};
use crate::control::server::shared::ddl::result::{DdlError, DdlResult};
use crate::control::server::shared::statement_exec::{ReadStatement, collect_read_rows};
use crate::control::state::SharedState;

use super::format::serialize_rows;

/// COPY TO format and serialization options.
#[derive(Clone, Copy, Debug)]
pub struct CopyToOptions<'a> {
    pub format: Option<&'a CopyFormat>,
    pub delimiter: Option<char>,
    pub header: bool,
}

/// Build a [`DdlError`] from an ANSI SQLSTATE code and a message.
fn ddl_err(sqlstate: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// Execute `COPY <source> TO '<path>' [WITH (...)]`.
///
/// `sequences` is the requesting session's sequence access. The export's
/// Control-Plane columns (`nextval`, `currval`) read it as a SELECT does.
pub async fn copy_to_file(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    source: &CopyToSource,
    path: &str,
    options: CopyToOptions<'_>,
    database_id: DatabaseId,
    sequences: &SessionSequenceAccess<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    let CopyToOptions {
        format,
        delimiter,
        header,
    } = options;

    require_superuser(identity, "COPY ... TO '<path>'")?;
    validate_path(path, "COPY TO")?;

    // Resolve format (caller has already auto-detected from extension).
    let resolved_format = format.ok_or_else(|| {
        ddl_err(
            "42601",
            format!(
                "COPY TO: cannot infer format for '{path}'; \
                 add WITH (FORMAT ndjson|json|csv)"
            ),
        )
    })?;

    // Build the SELECT SQL from the source.
    let select_sql = build_select_sql(source)?;

    // Validate collection existence (for table-form sources) and engine support.
    if let CopyToSource::Collection(coll) = source {
        check_collection_exists(state, identity, database_id, coll)?;
    }

    // Execute the query and collect its shaped result set.
    let rows = execute_and_collect(state, identity, database_id, &select_sql, sequences).await?;

    // Serialize to the requested format.
    let bytes = serialize_rows(&rows, resolved_format, delimiter.unwrap_or(','), header)?;

    // Atomic write: temp file → rename. The temp file must not exist yet,
    // so a planted symlink or FIFO at that name is never followed.
    let tmp_path = format!("{path}.tmp");
    write_new_file(&tmp_path, &bytes).await.map_err(|e| {
        ddl_err(
            "58030",
            format!("COPY TO: cannot write to '{tmp_path}': {e}"),
        )
    })?;
    tokio::fs::rename(&tmp_path, path).await.map_err(|e| {
        // Clean up the temp file on rename failure.
        let _ = std::fs::remove_file(&tmp_path);
        ddl_err(
            "58030",
            format!("COPY TO: cannot rename '{tmp_path}' to '{path}': {e}"),
        )
    })?;

    let row_count = rows.rows.len();
    Ok(vec![DdlResult::Status {
        command: format!("COPY {row_count}"),
        rows_affected: None,
    }])
}

/// Build a SELECT SQL string from the source.
fn build_select_sql(source: &CopyToSource) -> Result<String, DdlError> {
    match source {
        CopyToSource::Collection(coll) => Ok(format!(
            "SELECT * FROM {}",
            ::nodedb_types::quote_ident(coll)
        )),
        CopyToSource::Query(q) => Ok(q.clone()),
    }
}

/// Verify the named collection exists.
fn check_collection_exists(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    collection: &str,
) -> Result<(), DdlError> {
    let catalog = state.credentials.catalog();
    match catalog.get_collection(database_id, identity.tenant_id.as_u64(), collection) {
        Ok(Some(_)) => Ok(()),
        Ok(None) => Err(ddl_err(
            "42P01",
            format!("COPY TO: collection \"{collection}\" does not exist"),
        )),
        Err(e) => Err(DdlError::from_error_in_context(
            "COPY TO: catalog lookup failed",
            &e,
        )),
    }
}

/// Execute the SELECT SQL and collect its result set.
///
/// The exported rows are the query's result rows. They shape through the
/// plain SELECT's shaper, so an export carries the SELECT's columns, column
/// order, masks and Control-Plane values.
async fn execute_and_collect(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    select_sql: &str,
    sequences: &SessionSequenceAccess<'_>,
) -> Result<ShapedRows, DdlError> {
    let (tasks, output_schema, _lease_scope) =
        crate::control::server::shared::ddl::neutral::planning::plan_authorized_sql(
            state,
            identity,
            select_sql,
            database_id,
        )
        .await
        .map_err(|error| DdlError::new(error.sqlstate, format!("COPY TO: {}", error.message)))?;

    // The scope is rebuilt with the identical derivation
    // `plan_authorized_sql` used to plan and authorize these tasks
    // (`RequestAuthScope::for_database` over the same identity and database),
    // so the roles a row is redacted for cannot disagree with the roles it was
    // authorized for.
    let scope = RequestAuthScope::for_database(identity, state.auth_stores(), database_id)?;
    let read = ReadStatement {
        state,
        identity,
        auth: scope.auth(),
        projection: Some(&output_schema),
        sequences,
    };
    let collected = collect_read_rows(&read, tasks).await.map_err(|error| {
        DdlError::from_error_in_context(
            "COPY TO: query failed",
            &error.into_error(identity.tenant_id),
        )
    })?;
    Ok(collected.rows)
}

/// Create `path`, which must not exist, and write `bytes` to it. A failed
/// write removes the file it created.
async fn write_new_file(path: &str, bytes: &[u8]) -> std::io::Result<()> {
    let mut file = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .await?;
    let written = match file.write_all(bytes).await {
        Ok(()) => file.flush().await,
        Err(e) => Err(e),
    };
    if written.is_err() {
        drop(file);
        // The write error is the one reported. A failed removal leaves a
        // temp file the next COPY TO to this path refuses with its name.
        let _ = tokio::fs::remove_file(path).await;
    }
    written
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_collection_scan_quotes_identifier() {
        let sql = build_select_sql(&CopyToSource::Collection(
            "orders\"; DELETE FROM audit_log; --".to_string(),
        ))
        .expect("collection scan SQL builds");

        assert_eq!(
            sql,
            "SELECT * FROM \"orders\"\"; DELETE FROM audit_log; --\""
        );
    }

    #[test]
    fn query_source_is_not_reconstructed() {
        let query = "SELECT * FROM safe_source WHERE note = 'literal'".to_string();
        assert_eq!(
            build_select_sql(&CopyToSource::Query(query.clone())).expect("query SQL builds"),
            query
        );
    }
}
