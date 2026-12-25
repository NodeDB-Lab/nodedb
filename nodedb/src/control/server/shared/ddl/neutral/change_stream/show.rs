// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `SHOW CHANGE STREAMS` DDL handler.
//!
//! The tenant scoping and the per-stream field extraction run here. The
//! result is the protocol-neutral [`DdlResult::Rows`].

use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use serde_json::{Map, Value as JsonValue};

use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_overlay::{RowChange, resolve_rows};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};

/// Columns of `show_change_streams`.
pub(crate) const SHOW_CHANGE_STREAMS_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("name", DdlColType::Text),
    ColumnSpec::new("collection", DdlColType::Text),
    ColumnSpec::new("include", DdlColType::Text),
    ColumnSpec::new("format", DdlColType::Text),
    ColumnSpec::new("owner", DdlColType::Text),
    ColumnSpec::new("created_at", DdlColType::Text),
];

/// Handle `SHOW CHANGE STREAMS`
pub fn show_change_streams(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
) -> Result<Vec<DdlResult>, DdlError> {
    let tenant_id = identity.tenant_id.as_u64();

    let columns = ColumnSpec::names(SHOW_CHANGE_STREAMS_COLUMNS);

    let streams = resolve_rows(
        state
            .stream_registry
            .list_for_database_tenant(database_id, tenant_id),
        |stream| stream.name.clone(),
        |entry| match entry {
            CatalogEntry::PutChangeStream(def)
                if def.database_id == database_id && def.tenant_id == tenant_id =>
            {
                Some(RowChange::Put((**def).clone()))
            }
            CatalogEntry::DeleteChangeStream {
                database_id: db,
                tenant_id: tid,
                name,
                ..
            } if *db == database_id.as_u64() && *tid == tenant_id => {
                Some(RowChange::Delete(name.clone()))
            }
            _ => None,
        },
    );

    let mut rows = Vec::with_capacity(streams.len());
    for s in &streams {
        let mut row = Map::new();
        row.insert("name".to_string(), JsonValue::String(s.name.clone()));
        row.insert(
            "collection".to_string(),
            JsonValue::String(s.collection.clone()),
        );
        row.insert(
            "include".to_string(),
            JsonValue::String(s.op_filter.display()),
        );
        row.insert(
            "format".to_string(),
            JsonValue::String(s.format.as_str().to_string()),
        );
        row.insert("owner".to_string(), JsonValue::String(s.owner.clone()));
        row.insert(
            "created_at".to_string(),
            JsonValue::String(s.created_at.to_string()),
        );
        rows.push(row);
    }

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}
