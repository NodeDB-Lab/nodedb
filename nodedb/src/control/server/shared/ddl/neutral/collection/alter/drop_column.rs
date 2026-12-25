// SPDX-License-Identifier: BUSL-1.1

//! `ALTER COLLECTION <name> DROP COLUMN <col>` — remove a column from a
//! strict-document collection's schema.
//!
//! The result type is the protocol-neutral [`DdlResult`] / [`DdlError`]. The
//! dropped-column bookkeeping (`dropped_columns` push + version bump),
//! primary-key guard, dependent guard, persist, and audit run here, and the
//! command tag is `ALTER COLLECTION`.

use nodedb_types::DatabaseId;

use crate::control::security::audit::AuditEvent;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::result::{DdlError, DdlResult};
use crate::control::state::SharedState;

use super::column_dependents::{
    ColumnChange, ColumnOperation, owned_sequence_drop_entries, refuse_if_column_has_dependents,
};
use super::strict_schema::{
    load_strict_collection, remove_field, rewrite_schema, stored_strict_schema, write_schema_back,
};
use super::support::{err, status};
use super::vector_model::vector_model_drop_entries;

/// ALTER COLLECTION <name> DROP COLUMN <column_name>
pub(super) async fn alter_collection_drop_column(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
    column_name: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let tenant_id = identity.tenant_id;

    let (seen, _) =
        load_strict_collection(state, database_id, tenant_id.as_u64(), name, "DROP COLUMN")?;

    rewrite_schema(state, &seen, |coll| {
        let mut schema = stored_strict_schema(&coll)?;
        let idx = schema
            .columns
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(column_name))
            .ok_or_else(|| {
                err(
                    "42703",
                    format!("column '{column_name}' does not exist on '{name}'"),
                )
            })?;

        if schema.columns[idx].primary_key {
            return Err(err(
                "42601",
                format!("cannot drop primary key column '{column_name}'"),
            ));
        }

        let change = ColumnChange {
            database_id,
            tenant_id: tenant_id.as_u64(),
            coll: &coll,
            schema: &schema,
            column: column_name,
            operation: ColumnOperation::Drop,
        };
        refuse_if_column_has_dependents(state, &change)?;
        // A `SERIAL` column takes its sequence with it.
        let sequence_drops = owned_sequence_drop_entries(state, &change)?;

        let dropped_def = schema.columns.remove(idx);
        let new_version = schema.version.saturating_add(1);
        schema
            .dropped_columns
            .push(nodedb_types::columnar::DroppedColumn {
                def: dropped_def,
                position: idx,
                dropped_at_version: new_version,
            });
        schema.version = new_version;

        let mut updated = coll;
        write_schema_back(&mut updated, schema)?;
        remove_field(&mut updated, column_name);
        // The embedding-model row is keyed by column name and outlives the column
        // otherwise. A re-added column then inherits the old dimensions and
        // `strict_dimensions`.
        let mut companions =
            vector_model_drop_entries(state, database_id, tenant_id.as_u64(), name, column_name)?;
        companions.extend(sequence_drops);
        Ok((updated, companions))
    })
    .await?;

    state.audit_record(
        AuditEvent::AdminAction,
        Some(tenant_id),
        &identity.username,
        &format!("ALTER COLLECTION '{name}' DROP COLUMN '{column_name}'"),
    );

    Ok(status("ALTER COLLECTION"))
}
