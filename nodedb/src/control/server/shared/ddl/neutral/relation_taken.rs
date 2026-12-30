// SPDX-License-Identifier: BUSL-1.1

//! The one namespace collections, materialized views, streaming views,
//! continuous aggregates and arrays share.
//!
//! Each create checks its own kind, which `IF NOT EXISTS` can skip. This
//! check answers for every other kind. It runs at the statement, under the
//! DDL preparation lock, and at COMMIT for a buffered create.

use crate::control::security::catalog::SystemCatalog;
use crate::control::server::shared::ddl::result::DdlError;
use crate::types::{DatabaseId, TenantId};

/// A kind of relation with a name in the shared namespace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RelationKind {
    Collection,
    View,
    StreamingView,
    Aggregate,
}

/// The refusal for `name` when a relation of a kind other than `own` holds
/// it. A dropped collection holds its name until it is purged, so UNDROP
/// never meets another relation in its place. A catalog-read fault is an
/// error: it must not pass as a free name.
pub(super) fn held_by_another_kind(
    catalog: &SystemCatalog,
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
    own: RelationKind,
) -> crate::Result<Option<DdlError>> {
    let taken = |message: String| Ok(Some(DdlError::new("42P07", message)));
    if own != RelationKind::Collection
        && catalog
            .get_collection(database_id, tenant_id, name)?
            .is_some()
    {
        return taken(format!("relation '{name}' already exists as a collection"));
    }
    // A view durably owns its same-name target collection, also after a crash
    // between the two.
    if own != RelationKind::View
        && catalog
            .get_materialized_view(database_id.as_u64(), tenant_id, name)?
            .is_some()
    {
        return taken(format!(
            "materialized view '{name}' already owns this collection name"
        ));
    }
    // A read by name finds the collection first, so a streaming view of the
    // same name is never read.
    if own != RelationKind::StreamingView
        && catalog
            .get_streaming_mv(database_id, tenant_id, name)?
            .is_some()
    {
        return taken(format!(
            "relation '{name}' already exists as a streaming materialized view"
        ));
    }
    if own != RelationKind::Aggregate
        && catalog
            .get_continuous_aggregate(database_id.as_u64(), tenant_id, name)?
            .is_some()
    {
        return taken(format!(
            "relation '{name}' already exists as a continuous aggregate"
        ));
    }
    // Arrays and collections bind surrogates in one scope namespace keyed by
    // name, so a shared name aliases their bindings.
    if catalog
        .get_array_in_database(TenantId::new(tenant_id), database_id, name)?
        .is_some()
    {
        return taken(format!("relation '{name}' already exists as an array"));
    }
    Ok(None)
}
