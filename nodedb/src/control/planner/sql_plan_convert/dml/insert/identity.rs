// SPDX-License-Identifier: BUSL-1.1

use nodedb_sql::types::SqlValue;
use nodedb_types::{CollectionKey, Surrogate};

use super::super::super::convert::ConvertContext;
use super::super::super::value::sql_value_to_string;
use super::composite_identity::{KeyParts, composite_identity, key_parts, missing_key_error};

/// A row's primary-key column as found during identity derivation.
///
/// `Present("")` is the empty string — a real key, not an absence.
pub(super) enum DocId {
    Present(String),
    ExplicitNull,
    Absent,
}

/// Extract the document-id value from a row, keyed off `primary_key`.
pub(super) fn extract_doc_id(row: &[(String, SqlValue)], primary_key: &str) -> DocId {
    match row.iter().find(|(k, _)| k == primary_key) {
        Some((_, SqlValue::Null)) => DocId::ExplicitNull,
        Some((_, v)) => DocId::Present(sql_value_to_string(v)),
        None => DocId::Absent,
    }
}

/// `collection`'s single DDL-declared `PRIMARY KEY` column name, if any.
///
/// `primary_key` cannot answer this: schemaless, columnar, and spatial
/// collections resolve it to `id` by convention with nothing declared. The
/// catalog's `declared_primary_key` is set only by the keyword itself, and
/// names the columns the keyword applied `NOT NULL` to. A catalog miss reads
/// as not declared — nothing to enforce.
///
/// `None` for a composite key: read [`declared_key_columns_of`] for it.
pub(in super::super::super) fn declared_primary_key_name(
    ctx: &ConvertContext,
    key: CollectionKey<'_>,
) -> crate::Result<Option<String>> {
    let mut columns = declared_key_columns_of(ctx, key)?;
    Ok(if columns.len() == 1 {
        columns.pop()
    } else {
        None
    })
}

/// Every DDL-declared `PRIMARY KEY` column of `collection`, in schema order.
/// Empty when none is declared or the catalog does not hold the collection.
pub(in super::super::super) fn declared_key_columns_of(
    ctx: &ConvertContext,
    key: CollectionKey<'_>,
) -> crate::Result<Vec<String>> {
    let Some(credentials) = ctx.credentials.as_ref() else {
        return Ok(Vec::new());
    };
    credentials.catalog().declared_primary_key(
        key.database_id(),
        ctx.tenant_id.as_u64(),
        key.name(),
    )
}

/// Resolve a row's document id and surrogate, refusing a NULL or omitted
/// declared primary key during Execute. A declared `PRIMARY KEY` implies `NOT NULL`.
///
/// Enforcement keys on the DDL-declared column, not the resolved
/// `primary_key`. The two diverge whenever a natural key sits on a column
/// other than `id`. `metrics (sku TEXT PRIMARY KEY)` resolves `primary_key`
/// to `id` and declares `sku`.
///
/// Identity minting runs on the same declared name. A present declared key
/// content-addresses a surrogate via [`assign_for_pk`]. During Metadata/Describe,
/// unbound `$N` parameters arrive as `NULL`, so an explicit or absent declared key
/// skips the `NOT NULL` refusal and receives the `Surrogate::ZERO` metadata
/// placeholder via [`assign_fresh`].
///
/// The caller resolves `declared` once per statement, so a multi-row INSERT
/// reads the catalog once rather than once per row. Both steps are one call,
/// so no Execute caller mints an identity without the NOT NULL check running first.
pub(in super::super) fn resolve_doc_identity_with_declared(
    ctx: &ConvertContext,
    key: CollectionKey<'_>,
    primary_key: &str,
    declared: Option<&str>,
    row: &[(String, SqlValue)],
) -> crate::Result<(String, Surrogate)> {
    if !ctx.is_metadata()
        && let Some(declared) = declared
    {
        match extract_doc_id(row, declared) {
            DocId::Present(_) => {}
            DocId::ExplicitNull | DocId::Absent => {
                return Err(crate::Error::RejectedConstraint {
                    collection: key.name().to_string(),
                    constraint: "not_null".to_string(),
                    detail: format!("primary key '{declared}' cannot be NULL or omitted"),
                });
            }
        }
    }

    if is_auto_rowid_pk(primary_key) {
        let (s, pk) = assign_fresh(ctx, key)?;
        return Ok((pk, s));
    }
    let mint_key: &str = declared.unwrap_or(primary_key);
    match extract_doc_id(row, mint_key) {
        DocId::Present(id) => {
            let s = assign_for_pk(ctx, key, id.as_bytes())?;
            Ok((id, s))
        }
        DocId::ExplicitNull | DocId::Absent => {
            let (s, pk) = assign_fresh(ctx, key)?;
            Ok((pk, s))
        }
    }
}

/// The keys that content-address the surrogates of `rows`, the rows that
/// name one, in row order. An auto-`_rowid` collection has none: each of its
/// rows mints a fresh surrogate.
pub(in super::super) fn doc_identity_keys(
    primary_key: &str,
    declared: Option<&str>,
    rows: &[impl AsRef<[(String, SqlValue)]>],
) -> Vec<String> {
    if is_auto_rowid_pk(primary_key) {
        return Vec::new();
    }
    let mint_key = declared.unwrap_or(primary_key);
    rows.iter()
        .filter_map(|row| match extract_doc_id(row.as_ref(), mint_key) {
            DocId::Present(id) => Some(id),
            DocId::ExplicitNull | DocId::Absent => None,
        })
        .collect()
}

/// How many of `rows` mint a fresh surrogate: every row of an auto-`_rowid`
/// collection, and a row that names no key when no primary key is declared.
/// A row that names no declared key mints nothing: its conversion refuses it.
pub(in super::super) fn fresh_identity_count(
    primary_key: &str,
    declared: Option<&str>,
    rows: &[impl AsRef<[(String, SqlValue)]>],
) -> usize {
    if is_auto_rowid_pk(primary_key) {
        return rows.len();
    }
    if declared.is_some() {
        return 0;
    }
    rows.iter()
        .filter(|row| !matches!(extract_doc_id(row.as_ref(), primary_key), DocId::Present(_)))
        .count()
}

pub(in super::super) fn assign_for_pk(
    ctx: &ConvertContext,
    key: CollectionKey<'_>,
    pk_bytes: &[u8],
) -> crate::Result<Surrogate> {
    ctx.surrogate_for_pk(key, pk_bytes)
}

/// Allocate a fresh, unique surrogate for a row whose primary key is the
/// auto-generated `_rowid` (no `PRIMARY KEY` declared), or that carries no
/// content primary key at all.
///
/// Content-addressing an empty pk collapses every such row onto one
/// surrogate, a duplicate-key violation on the second insert.
///
/// Returns the bound identity string. The caller uses it verbatim.
pub(super) fn assign_fresh(
    ctx: &ConvertContext,
    key: CollectionKey<'_>,
) -> crate::Result<(Surrogate, String)> {
    ctx.fresh_surrogate(key)
}

/// Whether a collection's declared primary key is the auto-generated `_rowid`
/// sentinel — injected by strict-schema construction when no `PRIMARY KEY` was
/// declared. Such rows carry no user identity: each needs a fresh surrogate.
pub(in super::super) fn is_auto_rowid_pk(primary_key: &str) -> bool {
    primary_key == "_rowid"
}

/// Mirrors the document-engine identity path for columnar and spatial rows.
///
/// The declared primary key determines each row's identity, so a natural key
/// on any column gets its own surrogate. A missing or empty key mints a fresh
/// surrogate rather than collapsing onto `Surrogate::ZERO`, which merges
/// distinct rows.
///
/// `declared_pk` is the catalog's declared PK name, resolved once by the
/// caller for the whole statement — not re-read here per row.
///
/// `composite_key` is the collection's composite key columns
/// (`composite_key_columns`), empty for a single-column key. A composite
/// key content-addresses each row's surrogate by all of its parts.
pub(in super::super) fn columnar_row_surrogates(
    ctx: &ConvertContext,
    key: CollectionKey<'_>,
    columnar_rows: &[&Vec<(String, SqlValue)>],
    primary_key: &str,
    declared_pk: Option<&str>,
    composite_key: &[String],
) -> crate::Result<Vec<Surrogate>> {
    if !composite_key.is_empty() {
        let mut out = Vec::with_capacity(columnar_rows.len());
        for row in columnar_rows {
            match key_parts(row, composite_key) {
                KeyParts::Present(parts) => {
                    let identity = composite_identity(&parts);
                    out.push(assign_for_pk(ctx, key, identity.as_bytes())?);
                }
                KeyParts::Missing(column) => {
                    if ctx.is_metadata() {
                        out.push(Surrogate::ZERO);
                    } else {
                        return Err(missing_key_error(key.name(), &column));
                    }
                }
            }
        }
        return Ok(out);
    }
    // `_rowid` carries no declaration.
    let declared = if is_auto_rowid_pk(primary_key) {
        None
    } else {
        declared_pk
    };
    let mut out = Vec::with_capacity(columnar_rows.len());
    for row in columnar_rows {
        let (_, surrogate) =
            resolve_doc_identity_with_declared(ctx, key, primary_key, declared, row)?;
        out.push(surrogate);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::planner::sql_plan_convert::PlanningPurpose;

    fn ctx(purpose: PlanningPurpose) -> ConvertContext {
        ConvertContext {
            purpose,
            retention_registry: None,
            array_catalog: None,
            credentials: None,
            surrogate_assigner:
                crate::control::planner::sql_plan_convert::test_support::test_assigner(),
            bitemporal_retention_registry: None,
            max_vector_dim: 0,
            force_shuffle_join: false,
            shuffle_num_parts: 0,
            force_shuffle_agg: false,
            shuffle_agg_num_parts: 0,
            broadcast_threshold_bytes: 8 * 1024 * 1024,
            shuffle_agg_threshold: 10_000,
            prefetched: Default::default(),
            reads_txn_snapshot: false,
            database_id: crate::types::DatabaseId::DEFAULT,
            tenant_id: crate::types::TenantId::new(0),
        }
    }

    #[test]
    fn metadata_allows_null_or_absent_declared_pk_and_execute_refuses_23502() {
        let key = CollectionKey::from_bare(crate::types::DatabaseId::DEFAULT, "r");
        let null_row = vec![
            ("id".to_string(), SqlValue::Null),
            ("n".to_string(), SqlValue::Int(1)),
        ];
        let absent_row = vec![("n".to_string(), SqlValue::Int(1))];

        for row in [&null_row, &absent_row] {
            let meta = resolve_doc_identity_with_declared(
                &ctx(PlanningPurpose::Metadata),
                key,
                "id",
                Some("id"),
                row,
            )
            .expect("Metadata skips declared-PK NOT NULL refusal for placeholders");
            assert_eq!(meta.1, Surrogate::ZERO);

            let err = resolve_doc_identity_with_declared(
                &ctx(PlanningPurpose::Execute),
                key,
                "id",
                Some("id"),
                row,
            )
            .expect_err("Execute must still enforce NOT NULL on declared PK");
            assert!(
                matches!(
                    err,
                    crate::Error::RejectedConstraint { ref constraint, .. }
                        if constraint == "not_null"
                ),
                "unexpected error: {err:?}"
            );
        }
    }

    #[test]
    fn metadata_allows_missing_composite_pk_and_execute_refuses_23502() {
        let key = CollectionKey::from_bare(crate::types::DatabaseId::DEFAULT, "rc");
        let composite = vec!["region".to_string(), "id".to_string()];
        let null_row = vec![
            ("region".to_string(), SqlValue::String("eu".into())),
            ("id".to_string(), SqlValue::Null),
        ];
        let refs = [&null_row];

        let meta = columnar_row_surrogates(
            &ctx(PlanningPurpose::Metadata),
            key,
            &refs,
            "id",
            None,
            &composite,
        )
        .expect("Metadata allows missing composite key placeholder");
        assert_eq!(meta, vec![Surrogate::ZERO]);

        let err = columnar_row_surrogates(
            &ctx(PlanningPurpose::Execute),
            key,
            &refs,
            "id",
            None,
            &composite,
        )
        .expect_err("Execute must refuse missing composite key part");
        assert!(
            matches!(
                err,
                crate::Error::RejectedConstraint { ref constraint, .. }
                    if constraint == "not_null"
            ),
            "unexpected error: {err:?}"
        );
    }
}
