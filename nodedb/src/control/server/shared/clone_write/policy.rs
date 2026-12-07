// SPDX-License-Identifier: BUSL-1.1

//! Control-Plane write-policy lookup and stored-row admission for shadowed
//! clone copy-on-write interception.

use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_query::Edge;
use nodedb_types::columnar::StrictSchema;
use nodedb_types::columnar::schema::is_reserved_bitemporal_column;
use nodedb_types::{
    CollectionType, DEFAULT_IDENTITY_COLUMN, DatabaseId, DocumentMode, RlsWriteCheck, TenantId,
    Value,
};

use crate::bridge::envelope::PhysicalPlan;
use crate::bridge::scan_filter::ScanFilter;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::state::SharedState;

/// Resolve the compiled RLS write predicate protecting `qualified` for `identity`.
///
/// Fails closed if any referenced `$auth.*` claim is missing on the identity's
/// auth scope. Returns `Ok(None)` only when no write policy restricts `identity`
/// (including superusers).
pub(super) fn target_write_predicate(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    tenant_id: TenantId,
    db_id: DatabaseId,
    qualified: &str,
    plan: &PhysicalPlan,
) -> crate::Result<Option<Vec<u8>>> {
    let scope = RequestAuthScope::for_database(identity, state.auth_stores(), db_id)?;
    let store_predicate = state.rls.combined_write_predicate_with_auth(
        tenant_id.as_u64(),
        qualified,
        scope.auth(),
    )?;
    match store_predicate {
        None => Err(reject_rls_row(
            tenant_id,
            qualified,
            ": unresolved session variable",
        )),
        Some(bytes) if !bytes.is_empty() => Ok(Some(bytes)),
        Some(_) => {
            for check in plan.rls_write_checks() {
                if let RlsWriteCheck::Predicate(bytes) = check
                    && !bytes.is_empty()
                {
                    return Ok(Some(bytes.clone()));
                }
            }
            Ok(None)
        }
    }
}

/// Evaluate `predicate` against one KV stored or incoming value.
///
/// Non-object or undecodable bodies fail closed rather than admitting by
/// omission, matching the Data Plane's `admit_kv_row` gate.
pub(super) fn admit_kv_stored_body(
    predicate: &[u8],
    body: &[u8],
    key: &[u8],
    tenant_id: TenantId,
    collection: &str,
    crs: &CrsContext<'_>,
) -> crate::Result<()> {
    let mut doc = decode_schemaless_value(body).map_err(|err| {
        reject_rls_row(
            tenant_id,
            collection,
            &format!(
                "could not decode key '{}': {err}",
                String::from_utf8_lossy(key)
            ),
        )
    })?;
    let key_display = String::from_utf8_lossy(key);
    attach_identity(
        &mut doc,
        key_display.as_ref(),
        DEFAULT_IDENTITY_COLUMN,
        tenant_id,
        collection,
    )?;
    admit_value(predicate, &doc, tenant_id, collection, crs)
}

/// Evaluate `predicate` against one document stored body (schemaless or strict).
pub(super) fn admit_doc_stored_body(
    predicate: &[u8],
    body: &[u8],
    document_id: &str,
    desc: &StoredCollection,
    tenant_id: TenantId,
    collection: &str,
    crs: &CrsContext<'_>,
) -> crate::Result<()> {
    let strict_schema = match &desc.collection_type {
        CollectionType::Document(DocumentMode::Strict(schema)) => Some(schema),
        CollectionType::Document(DocumentMode::Schemaless)
        | CollectionType::KeyValue(_)
        | CollectionType::Columnar(_) => None,
    };
    let identity_column = desc
        .declared_primary_key
        .first()
        .map(String::as_str)
        .unwrap_or(DEFAULT_IDENTITY_COLUMN);
    let mut doc = match strict_schema {
        Some(schema) => match decode_strict_row_value(body, schema) {
            Some(doc) => doc,
            // Probe replies from `PointGet` normalize strict Binary Tuples into
            // MessagePack maps, so strict collections can supply either shape here.
            None => decode_schemaless_value(body).map_err(|_| {
                reject_rls_row(
                    tenant_id,
                    collection,
                    &format!("row '{document_id}' did not decode as a Binary Tuple"),
                )
            })?,
        },
        None => decode_schemaless_value(body).map_err(|err| {
            reject_rls_row(
                tenant_id,
                collection,
                &format!("row '{document_id}' could not be decoded: {err}"),
            )
        })?,
    };
    attach_identity(
        &mut doc,
        document_id,
        identity_column,
        tenant_id,
        collection,
    )?;
    admit_value(predicate, &doc, tenant_id, collection, crs)
}

pub(super) fn reject_rls_row(tenant_id: TenantId, collection: &str, detail: &str) -> crate::Error {
    let suffix = if detail.starts_with(':') {
        detail.to_string()
    } else {
        format!(" {detail}")
    };
    crate::Error::RejectedAuthz {
        tenant_id,
        resource: format!("RLS write policy on '{collection}'{suffix}"),
    }
}

fn attach_identity(
    doc: &mut Value,
    identity: &str,
    identity_column: &str,
    tenant_id: TenantId,
    collection: &str,
) -> crate::Result<()> {
    let Value::Object(map) = doc else {
        return Err(reject_rls_row(
            tenant_id,
            collection,
            "rejected non-object row image",
        ));
    };
    if !map.contains_key(identity_column) {
        map.insert(
            identity_column.to_string(),
            Value::String(identity.to_string()),
        );
    }
    Ok(())
}

fn admit_value(
    predicate: &[u8],
    doc: &Value,
    tenant_id: TenantId,
    collection: &str,
    crs: &CrsContext<'_>,
) -> crate::Result<()> {
    if predicate.is_empty() {
        return Ok(());
    }
    let filters: Vec<ScanFilter> = zerompk::from_msgpack(predicate).map_err(|err| {
        reject_rls_row(
            tenant_id,
            collection,
            &format!("filter deserialization failed: {err}"),
        )
    })?;
    match ScanFilter::all_truth(&filters, doc, crs) {
        Ok(truth) if Edge::Policy.admits(truth) => Ok(()),
        Ok(_) => Err(reject_rls_row(tenant_id, collection, "rejected the row")),
        Err(err) => Err(reject_rls_row(
            tenant_id,
            collection,
            &format!("could not be evaluated: {err}"),
        )),
    }
}

fn decode_schemaless_value(bytes: &[u8]) -> crate::Result<Value> {
    let Some(&first) = bytes.first() else {
        return Err(crate::Error::Serialization {
            format: "document".into(),
            detail: "empty body".into(),
        });
    };
    if (0x80..=0x8F).contains(&first) || first == 0xDE || first == 0xDF {
        return nodedb_types::value_from_msgpack(bytes).map_err(|err| {
            crate::Error::Serialization {
                format: "msgpack".into(),
                detail: err.to_string(),
            }
        });
    }
    if (0x90..=0x9F).contains(&first) || first == 0xDC || first == 0xDD {
        return zerompk::from_msgpack::<Value>(bytes).map_err(|err| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: err.to_string(),
        });
    }
    let json: serde_json::Value =
        sonic_rs::from_slice(bytes).map_err(|err| crate::Error::Serialization {
            format: "json".into(),
            detail: err.to_string(),
        })?;
    Ok(Value::from(json))
}

fn decode_strict_row_value(tuple_bytes: &[u8], schema: &StrictSchema) -> Option<Value> {
    if tuple_bytes
        .first()
        .is_some_and(|&first| (0x80..=0x8F).contains(&first) || first == 0xDE || first == 0xDF)
    {
        return None;
    }
    let decoder = nodedb_strict::TupleDecoder::new(schema);
    let version = decoder.schema_version(tuple_bytes).ok()?;
    if version == 0 || version > schema.version {
        return None;
    }
    let mut map = HashMap::with_capacity(schema.columns.len());
    if version < schema.version {
        let old_schema = schema.schema_for_version(version);
        let old_decoder = nodedb_strict::TupleDecoder::new(&old_schema);
        let old_values = old_decoder.extract_all(tuple_bytes).ok()?;
        for (i, col) in old_schema.columns.iter().enumerate() {
            if !is_reserved_bitemporal_column(&col.name) {
                map.insert(col.name.clone(), old_values[i].clone());
            }
        }
        for col in &schema.columns {
            if col.added_at_version > version && !is_reserved_bitemporal_column(&col.name) {
                map.insert(col.name.clone(), col.backfill_value().ok()?);
            }
        }
    } else {
        let values = decoder.extract_all(tuple_bytes).ok()?;
        for (i, col) in schema.columns.iter().enumerate() {
            if !is_reserved_bitemporal_column(&col.name) {
                map.insert(col.name.clone(), values[i].clone());
            }
        }
    }
    Some(Value::Object(map))
}
