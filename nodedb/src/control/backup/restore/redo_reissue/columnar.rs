// SPDX-License-Identifier: BUSL-1.1

//! Restored columnar keys as redo units.
//!
//! A backup's columnar section holds each collection's engine snapshot:
//! every version of every primary key with its interval. Each key re-issues
//! as one unit: a `columnar_restore` sub-record carrying every version of
//! the key, ascending by `sys_from`. The resolve keeps the versions the cut
//! rule chooses (`restore_key_plan`), and every replica installs each at its
//! interval. A RESTORE never truncates the destination: a key the backup
//! does not hold keeps its rows.
//!
//! Every version of a key carries the key's surrogate. A key re-issues
//! under the destination's surrogate of its primary key: the one the backup
//! binds its surrogate to, else the one its rows name. A key with neither
//! takes a fresh surrogate (`super::row_keys`).
//!
//! A backup can hold one surrogate under two primary keys. The rows group by
//! surrogate and primary key, and each such key takes the destination
//! surrogate of the key its own rows name, so the destination holds one
//! surrogate per key.

use std::collections::{BTreeMap, HashMap};

use nodedb_physical::physical_plan::RestoredColumnarKey;
use nodedb_types::value::Value;
use nodedb_types::{DEFAULT_IDENTITY_COLUMN, Surrogate, value_to_pk_string};
use nodedb_wal::record::RecordType;

use crate::Error;
use crate::control::state::SharedState;
use crate::control::surrogate::CarriedIdentity;
use crate::types::TenantId;
use crate::wal::{ColumnarRestoreRedo, ColumnarRestoreVersion, RedoSubRecord};

use super::super::bind_conflicts::CarriedBind;
use super::super::columnar_reissue::{DecodedColumnarRows, decode_snapshot_versions};
use super::super::target::{DatabaseTarget, RestoredName};
use super::commit::commit_collection;
use super::row_keys::{RowKey, destination_keys};
use super::units::{CollectionUnits, RowUnit};

/// Every version of each key, ascending by `sys_from`. A key is its
/// backed-up surrogate and the value of the identity column in its rows: the
/// declared primary key, else `id`. That value is `None` for a keyless row.
type KeyVersions = BTreeMap<(Surrogate, Option<String>), Vec<ColumnarRestoreVersion>>;

/// The value a row holds in its identity column, as INSERT reads it: the
/// declared primary key, else [`DEFAULT_IDENTITY_COLUMN`]. A row keyed by
/// `_rowid` alone names no key.
///
/// `composite_key` lists the key columns of a composite key, empty for a
/// single-column key. A composite key renders the identity string INSERT
/// binds, and a row that leaves a key column unset names no key.
fn row_key(
    row: &Value,
    declared_primary_key: Option<&str>,
    composite_key: &[String],
) -> Option<String> {
    let Value::Object(columns) = row else {
        return None;
    };
    if !composite_key.is_empty() {
        return crate::control::planner::sql_plan_convert::dml::composite_identity_of(
            composite_key,
            |column| columns.get(column).and_then(value_to_pk_string),
        );
    }
    columns
        .get(declared_primary_key.unwrap_or(DEFAULT_IDENTITY_COLUMN))
        .and_then(value_to_pk_string)
}

/// Group the decoded versions by key. `decoded` is ascending by `sys_from`,
/// so each key's versions stay in that order.
fn key_versions(
    collection: &str,
    decoded: DecodedColumnarRows,
    declared_primary_key: Option<&str>,
    composite_key: &[String],
) -> crate::Result<KeyVersions> {
    let mut keys: KeyVersions = BTreeMap::new();
    let DecodedColumnarRows {
        rows,
        surrogates,
        versions,
        ..
    } = decoded;
    for ((row, surrogate), version) in rows.iter().zip(surrogates).zip(versions) {
        let named = row_key(row, declared_primary_key, composite_key);
        let row = nodedb_types::value_to_msgpack(row).map_err(|e| Error::Serialization {
            format: "msgpack".into(),
            detail: format!("restore reissue: encode a row of columnar '{collection}': {e}"),
        })?;
        keys.entry((surrogate, named))
            .or_default()
            .push(ColumnarRestoreVersion {
                row,
                sys_from: version.sys_from,
                sys_to: version.sys_to,
            });
    }
    Ok(keys)
}

/// The key each restored key binds: the one the backup binds its surrogate
/// to, else the primary key its rows name, else [`RowKey::Keyless`]. The
/// backup's bind names one key, so where rows of several keys carry one
/// surrogate, each key binds the primary key its rows name. Every columnar
/// key holds a row at some system time, so a keyless key still re-issues.
fn key_bindings(
    keys: KeyVersions,
    pks: &HashMap<u32, &[u8]>,
) -> Vec<(RowKey, Vec<ColumnarRestoreVersion>)> {
    let mut keys_per_surrogate: HashMap<Surrogate, usize> = HashMap::new();
    for (backed_up, named) in keys.keys() {
        if named.is_some() {
            *keys_per_surrogate.entry(*backed_up).or_default() += 1;
        }
    }
    keys.into_iter()
        .map(|((backed_up, named), versions)| {
            let shared = keys_per_surrogate.get(&backed_up).copied().unwrap_or(0) > 1;
            let bind = pks.get(&backed_up.as_u32()).filter(|_| !shared);
            let key = match (bind, named) {
                (Some(pk), _) => RowKey::Carried(pk.to_vec()),
                (None, Some(named)) => RowKey::Carried(named.into_bytes()),
                (None, None) => RowKey::Keyless,
            };
            (key, versions)
        })
        .collect()
}

/// The unit one restored key re-issues as, under `surrogate` in the
/// destination. `pk` is the key the unit binds to `surrogate`.
fn key_unit(
    name: &RestoredName,
    schema_bytes: &[u8],
    surrogate: Surrogate,
    pk: &[u8],
    versions: Vec<ColumnarRestoreVersion>,
) -> crate::Result<RowUnit> {
    let stored = name.stored.as_str().to_string();
    let payload = ColumnarRestoreRedo {
        collection: stored.clone(),
        schema_bytes: schema_bytes.to_vec(),
        surrogate: surrogate.as_u32(),
        versions,
    }
    .encode()?;
    Ok(RowUnit {
        ops: vec![RedoSubRecord {
            record_type: RecordType::TimeseriesBatch as u32,
            payload,
        }],
        identities: vec![CarriedIdentity {
            collection: name.bare.clone(),
            pk_bytes: pk.to_vec(),
            surrogate,
        }],
        changes: Vec::new(),
        rows: Vec::new(),
        kv_keys: Vec::new(),
        columnar_keys: vec![RestoredColumnarKey {
            collection: stored,
            surrogate: surrogate.as_u32(),
        }],
        vector_rows: Vec::new(),
        synced_text: Vec::new(),
        timeseries: Vec::new(),
    })
}

/// Decode and re-issue every restored plain-columnar collection of one
/// database, one Calvin transaction per batch of keys. Each entry key is
/// `"{db}:{tid}:{collection}"`. `carried` names the key of each backed-up
/// surrogate. Returns the number of collections that re-issued a key.
pub(in crate::control::backup::restore) async fn reissue_columnar_keys(
    state: &SharedState,
    tenant_id: u64,
    target: DatabaseTarget,
    entries: Vec<(String, Vec<u8>)>,
    carried: &[CarriedBind],
) -> Result<usize, Error> {
    // Columnar segments are written with the WAL encryption key. Absent
    // when at-rest encryption is not configured.
    let kek = state.wal.encryption_key().cloned();
    let tenant = TenantId::new(tenant_id);
    let mut reissued = 0usize;
    for (entry_key, bytes) in entries {
        let name = target.resolve_scoped(&entry_key, tenant_id)?;
        let snap: nodedb_columnar::ColumnarEngineSnapshot =
            zerompk::from_msgpack(&bytes).map_err(|e| Error::Serialization {
                format: "msgpack".into(),
                detail: format!(
                    "restore reissue: deserialize ColumnarEngineSnapshot for '{}': {e}",
                    name.bare
                ),
            })?;
        let decoded = decode_snapshot_versions(&name.bare, snap, kek.as_ref())?;
        if decoded.rows.is_empty() {
            continue;
        }
        let schema_bytes = decoded.schema_bytes.clone();
        let stored =
            state
                .credentials
                .catalog()
                .get_collection(target.dest, tenant_id, &name.bare)?;
        let composite_key = stored
            .as_ref()
            .map_or(&[][..], |stored| stored.composite_declared_key());
        let declared_primary_key = stored
            .as_ref()
            .and_then(|stored| stored.single_declared_key().map(str::to_string));
        let keys = key_versions(
            &name.bare,
            decoded,
            declared_primary_key.as_deref(),
            composite_key,
        )?;

        // The key of each restored key, and the destination's surrogate of
        // each.
        let pks: HashMap<u32, &[u8]> = carried
            .iter()
            .filter(|bind| bind.collection == name.bare)
            .map(|bind| (bind.surrogate, bind.pk.as_slice()))
            .collect();
        let (bindings, versions): (Vec<RowKey>, Vec<Vec<ColumnarRestoreVersion>>) =
            key_bindings(keys, &pks).into_iter().unzip();
        let bound =
            destination_keys(state, name.key(target.dest), tenant, &name.bare, &bindings).await?;

        let mut units = Vec::with_capacity(bound.len());
        for ((surrogate, pk), versions) in bound.into_iter().zip(versions) {
            units.push(key_unit(&name, &schema_bytes, surrogate, &pk, versions)?);
        }
        let collection = CollectionUnits::rows(target.dest, name.bare.clone(), units);
        commit_collection(state, tenant, target.mark(), collection).await?;
        reissued += 1;
    }
    Ok(reissued)
}

#[cfg(test)]
#[path = "columnar_tests.rs"]
mod tests;
