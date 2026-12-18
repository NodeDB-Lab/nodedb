// SPDX-License-Identifier: BUSL-1.1

//! Materialize a streaming materialized view's rows for a `ProviderScan`.

use std::collections::HashMap;

use nodedb_types::DatabaseId;
use nodedb_types::Value;

use crate::control::SharedState;
use crate::control::security::identity::AuthenticatedIdentity;

/// Materialize rows for streaming materialized view `name`, or `Ok(None)` when
/// `name` is not a registered streaming MV in `(database_id, identity.tenant_id)`.
pub(super) fn streaming_mv_rows(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
) -> crate::Result<Option<Vec<Vec<u8>>>> {
    let Some(mv_state) =
        state
            .mv_registry
            .get_state(database_id, identity.tenant_id.as_u64(), name)
    else {
        return Ok(None);
    };

    let results = mv_state
        .read_results_with_status()
        .map_err(|e| crate::Error::Internal {
            detail: format!("streaming MV '{name}' read failed: {e}"),
        })?;

    let mut rows = Vec::with_capacity(results.len());
    for (group_key, agg_row, finalized) in results {
        let mut map = HashMap::with_capacity(mv_state.group_by_columns.len() + agg_row.len() + 1);
        let decoded_keys = crate::event::streaming_mv::group_key::decode_group_key(
            &group_key,
            mv_state.group_by_columns.len(),
        );
        for (col_name, key_val) in mv_state.group_by_columns.iter().zip(decoded_keys) {
            let val = match key_val {
                Some(s) => Value::String(s),
                None => Value::Null,
            };
            map.insert(col_name.clone(), val);
        }
        for (out_name, val) in agg_row {
            map.insert(out_name, val);
        }
        map.insert("finalized".to_string(), Value::Bool(finalized));
        let bytes =
            zerompk::to_msgpack_vec(&Value::Object(map)).map_err(|e| crate::Error::Internal {
                detail: format!("streaming MV '{name}' row encode failed: {e}"),
            })?;
        rows.push(bytes);
    }
    Ok(Some(rows))
}

#[cfg(test)]
mod tests {
    use crate::event::streaming_mv::group_key::{
        decode_group_key, encode_json_cell, join_encoded_segments,
    };

    #[test]
    fn group_key_roundtrip_into_value_map() {
        let encoded = join_encoded_segments(&[
            encode_json_cell(Some(&serde_json::json!("us-east"))),
            encode_json_cell(None),
        ]);
        let decoded = decode_group_key(&encoded, 2);
        assert_eq!(decoded, vec![Some("us-east".to_string()), None]);
    }
}
