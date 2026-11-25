// SPDX-License-Identifier: BUSL-1.1

//! The system-time column of a KV all-versions scan.
//!
//! A past cut reads every row visible there, deleted-since rows included.
//! The secondary indexes hold current values only, so the scan reads every
//! visible row and checks every predicate on it. An all-versions scan reads
//! every version of every row, oldest first per key. Each emitted row
//! carries `_ts_system`: the millisecond of the write that set the version.

use nodedb_types::{Value, ordinal_to_ms};

/// The system-time column an all-versions row carries.
pub(in crate::data::executor) const TS_SYSTEM_COLUMN: &str = "_ts_system";

/// `row` with `_ts_system` set to the millisecond of ordinal `sys_from`.
pub(in crate::data::executor) fn with_ts_system(
    row: &[u8],
    sys_from: i64,
) -> crate::Result<Vec<u8>> {
    let stamp =
        nodedb_types::value_to_msgpack(&Value::Integer(ordinal_to_ms(sys_from))).map_err(|e| {
            crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!("encode kv all-versions {TS_SYSTEM_COLUMN}: {e}"),
            }
        })?;
    Ok(nodedb_query::msgpack_scan::writer::merge_fields(
        row,
        &[(TS_SYSTEM_COLUMN, stamp.as_slice())],
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_all_versions_row_carries_its_system_millisecond() {
        let row = nodedb_types::value_to_msgpack(&Value::Object(
            [("id".to_string(), Value::String("k".into()))]
                .into_iter()
                .collect(),
        ))
        .expect("encode row");
        let stamped = with_ts_system(&row, 42 * 1_000_000 + 7).expect("stamp");
        let Value::Object(fields) = nodedb_types::value_from_msgpack(&stamped).expect("decode")
        else {
            panic!("an object row stays an object");
        };
        assert_eq!(fields.get(TS_SYSTEM_COLUMN), Some(&Value::Integer(42)));
        assert_eq!(fields.get("id"), Some(&Value::String("k".into())));
    }
}
