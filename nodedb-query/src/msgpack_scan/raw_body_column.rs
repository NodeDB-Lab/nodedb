// SPDX-License-Identifier: Apache-2.0

//! The one naming rule for a raw KV body: which declared column it holds.

use crate::msgpack_scan::kv_body::RAW_BODY_FIELD;

/// The value column a raw body of a KV collection holds, by the name a read
/// shows. A column named `value` holds it. Else the one value column does. A
/// collection with no value column shows `value`. `None` when several value
/// columns are declared and none is `value`: a raw body names none of them.
pub fn raw_body_column(schema: &nodedb_types::columnar::StrictSchema) -> Option<&str> {
    let mut value_columns = schema.columns.iter().filter(|c| !c.primary_key);
    if value_columns.clone().any(|c| c.name == RAW_BODY_FIELD) {
        return Some(RAW_BODY_FIELD);
    }
    match (value_columns.next(), value_columns.next()) {
        (_, Some(_)) => None,
        // The row carries the entry's key under `key`, so a read shows this
        // column's raw body as `value`.
        (Some(column), None) if column.name != "key" => Some(column.name.as_str()),
        _ => Some(RAW_BODY_FIELD),
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

    use super::raw_body_column;

    /// Wrong value: `value` for the one column `qty`, a field the collection
    /// does not declare. Mutation that turns it red: answer `value` always.
    #[test]
    fn a_raw_body_takes_the_name_of_the_value_column() {
        let named = |columns: &[&str]| {
            let mut defs = vec![ColumnDef::required("id", ColumnType::String).with_primary_key()];
            defs.extend(
                columns
                    .iter()
                    .map(|name| ColumnDef::nullable(*name, ColumnType::Int64)),
            );
            let schema = StrictSchema::new(defs).expect("schema");
            raw_body_column(&schema).map(str::to_owned)
        };
        assert_eq!(named(&["qty"]).as_deref(), Some("qty"));
        assert_eq!(named(&[]).as_deref(), Some("value"));
        assert_eq!(named(&["key"]).as_deref(), Some("value"));
        assert_eq!(named(&["qty", "value"]).as_deref(), Some("value"));
        assert_eq!(named(&["qty", "note"]), None);
    }
}
