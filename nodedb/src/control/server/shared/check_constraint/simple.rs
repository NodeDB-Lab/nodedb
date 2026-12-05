// SPDX-License-Identifier: BUSL-1.1

//! SQL literal formatting helper shared with the subquery CHECK evaluator.

/// Convert a `Value` to SQL literal text through the canonical shared implementation.
pub(super) fn value_to_sql_literal(value: &nodedb_types::Value) -> String {
    value.to_sql_literal()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn value_to_sql_literal_escapes_quotes() {
        let val = nodedb_types::Value::String("it's a test".into());
        assert_eq!(value_to_sql_literal(&val), "'it''s a test'");
    }

    #[test]
    fn value_to_sql_literal_delegates_to_shared_implementation() {
        let value = nodedb_types::Value::Record {
            table: "ta'ble".into(),
            id: "id".into(),
        };
        assert_eq!(value_to_sql_literal(&value), value.to_sql_literal());
    }
}
