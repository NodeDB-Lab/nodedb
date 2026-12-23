// SPDX-License-Identifier: BUSL-1.1

//! The warning for live columnar rows that share one surrogate.
//!
//! A surrogate names one live row. A store written while a primary-key change
//! kept the row's surrogate can hold two. The loader reports them and loads
//! the store: every replica then holds the same rows, and each row stays
//! readable by its primary key. The Data Plane allocates no surrogate, so it
//! cannot separate the rows itself.

use nodedb_columnar::MutationEngine;
use nodedb_types::Surrogate;
use nodedb_types::columnar::{ColumnType, ColumnarSchema};

/// Warn about every surrogate two or more live rows of `engine` share.
/// `flushed` is the surrogate table of each flushed segment.
pub(crate) fn warn_shared_live_surrogates(
    engine: &MutationEngine,
    flushed: &[Vec<Option<Surrogate>>],
) {
    for shared in engine.shared_live_surrogates(flushed) {
        let keys: Vec<String> = shared
            .keys
            .iter()
            .map(|key| readable_key(engine.schema(), key))
            .collect();
        tracing::warn!(
            collection = engine.collection(),
            surrogate = shared.surrogate.as_u32(),
            keys = %keys.join(", "),
            "live rows share one surrogate, so text and vector search can miss one of them; \
             DELETE the rows with these primary keys and INSERT them again"
        );
    }
}

/// An encoded primary key as an operator can type it: an integer or text
/// when the bytes hold one, else the bytes in hexadecimal.
fn readable_key(schema: &ColumnarSchema, key: &[u8]) -> String {
    let mut key_columns = schema.columns.iter().filter(|c| c.primary_key);
    if let (Some(column), None) = (key_columns.next(), key_columns.next())
        && matches!(column.column_type, ColumnType::Int64)
        && let Ok(bytes) = <[u8; 8]>::try_from(key)
    {
        return ((u64::from_be_bytes(bytes) ^ (1u64 << 63)) as i64).to_string();
    }
    match std::str::from_utf8(key) {
        Ok(text) if !text.chars().any(char::is_control) => format!("'{text}'"),
        _ => key.iter().fold(String::from("0x"), |mut out, byte| {
            out.push_str(&format!("{byte:02x}"));
            out
        }),
    }
}

#[cfg(test)]
mod tests {
    use nodedb_columnar::pk_index::encode_pk;
    use nodedb_types::Value;
    use nodedb_types::columnar::ColumnDef;

    use super::*;

    fn schema(column_type: ColumnType) -> ColumnarSchema {
        ColumnarSchema::new(vec![
            ColumnDef::required("id", column_type).with_primary_key(),
        ])
        .expect("valid schema")
    }

    /// Rejects raw key bytes in the warning. Mutation: drop the sign flip,
    /// and -5 reads as a large positive number.
    #[test]
    fn a_key_reads_as_the_operator_types_it() {
        let int = schema(ColumnType::Int64);
        assert_eq!(readable_key(&int, &encode_pk(&Value::Integer(-5))), "-5");
        let text = schema(ColumnType::String);
        assert_eq!(
            readable_key(&text, &encode_pk(&Value::String("ali".into()))),
            "'ali'"
        );
        assert_eq!(readable_key(&text, &[0x80, 0x01]), "0x8001");
    }
}
