// SPDX-License-Identifier: BUSL-1.1

//! The sync identity and stored valid interval of each row a stamped range
//! scan returns.
//!
//! A sync snapshot reads its rows with a range scan. Each envelope names the
//! row's document identity, the one its row push carries. A storage key is
//! internal and never names a sync row. A row body holds no valid interval,
//! so the scan also reads each row's current version stamps from storage.

use std::collections::HashMap;

use nodedb_types::columnar::StrictSchema;
use nodedb_types::{RowIdentity, StorageKey};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::stage_write::stored_row_identity;
use crate::data::executor::response_codec::{StampedRow, encode_stamped_document_rows};

/// The sync identity and stored valid interval of one scanned row.
pub(super) struct RowStamp {
    /// The identity INSERT minted for the row. A write event of the row
    /// carries the same one, so its row push names the same document.
    identity: RowIdentity,
    valid_from_ms: i64,
    valid_until_ms: i64,
}

/// How a scanned collection renders its rows' identities.
pub(super) struct StampRule<'a> {
    /// `Some` for a strict collection, whose stored bodies are Binary Tuples.
    pub strict_schema: Option<&'a StrictSchema>,
    /// The collection's declared key column, else `id`.
    pub identity_column: &'a str,
}

impl CoreLoop {
    /// The sync stamp of each `(key, stored body)` row in `rows`, keyed by
    /// the row's storage key text.
    ///
    /// The identity comes from the stored body by the rule INSERT mints it
    /// with: the declared key, else `id`, else `_rowid`, else the decimal
    /// surrogate.
    ///
    /// A row with no live current version is an error: the scan returned it,
    /// so storage holds one, and a missing interval is never read as all
    /// time.
    pub(super) fn scanned_row_stamps<'r>(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        rule: StampRule<'_>,
        rows: impl Iterator<Item = (&'r StorageKey, &'r [u8])>,
    ) -> crate::Result<HashMap<String, RowStamp>> {
        let mut stamps = HashMap::new();
        for (key, body) in rows {
            let (valid_from_ms, valid_until_ms) = self
                .sparse
                .versioned_current_validity(database_id, tid, collection, key)?
                .ok_or_else(|| crate::Error::Internal {
                    detail: format!(
                        "range scan of '{collection}': row {key} has no current version to \
                         name its valid interval"
                    ),
                })?;
            let identity =
                stored_row_identity(body, rule.strict_schema, Some(rule.identity_column), *key);
            stamps.insert(
                key.to_string(),
                RowStamp {
                    identity,
                    valid_from_ms,
                    valid_until_ms,
                },
            );
        }
        Ok(stamps)
    }
}

/// Encode `rows` as stamped envelopes. Each `(storage key text, body)` row
/// takes its document identity and interval from `stamps`.
pub(super) fn encode_stamped(
    collection: &str,
    rows: Vec<(String, Vec<u8>)>,
    mut stamps: HashMap<String, RowStamp>,
) -> crate::Result<Vec<u8>> {
    let mut stamped = Vec::with_capacity(rows.len());
    for (key, data) in rows {
        let stamp = stamps.remove(&key).ok_or_else(|| crate::Error::Internal {
            detail: format!("range scan of '{collection}': row {key} has no read sync stamp"),
        })?;
        stamped.push(StampedRow {
            id: stamp.identity.into_string(),
            data,
            valid_from_ms: stamp.valid_from_ms,
            valid_until_ms: stamp.valid_until_ms,
        });
    }
    Ok(encode_stamped_document_rows(&stamped))
}

#[cfg(test)]
mod tests {
    use nodedb_types::Surrogate;

    use crate::data::executor::response_codec::scan_stamped_rows;

    use super::*;

    fn stamp(identity: &str) -> RowStamp {
        RowStamp {
            identity: RowIdentity::from_user_key(identity),
            valid_from_ms: 100,
            valid_until_ms: 200,
        }
    }

    #[test]
    fn an_envelope_names_the_document_identity_not_the_storage_key() {
        let key = StorageKey::for_surrogate(Surrogate::new(42)).to_string();
        let body = nodedb_types::json_to_msgpack(&serde_json::json!({"id": "r1"})).expect("body");
        let stamps = HashMap::from([(key.clone(), stamp("r1"))]);

        let payload = encode_stamped("c", vec![(key, body)], stamps).expect("encode");
        let rows = scan_stamped_rows(&payload).expect("split");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, "r1");
        assert_eq!((rows[0].valid_from_ms, rows[0].valid_until_ms), (100, 200));
    }

    #[test]
    fn a_row_with_no_stamp_is_refused() {
        let key = StorageKey::for_surrogate(Surrogate::new(7)).to_string();
        let body = nodedb_types::json_to_msgpack(&serde_json::json!({"id": "r1"})).expect("body");
        assert!(encode_stamped("c", vec![(key, body)], HashMap::new()).is_err());
    }
}
