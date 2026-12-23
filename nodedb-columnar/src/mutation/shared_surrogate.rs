// SPDX-License-Identifier: Apache-2.0

//! Live rows that share one surrogate.
//!
//! A surrogate names one live row. A store can still hold two live rows under
//! one surrogate, when a row kept its surrogate across a primary-key change
//! and another row then took the old key. Each row stays bound to its own
//! primary key, so key reads and scans are exact. An index keyed by surrogate
//! holds one entry for both rows.

use std::collections::BTreeMap;

use nodedb_types::surrogate::Surrogate;

use super::MutationEngine;

/// The live rows bound to one surrogate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedSurrogate {
    pub surrogate: Surrogate,
    /// The encoded primary key of each row, ascending. At least two.
    pub keys: Vec<Vec<u8>>,
}

impl MutationEngine {
    /// Every surrogate that two or more live rows share, ascending.
    ///
    /// `flushed` is the surrogate table of each flushed segment: segment `n`
    /// is `flushed[n - 1]`. A row with no recorded surrogate shares none.
    pub fn shared_live_surrogates(
        &self,
        flushed: &[Vec<Option<Surrogate>>],
    ) -> Vec<SharedSurrogate> {
        let memtable = self.memtable_segment_id();
        let mut by_surrogate: BTreeMap<u32, Vec<Vec<u8>>> = BTreeMap::new();
        for (key, location) in self.pk_index().iter() {
            let table = if location.segment_id == memtable {
                Some(self.memtable_surrogates())
            } else {
                location
                    .segment_id
                    .checked_sub(1)
                    .and_then(|index| usize::try_from(index).ok())
                    .and_then(|index| flushed.get(index))
                    .map(Vec::as_slice)
            };
            let surrogate = table
                .and_then(|table| table.get(location.row_index as usize))
                .copied()
                .flatten();
            if let Some(surrogate) = surrogate {
                by_surrogate
                    .entry(surrogate.as_u32())
                    .or_default()
                    .push(key.to_vec());
            }
        }
        by_surrogate
            .into_iter()
            .filter(|(_, keys)| keys.len() > 1)
            .map(|(surrogate, mut keys)| {
                keys.sort();
                SharedSurrogate {
                    surrogate: Surrogate::new(surrogate),
                    keys,
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
    use nodedb_types::value::Value;

    use super::*;

    fn engine() -> MutationEngine {
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ])
        .expect("valid schema");
        MutationEngine::new("docs".into(), schema)
    }

    fn insert(engine: &mut MutationEngine, id: &str, surrogate: u32) {
        engine
            .insert_with_surrogate(
                &[Value::String(id.into())],
                Surrogate::new(surrogate),
                i64::from(surrogate),
            )
            .expect("insert");
    }

    /// Rejects a load that refuses the store, and a report that misses the
    /// pair. Mutation: compare `keys.len() > 2`, and the list is empty.
    #[test]
    fn two_live_rows_under_one_surrogate_load_and_are_named() {
        let mut engine = engine();
        insert(&mut engine, "b", 7);
        insert(&mut engine, "a", 7);
        insert(&mut engine, "c", 8);

        let snapshot = engine.export_snapshot(&[], &[]).expect("snapshot");
        let (loaded, _, flushed) =
            MutationEngine::from_snapshot(snapshot).expect("a shared surrogate loads");

        assert_eq!(
            loaded.shared_live_surrogates(&flushed),
            vec![SharedSurrogate {
                surrogate: Surrogate::new(7),
                keys: vec![b"a".to_vec(), b"b".to_vec()],
            }]
        );
    }

    /// Rejects a report that counts an ended version as a live row. Mutation:
    /// walk the surrogate tables instead of `pk_index`, and surrogate 7 is
    /// reported.
    #[test]
    fn an_ended_version_shares_no_surrogate() {
        let mut engine = engine();
        insert(&mut engine, "a", 7);
        engine
            .delete(&Value::String("a".into()), 9)
            .expect("delete");
        insert(&mut engine, "a", 7);
        assert!(engine.shared_live_surrogates(&[]).is_empty());
    }
}
