// SPDX-License-Identifier: Apache-2.0

//! Per-document snapshot export isolated from sibling rows.

use std::collections::HashMap;

use loro::{LoroValue, ValueOrContainer};

use crate::error::{CrdtError, Result};

use super::core::CrdtState;
use super::restore_containers;

const FNV_OFFSET_BASIS: u64 = 14695981039346656037;
const FNV_PRIME: u64 = 1099511628211;
const ROW_SNAPSHOT_DOMAIN: &[u8] = b"nodedb-crdt-row-snapshot-v1\0";
const MAX_LAMPORT_BITS: u64 = (1u64 << 43) - 1;
const HASH20_MASK: u64 = (1u64 << 20) - 1;

impl CrdtState {
    /// Current maximum oplog Lamport clock across the document frontiers.
    pub(crate) fn current_max_lamport(&self) -> u64 {
        self.doc
            .oplog_frontiers()
            .iter()
            .filter_map(|id| self.doc.get_change(loro::ID::new(id.peer, id.counter)))
            .map(|c| u64::from(c.lamport).saturating_add(u64::try_from(c.len).unwrap_or(u64::MAX)))
            .max()
            .unwrap_or(0)
    }

    /// Record the document's current max Lamport timestamp for `(collection, row_id)`.
    pub(in crate::state) fn record_row_lamport(&self, collection: &str, row_id: &str) {
        let lamport = self.current_max_lamport();
        self.row_last_lamport
            .borrow_mut()
            .insert((collection.to_owned(), row_id.to_owned()), lamport);
    }

    /// Drop recorded per-row Lamport timestamps for `collection`.
    pub(in crate::state) fn clear_collection_lamports(&self, collection: &str) {
        self.row_last_lamport
            .borrow_mut()
            .retain(|(c, _), _| c != collection);
    }

    /// Seed `row_last_lamport` for every existing row from `current_max_lamport`.
    pub(in crate::state) fn seed_all_row_lamports(&self) {
        let lamport = self.current_max_lamport();
        if let LoroValue::Map(roots) = self.doc.get_value() {
            let mut map: std::cell::RefMut<'_, HashMap<(String, String), u64>> =
                self.row_last_lamport.borrow_mut();
            for collection in roots.keys() {
                let coll = self.doc.get_map(collection.as_str());
                for row_id in coll.keys() {
                    map.insert((collection.to_string(), row_id.to_string()), lamport);
                }
            }
        }
    }

    /// Export a self-contained Loro snapshot for a single `(collection, row_id)`.
    ///
    /// Returns `Ok(None)` when the collection root or `row_id` is absent,
    /// without mutating or registering absent root maps.
    pub fn export_row_snapshot(&self, collection: &str, row_id: &str) -> Result<Option<Vec<u8>>> {
        let collection_exists = match self.doc.get_value() {
            LoroValue::Map(roots) => roots.contains_key(collection),
            _ => false,
        };
        if !collection_exists {
            return Ok(None);
        }

        let coll = self.doc.get_map(collection);
        let Some(voc) = coll.get(row_id) else {
            return Ok(None);
        };

        let deep = deep_value_of(&voc);
        let lamport = self
            .row_last_lamport
            .borrow()
            .get(&(collection.to_owned(), row_id.to_owned()))
            .copied()
            .unwrap_or(0);
        let peer_id = row_export_peer_id(self.peer_id, collection, row_id, lamport, &deep);

        let dst = Self::new_doc(peer_id)?;
        let dst_coll = dst.get_map(collection);
        restore_containers::rebuild_map_field(&dst_coll, row_id, voc)?;
        dst.commit();
        dst.export(loro::ExportMode::Snapshot)
            .map(Some)
            .map_err(|e| CrdtError::Loro(format!("row snapshot export failed: {e}")))
    }
}

fn row_export_peer_id(
    base_peer_id: u64,
    collection: &str,
    row_id: &str,
    lamport: u64,
    deep_value: &LoroValue,
) -> u64 {
    let mut hash = FNV_OFFSET_BASIS;
    fnv_mix_bytes(&mut hash, ROW_SNAPSHOT_DOMAIN);
    fnv_mix_bytes(&mut hash, &base_peer_id.to_le_bytes());
    fnv_mix_len_bytes(&mut hash, collection.as_bytes());
    fnv_mix_len_bytes(&mut hash, row_id.as_bytes());
    fnv_mix_loro_value(&mut hash, deep_value);

    let low20 = ((hash ^ (hash >> 20) ^ (hash >> 40)) & HASH20_MASK) | 1;
    (lamport.min(MAX_LAMPORT_BITS) << 20) | low20
}

fn deep_value_of(voc: &ValueOrContainer) -> LoroValue {
    match voc {
        ValueOrContainer::Value(v) => v.clone(),
        ValueOrContainer::Container(c) => match c {
            loro::Container::Map(m) => m.get_deep_value(),
            loro::Container::List(l) => l.get_deep_value(),
            loro::Container::MovableList(l) => l.get_deep_value(),
            loro::Container::Text(t) => LoroValue::String(t.to_string().into()),
            loro::Container::Tree(t) => t.get_value(),
            loro::Container::Counter(cnt) => LoroValue::Double(cnt.get_value()),
            loro::Container::Unknown(_) => LoroValue::Null,
        },
    }
}

fn fnv_mix_bytes(hash: &mut u64, bytes: &[u8]) {
    for &b in bytes {
        *hash ^= u64::from(b);
        *hash = hash.wrapping_mul(FNV_PRIME);
    }
}

fn fnv_mix_len_bytes(hash: &mut u64, bytes: &[u8]) {
    fnv_mix_bytes(hash, &(bytes.len() as u64).to_le_bytes());
    fnv_mix_bytes(hash, bytes);
}

fn fnv_mix_loro_value(hash: &mut u64, value: &LoroValue) {
    match value {
        LoroValue::Null => fnv_mix_bytes(hash, &[0]),
        LoroValue::Bool(b) => fnv_mix_bytes(hash, &[1, u8::from(*b)]),
        LoroValue::I64(i) => {
            fnv_mix_bytes(hash, &[2]);
            fnv_mix_bytes(hash, &i.to_le_bytes());
        }
        LoroValue::Double(f) => {
            fnv_mix_bytes(hash, &[3]);
            fnv_mix_bytes(hash, &f.to_bits().to_le_bytes());
        }
        LoroValue::String(s) => {
            fnv_mix_bytes(hash, &[4]);
            fnv_mix_len_bytes(hash, s.as_bytes());
        }
        LoroValue::Binary(b) => {
            fnv_mix_bytes(hash, &[5]);
            fnv_mix_len_bytes(hash, b);
        }
        LoroValue::List(items) => {
            fnv_mix_bytes(hash, &[6]);
            fnv_mix_bytes(hash, &(items.len() as u64).to_le_bytes());
            for item in items.iter() {
                fnv_mix_loro_value(hash, item);
            }
        }
        LoroValue::Map(map) => {
            fnv_mix_bytes(hash, &[7]);
            fnv_mix_bytes(hash, &(map.len() as u64).to_le_bytes());
            let mut entries: Vec<(&str, &LoroValue)> =
                map.iter().map(|(k, v)| (k.as_str(), v)).collect();
            entries.sort_unstable_by_key(|(a, _)| *a);
            for (k, v) in entries {
                fnv_mix_len_bytes(hash, k.as_bytes());
                fnv_mix_loro_value(hash, v);
            }
        }
        LoroValue::Container(cid) => {
            fnv_mix_bytes(hash, &[8]);
            let rendered = format!("{cid:?}");
            fnv_mix_len_bytes(hash, rendered.as_bytes());
        }
    }
}

#[cfg(test)]
mod tests {
    use loro::LoroValue;

    use super::*;

    fn s(v: &str) -> LoroValue {
        LoroValue::String(v.into())
    }

    #[test]
    fn absent_collection_or_row_returns_none_without_mutating() {
        let state = CrdtState::new(1).expect("state");
        assert_eq!(state.export_row_snapshot("notes", "a").unwrap(), None);
        assert!(state.collection_names().is_empty());

        state
            .upsert("notes", "a", &[("body", s("alpha"))])
            .expect("upsert");
        assert_eq!(state.export_row_snapshot("notes", "missing").unwrap(), None);
    }

    #[test]
    fn exported_snapshot_is_isolated_from_siblings() {
        let state = CrdtState::new(7).expect("state");
        state
            .upsert("notes", "a", &[("body", s("first note"))])
            .expect("upsert a");
        state
            .upsert("notes", "b", &[("body", s("secret sibling payload"))])
            .expect("upsert b");

        let snap_a = state
            .export_row_snapshot("notes", "a")
            .unwrap()
            .expect("row a snapshot");
        assert!(
            !snap_a
                .windows(b"secret sibling payload".len())
                .any(|w| w == b"secret sibling payload"),
            "row snapshot must not contain sibling payload"
        );

        let dst = CrdtState::new(9).expect("dst");
        dst.import(&snap_a).expect("import a");
        assert_eq!(dst.row_ids("notes"), vec!["a".to_string()]);
        assert_eq!(dst.read_field("notes", "a", "body"), Some(s("first note")));
    }

    #[test]
    fn exported_snapshot_is_byte_invariant_across_sibling_edits() {
        let state = CrdtState::new(3).expect("state");
        state
            .upsert("notes", "a", &[("body", s("alpha"))])
            .expect("upsert a");
        state
            .upsert("notes", "d", &[("body", s("delta"))])
            .expect("upsert d");

        let before = state
            .export_row_snapshot("notes", "a")
            .unwrap()
            .expect("snap before");

        state
            .set_fields("notes", "d", &[("body", s("delta edited"))])
            .expect("edit d");
        state
            .upsert("notes", "e", &[("body", s("epsilon"))])
            .expect("insert e");
        state.delete("notes", "d").expect("delete d");

        let after = state
            .export_row_snapshot("notes", "a")
            .unwrap()
            .expect("snap after");
        assert_eq!(after, before);
    }

    #[test]
    fn round_trip_import_v1_then_v2_converges_deterministically() {
        let src = CrdtState::new(11).expect("src");
        src.upsert(
            "notes",
            "a",
            &[("id", s("a")), ("title", s("Alpha")), ("body", s("v1"))],
        )
        .expect("v1");
        src.list_insert_fields(
            "notes",
            "a",
            "blocks",
            0,
            &[("text".to_string(), s("block-1"))],
        )
        .expect("block");
        let v1 = src.export_row_snapshot("notes", "a").unwrap().expect("v1");

        src.set_fields("notes", "a", &[("body", s("v2"))])
            .expect("v2");
        let v2 = src.export_row_snapshot("notes", "a").unwrap().expect("v2");

        // Revert back to the v1 body string to verify Lamport ordering dominates hash tie-breaks.
        src.set_fields("notes", "a", &[("body", s("v1"))])
            .expect("v3");
        let v3 = src.export_row_snapshot("notes", "a").unwrap().expect("v3");

        let dst = CrdtState::new(22).expect("dst");
        dst.import(&v1).expect("import v1");
        assert_eq!(dst.read_field("notes", "a", "body"), Some(s("v1")));
        assert_eq!(dst.list_length("notes", "a", "blocks").unwrap(), 1);

        dst.import(&v2).expect("import v2");
        assert_eq!(dst.read_field("notes", "a", "body"), Some(s("v2")));

        dst.import(&v3).expect("import v3");
        assert_eq!(dst.read_field("notes", "a", "body"), Some(s("v1")));
    }

    #[test]
    fn import_updates_lamport_only_for_changed_rows() {
        let state = CrdtState::new(1).expect("state");
        state
            .upsert("notes", "a", &[("body", s("a1"))])
            .expect("upsert a");
        state
            .upsert("notes", "b", &[("body", s("b1"))])
            .expect("upsert b");
        let lamport_a = state
            .row_last_lamport
            .borrow()
            .get(&("notes".into(), "a".into()))
            .copied();
        let lamport_b = state
            .row_last_lamport
            .borrow()
            .get(&("notes".into(), "b".into()))
            .copied();

        let peer = CrdtState::new(2).expect("peer");
        peer.import(&state.export_snapshot().expect("snapshot"))
            .expect("seed peer");
        let vv = peer.oplog_version_vector();
        peer.set_fields("notes", "b", &[("body", s("b2"))])
            .expect("edit b");
        let delta = peer.export_updates_since(&vv).expect("delta");

        state.import(&delta).expect("import delta");
        assert_eq!(
            state
                .row_last_lamport
                .borrow()
                .get(&("notes".into(), "a".into()))
                .copied(),
            lamport_a,
            "untouched sibling row lamport must not change on import"
        );
        assert!(
            state
                .row_last_lamport
                .borrow()
                .get(&("notes".into(), "b".into()))
                .copied()
                > lamport_b,
            "imported row lamport must advance"
        );
    }

    #[test]
    fn rekey_seeds_row_lamports() {
        let state = CrdtState::new(1).expect("state");
        state
            .upsert("notes", "a", &[("body", s("alpha"))])
            .expect("upsert a");
        let rekeyed = state.rekey("notes", 2).expect("rekey");
        assert!(
            rekeyed
                .state
                .row_last_lamport
                .borrow()
                .get(&("notes".into(), "a".into()))
                .copied()
                .is_some_and(|l| l > 0)
        );
    }
}
