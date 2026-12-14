// SPDX-License-Identifier: Apache-2.0

//! Non-mutating document-to-document merge delta generation.

use loro::{LoroMap, LoroValue, ValueOrContainer};

use crate::error::{CrdtError, Result};

use super::core::CrdtState;
use super::restore_containers;

impl CrdtState {
    /// Generate a Loro update delta that merges `source_id` into `target_id`
    /// within `collection`, without mutating `self`.
    ///
    /// Returns `Ok(None)` if `collection` or `source_id` is absent.
    /// Returns `Ok(Some(Vec::new()))` when `source_id == target_id` or when the
    /// merge emits no operations.
    pub fn preview_merge_document(
        &self,
        collection: &str,
        source_id: &str,
        target_id: &str,
    ) -> Result<Option<Vec<u8>>> {
        let pending_operations = self.doc.get_pending_txn_len();
        if pending_operations != 0 {
            return Err(CrdtError::PreviewSourceTransactionPending {
                operations: pending_operations,
            });
        }

        let collection_exists = match self.doc.get_value() {
            LoroValue::Map(roots) => roots.contains_key(collection),
            _ => false,
        };
        if !collection_exists {
            return Ok(None);
        }

        let coll = self.doc.get_map(collection);
        match coll.get(source_id) {
            None => return Ok(None),
            Some(ValueOrContainer::Container(loro::Container::Map(_))) => {}
            Some(other) => {
                return Err(CrdtError::NonMapRowValue {
                    collection: collection.to_string(),
                    row_id: source_id.to_string(),
                    value: describe_non_map(&other),
                });
            }
        }

        if source_id == target_id {
            return Ok(Some(Vec::new()));
        }

        let working = self.doc.fork();
        let base = working.oplog_vv();
        if working.peer_id() == self.peer_id || base.get(&working.peer_id()).is_some() {
            let distinct = distinct_fork_peer_id(self.peer_id, &base);
            working
                .set_peer_id(distinct)
                .map_err(|e| CrdtError::Loro(format!("merge preview fork peer id: {e}")))?;
        }

        let working_coll = working.get_map(collection);
        let Some(ValueOrContainer::Container(loro::Container::Map(source_map))) =
            working_coll.get(source_id)
        else {
            return Ok(None);
        };

        match working_coll.get(target_id) {
            Some(ValueOrContainer::Container(loro::Container::Map(target_map))) => {
                merge_row_maps(&target_map, &source_map, target_id)?;
            }
            _ => {
                restore_containers::rebuild_map_field(
                    &working_coll,
                    target_id,
                    ValueOrContainer::Container(loro::Container::Map(source_map)),
                )?;
                if let Some(ValueOrContainer::Container(loro::Container::Map(target_map))) =
                    working_coll.get(target_id)
                {
                    rewrite_copied_id(&target_map, target_id)?;
                }
            }
        }

        working.commit();
        if working.oplog_vv() == base {
            return Ok(Some(Vec::new()));
        }

        working
            .export(loro::ExportMode::updates(&base))
            .map(Some)
            .map_err(|e| CrdtError::Loro(format!("merge preview delta export: {e}")))
    }
}

fn merge_row_maps(dst: &LoroMap, src: &LoroMap, target_id: &str) -> Result<()> {
    for key in src.keys() {
        let Some(src_val) = src.get(&key) else {
            continue;
        };
        if key.as_ref() == "id" {
            if !dst
                .get("id")
                .as_ref()
                .is_some_and(|cur| is_string_value(cur, target_id))
            {
                dst.insert("id", LoroValue::String(target_id.to_owned().into()))
                    .map_err(|e| CrdtError::Loro(format!("merge target id '{target_id}': {e}")))?;
            }
            continue;
        }
        if let (
            ValueOrContainer::Container(loro::Container::Map(src_child)),
            Some(ValueOrContainer::Container(loro::Container::Map(dst_child))),
        ) = (&src_val, dst.get(&key))
        {
            merge_nested_maps(&dst_child, src_child)?;
        } else {
            restore_containers::rebuild_map_field(dst, &key, src_val)?;
        }
    }
    Ok(())
}

fn merge_nested_maps(dst: &LoroMap, src: &LoroMap) -> Result<()> {
    for key in src.keys() {
        let Some(src_val) = src.get(&key) else {
            continue;
        };
        if let (
            ValueOrContainer::Container(loro::Container::Map(src_child)),
            Some(ValueOrContainer::Container(loro::Container::Map(dst_child))),
        ) = (&src_val, dst.get(&key))
        {
            merge_nested_maps(&dst_child, src_child)?;
        } else {
            restore_containers::rebuild_map_field(dst, &key, src_val)?;
        }
    }
    Ok(())
}

fn rewrite_copied_id(dst: &LoroMap, target_id: &str) -> Result<()> {
    if dst.get("id").is_some()
        && !dst
            .get("id")
            .as_ref()
            .is_some_and(|cur| is_string_value(cur, target_id))
    {
        dst.insert("id", LoroValue::String(target_id.to_owned().into()))
            .map_err(|e| CrdtError::Loro(format!("merge target id '{target_id}': {e}")))?;
    }
    Ok(())
}

fn is_string_value(voc: &ValueOrContainer, expected: &str) -> bool {
    matches!(voc, ValueOrContainer::Value(LoroValue::String(s)) if s.as_str() == expected)
}

fn distinct_fork_peer_id(base_peer_id: u64, base: &loro::VersionVector) -> u64 {
    const MASK63: u64 = (1u64 << 63) - 1;
    let mut candidate = base_peer_id.wrapping_add(1) & MASK63;
    loop {
        if candidate != 0 && candidate != base_peer_id && base.get(&candidate).is_none() {
            return candidate;
        }
        candidate = candidate.wrapping_add(1) & MASK63;
    }
}

fn describe_non_map(voc: &ValueOrContainer) -> String {
    match voc {
        ValueOrContainer::Value(value) => format!("the scalar {value:?}"),
        ValueOrContainer::Container(container) => format!("a {:?} container", container.get_type()),
    }
}

#[cfg(test)]
mod tests {
    use loro::{LoroMap, LoroValue, ValueOrContainer};

    use super::*;
    use crate::state::CrdtDeltaPreviewLimits;

    fn s(v: &str) -> LoroValue {
        LoroValue::String(v.into())
    }

    #[test]
    fn merge_into_existing_target_preserves_untouched_fields_and_target_id() {
        let state = CrdtState::new(1).expect("state");
        state
            .upsert(
                "notes",
                "a",
                &[
                    ("id", s("a")),
                    ("title", s("Alpha")),
                    ("body", s("from a")),
                    ("tag", s("shared")),
                ],
            )
            .expect("upsert a");
        state
            .upsert(
                "notes",
                "b",
                &[("id", s("b")), ("title", s("Beta")), ("extra", s("keep-b"))],
            )
            .expect("upsert b");

        // Add nested maps to verify recursive merge.
        let src_meta = match state.doc.get_map("notes").get("a") {
            Some(ValueOrContainer::Container(loro::Container::Map(m))) => {
                m.insert_container("meta", LoroMap::new()).unwrap()
            }
            _ => unreachable!(),
        };
        src_meta.insert("author", "alice").unwrap();
        let dst_meta = match state.doc.get_map("notes").get("b") {
            Some(ValueOrContainer::Container(loro::Container::Map(m))) => {
                m.insert_container("meta", LoroMap::new()).unwrap()
            }
            _ => unreachable!(),
        };
        dst_meta.insert("pinned", true).unwrap();
        state.doc.commit();

        let delta = state
            .preview_merge_document("notes", "a", "b")
            .unwrap()
            .expect("source exists");
        assert!(!delta.is_empty());

        let preview = state
            .preview_delta(&delta, "notes", "b", CrdtDeltaPreviewLimits::default())
            .expect("preview merge delta");
        assert_eq!(preview.write_set, vec![("notes".into(), "b".into())]);

        let imported = state.import_with_write_set(&delta);
        imported.outcome.expect("import merge delta");

        assert_eq!(state.read_field("notes", "b", "id"), Some(s("b")));
        assert_eq!(state.read_field("notes", "b", "title"), Some(s("Alpha")));
        assert_eq!(state.read_field("notes", "b", "body"), Some(s("from a")));
        assert_eq!(state.read_field("notes", "b", "tag"), Some(s("shared")));
        assert_eq!(state.read_field("notes", "b", "extra"), Some(s("keep-b")));
        assert_eq!(
            state.read_field("notes", "a", "extra"),
            None,
            "source document must stay unmodified"
        );
        let Some(LoroValue::Map(deep_b)) = state.read_row_deep("notes", "b") else {
            panic!("expected deep map for b");
        };
        let Some(LoroValue::Map(meta_b)) = deep_b.get("meta") else {
            panic!("expected nested meta map");
        };
        assert_eq!(meta_b.get("author"), Some(&s("alice")));
        assert_eq!(meta_b.get("pinned"), Some(&LoroValue::Bool(true)));
    }

    #[test]
    fn merge_into_absent_target_creates_target_with_target_id() {
        let state = CrdtState::new(1).expect("state");
        state
            .upsert(
                "notes",
                "a",
                &[("id", s("a")), ("title", s("Alpha")), ("body", s("from a"))],
            )
            .expect("upsert a");

        let delta = state
            .preview_merge_document("notes", "a", "c")
            .unwrap()
            .expect("source exists");
        assert!(!delta.is_empty());

        let imported = state.import_with_write_set(&delta);
        imported.outcome.expect("import merge delta");

        assert_eq!(state.read_field("notes", "c", "id"), Some(s("c")));
        assert_eq!(state.read_field("notes", "c", "title"), Some(s("Alpha")));
        assert_eq!(state.read_field("notes", "c", "body"), Some(s("from a")));
    }

    #[test]
    fn merge_self_returns_empty_delta_and_missing_source_returns_none() {
        let state = CrdtState::new(1).expect("state");
        assert_eq!(
            state.preview_merge_document("notes", "a", "b").unwrap(),
            None
        );
        assert!(state.collection_names().is_empty());

        state
            .upsert("notes", "a", &[("title", s("Alpha"))])
            .expect("upsert a");
        assert_eq!(
            state.preview_merge_document("notes", "a", "a").unwrap(),
            Some(Vec::new())
        );
        assert_eq!(
            state
                .preview_merge_document("notes", "missing", "a")
                .unwrap(),
            None
        );
    }

    #[test]
    fn merge_never_overwrites_target_id_with_foreign_source_id() {
        let state = CrdtState::new(1).expect("state");
        state
            .upsert("notes", "a", &[("id", s("foreign")), ("body", s("from a"))])
            .expect("upsert a");
        state
            .upsert("notes", "b", &[("id", s("b")), ("body", s("from b"))])
            .expect("upsert b");

        let delta_existing = state
            .preview_merge_document("notes", "a", "b")
            .unwrap()
            .expect("delta");
        state.import(&delta_existing).expect("apply existing");
        assert_eq!(state.read_field("notes", "b", "id"), Some(s("b")));
        assert_eq!(state.read_field("notes", "b", "body"), Some(s("from a")));

        let delta_absent = state
            .preview_merge_document("notes", "a", "c")
            .unwrap()
            .expect("delta");
        state.import(&delta_absent).expect("apply absent");
        assert_eq!(state.read_field("notes", "c", "id"), Some(s("c")));
        assert_eq!(state.read_field("notes", "c", "body"), Some(s("from a")));
    }
}
