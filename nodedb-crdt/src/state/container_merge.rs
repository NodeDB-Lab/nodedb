// SPDX-License-Identifier: Apache-2.0

//! Deterministic merge of competing per-row `LoroMap` containers.
//!
//! When a peer edits a row it never received CRDT history for (for example a
//! row created by another device before sync history attached, or two offline
//! devices creating the same `row_id`), Loro receives two distinct `LoroMap`
//! containers under `collection[row_id]`. Standard Loro map merge picks one
//! container wholesale and silently discards the other's edits.
//!
//! Routing preview, live apply, and WAL replay through this module keeps all
//! three paths bit-identical: both the losing container's changed fields and
//! the winning container's untouched fields survive under the reserved
//! [`ORIGIN_MERGE_PEER_ID`].

use std::collections::BTreeMap;

use loro::{Container, ContainerID, ContainerTrait, LoroDoc, LoroMap, LoroValue, ValueOrContainer};

use crate::error::{CrdtError, Result};

/// Reserved peer ID ("NDB_MERG") used when Origin synthesizes a deterministic
/// container-merge operation across competing `LoroMap` containers for one row.
pub const ORIGIN_MERGE_PEER_ID: u64 = 0x4E44_425F_4D45_5247;

/// Snapshot of a row's container identity and scalar fields before an import.
pub(in crate::state) struct ExistingRowSnapshot {
    pub cid: ContainerID,
    pub fields: BTreeMap<String, LoroValue>,
}

/// Snapshot of a competing row container found inside an isolated delta doc.
pub(in crate::state) struct CompetingDeltaRow {
    pub cid: ContainerID,
    pub fields: Option<BTreeMap<String, LoroValue>>,
}

/// Read `(collection[row_id]'s ContainerID, scalar fields)` without creating
/// an absent collection root map.
pub(in crate::state) fn existing_row_snapshot(
    doc: &LoroDoc,
    collection: &str,
    row_id: &str,
) -> Option<ExistingRowSnapshot> {
    if !collection_root_exists(doc, collection) {
        return None;
    }
    let cid = row_container_id_existing(doc, collection, row_id)?;
    let fields = read_row_fields_sorted_existing(doc, collection, row_id)?;
    Some(ExistingRowSnapshot { cid, fields })
}

/// Inspect `delta` in a fresh isolated `LoroDoc` to see whether it creates a
/// self-contained `LoroMap` container at `collection[row_id]`.
pub(in crate::state) fn inspect_competing_delta_row(
    delta: &[u8],
    collection: &str,
    row_id: &str,
) -> Option<CompetingDeltaRow> {
    let iso = LoroDoc::new();
    let status = iso.import(delta).ok()?;
    if status.pending.is_some() {
        return None;
    }
    if !collection_root_exists(&iso, collection) {
        return None;
    }
    let cid = row_container_id_existing(&iso, collection, row_id)?;
    let fields = read_row_fields_sorted_existing(&iso, collection, row_id);
    Some(CompetingDeltaRow { cid, fields })
}

/// After `delta` has been imported into `doc`, reconcile a competing container
/// creation so neither side's edits are silently discarded.
///
/// Always restores `restore_peer_id` before returning, even on error.
/// Returns `Ok(true)` when a merge write was committed under
/// [`ORIGIN_MERGE_PEER_ID`].
pub(in crate::state) fn reconcile_competing_container(
    doc: &LoroDoc,
    restore_peer_id: u64,
    collection: &str,
    row_id: &str,
    existing: &ExistingRowSnapshot,
    incoming: &CompetingDeltaRow,
) -> Result<bool> {
    if incoming.cid == existing.cid {
        return Ok(false);
    }
    let winning_cid = if collection_root_exists(doc, collection) {
        row_container_id_existing(doc, collection, row_id)
    } else {
        None
    };

    let merge_res = (|| -> Result<bool> {
        doc.set_peer_id(ORIGIN_MERGE_PEER_ID)
            .map_err(|e| CrdtError::Loro(format!("set merge peer_id: {e}")))?;

        match &incoming.fields {
            Some(client_fields) => {
                // Determine keys to write onto the winning row container in
                // deterministic sorted order.
                let mut to_write: Vec<(&str, LoroValue)> = Vec::new();
                if winning_cid.as_ref() == Some(&existing.cid) {
                    // Existing container won LWW: replay client's changed or
                    // newly added keys so the client's edit is not dropped.
                    for (key, value) in client_fields {
                        if existing.fields.get(key) != Some(value) {
                            to_write.push((key.as_str(), value.clone()));
                        }
                    }
                } else {
                    // Incoming container won LWW: restore any keys from the
                    // existing row that the incoming snapshot omitted.
                    for (key, value) in &existing.fields {
                        if !client_fields.contains_key(key) {
                            to_write.push((key.as_str(), value.clone()));
                        }
                    }
                }
                if to_write.is_empty() {
                    return Ok(false);
                }
                let row = ensure_row_map(doc, collection, row_id)?;
                for (key, value) in to_write {
                    if !matches!(row.get(key), Some(ValueOrContainer::Container(_))) {
                        row.insert(key, value)
                            .map_err(|e| CrdtError::Loro(format!("merge insert {key}: {e}")))?;
                    }
                }
                doc.commit();
                Ok(true)
            }
            None => {
                doc.get_map(collection)
                    .delete(row_id)
                    .map_err(|e| CrdtError::Loro(format!("merge delete {row_id}: {e}")))?;
                doc.commit();
                Ok(true)
            }
        }
    })();

    let _ = doc.set_peer_id(restore_peer_id);
    merge_res
}

fn collection_root_exists(doc: &LoroDoc, collection: &str) -> bool {
    matches!(doc.get_value(), LoroValue::Map(roots) if roots.contains_key(collection))
}

fn row_container_id_existing(doc: &LoroDoc, collection: &str, row_id: &str) -> Option<ContainerID> {
    let coll = doc.get_map(collection);
    match coll.get(row_id) {
        Some(ValueOrContainer::Container(Container::Map(m))) => Some(m.id()),
        _ => None,
    }
}

fn read_row_fields_sorted_existing(
    doc: &LoroDoc,
    collection: &str,
    row_id: &str,
) -> Option<BTreeMap<String, LoroValue>> {
    let coll = doc.get_map(collection);
    let m = match coll.get(row_id) {
        Some(ValueOrContainer::Container(Container::Map(m))) => m,
        _ => return None,
    };
    match m.get_value() {
        LoroValue::Map(map) => {
            let mut out = BTreeMap::new();
            for (k, v) in map.iter() {
                if !matches!(m.get(k), Some(ValueOrContainer::Container(_))) {
                    out.insert(k.to_string(), v.clone());
                }
            }
            Some(out)
        }
        _ => None,
    }
}

fn ensure_row_map(doc: &LoroDoc, collection: &str, row_id: &str) -> Result<LoroMap> {
    let coll = doc.get_map(collection);
    match coll.get(row_id) {
        Some(ValueOrContainer::Container(Container::Map(m))) => Ok(m),
        _ => coll
            .insert_container(row_id, LoroMap::new())
            .map_err(|e| CrdtError::Loro(e.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::{CrdtDeltaPreviewLimits, CrdtState};

    #[test]
    fn competing_container_merge_matches_between_preview_and_apply() {
        for peer_b in 2u64..12 {
            let origin = CrdtState::new(1).expect("origin");
            let dev_a = CrdtState::new(1000).expect("dev_a");
            for i in 0..20 {
                dev_a
                    .upsert("notes", &format!("pad-{i}"), &[("v", LoroValue::I64(i))])
                    .expect("pad");
            }
            dev_a
                .upsert(
                    "notes",
                    "x",
                    &[
                        ("title", LoroValue::String("t1".into())),
                        ("note", LoroValue::String("n1".into())),
                    ],
                )
                .expect("a upsert");
            origin
                .import(&dev_a.export_snapshot().expect("a snap"))
                .expect("import a");

            // Device B never imported A's ops and creates a competing container.
            let dev_b = CrdtState::new(peer_b).expect("dev_b");
            dev_b
                .upsert("notes", "x", &[("note", LoroValue::String("n2".into()))])
                .expect("b upsert");
            let b_delta = dev_b.export_snapshot().expect("b snap");

            let preview = origin
                .preview_delta(&b_delta, "notes", "x", CrdtDeltaPreviewLimits::default())
                .expect("preview");
            let applied = origin.import_row_delta_merging_container("notes", "x", &b_delta);
            assert!(applied.outcome.is_ok());

            assert_eq!(
                origin.frontier_digest(),
                preview.resulting_frontier_digest,
                "preview and apply frontiers must match for peer_b={peer_b}"
            );
            let row = origin.read_row("notes", "x").expect("row exists");
            let LoroValue::Map(map) = row else {
                panic!("expected row map");
            };
            assert_eq!(
                map.get("note"),
                Some(&LoroValue::String("n2".into())),
                "client edit must survive for peer_b={peer_b}"
            );
            assert_eq!(
                map.get("title"),
                Some(&LoroValue::String("t1".into())),
                "untouched field must survive for peer_b={peer_b}"
            );
        }
    }

    #[test]
    fn causal_update_with_exported_crdt_bytes_merges_concurrent_fields() {
        let dev_a = CrdtState::new(10).expect("dev_a");
        dev_a
            .upsert(
                "notes",
                "x",
                &[
                    ("title", LoroValue::String("t1".into())),
                    ("note", LoroValue::String("n1".into())),
                ],
            )
            .expect("a create");
        let origin = CrdtState::new(1).expect("origin");
        let before_vv = origin.oplog_vv();
        origin
            .import(&dev_a.export_snapshot().expect("a snap"))
            .expect("origin import a");
        let crdt_bytes = origin
            .export_updates_from(&before_vv)
            .expect("export updates");
        assert!(!crdt_bytes.is_empty());

        let dev_b = CrdtState::new(20).expect("dev_b");
        dev_b.import(&crdt_bytes).expect("b import crdt_bytes");
        dev_b
            .set_fields("notes", "x", &[("note", LoroValue::String("n2".into()))])
            .expect("b edit note");
        dev_a
            .set_fields("notes", "x", &[("title", LoroValue::String("t2".into()))])
            .expect("a edit title");

        assert!(
            origin
                .import_row_delta_merging_container(
                    "notes",
                    "x",
                    &dev_a.export_snapshot().expect("a snap 2"),
                )
                .outcome
                .is_ok()
        );
        assert!(
            origin
                .import_row_delta_merging_container(
                    "notes",
                    "x",
                    &dev_b.export_snapshot().expect("b snap"),
                )
                .outcome
                .is_ok()
        );

        let LoroValue::Map(map) = origin.read_row("notes", "x").expect("row") else {
            panic!("expected row map");
        };
        assert_eq!(map.get("title"), Some(&LoroValue::String("t2".into())));
        assert_eq!(map.get("note"), Some(&LoroValue::String("n2".into())));
    }
}
