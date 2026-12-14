// SPDX-License-Identifier: Apache-2.0

//! Version-history operations: version vectors, time-travel reads, targeted compaction, restore.

use std::collections::HashSet;

use loro::{LoroDoc, LoroMap, LoroValue, ValueOrContainer};

use crate::error::{CrdtError, Result};

use super::core::CrdtState;
use super::restore_containers;

impl CrdtState {
    /// Get the current oplog version vector.
    pub fn oplog_version_vector(&self) -> loro::VersionVector {
        self.doc.oplog_vv()
    }

    /// Read the document state at a historical version.
    ///
    /// Forks a private copy at the target version and reads the specified
    /// row. Returns `None` if the row didn't exist.
    ///
    /// Cost: O(oplog_size) for the fork — not for hot-path queries.
    pub fn read_at_version(
        &self,
        collection: &str,
        row_id: &str,
        version: &loro::VersionVector,
    ) -> Result<Option<LoroValue>> {
        let forked = fork_at_version(&self.doc, version)?;

        let coll = forked.get_map(collection);
        match coll.get(row_id) {
            Some(ValueOrContainer::Container(loro::Container::Map(m))) => Ok(Some(m.get_value())),
            Some(ValueOrContainer::Container(loro::Container::List(l))) => Ok(Some(l.get_value())),
            Some(ValueOrContainer::Value(v)) => Ok(Some(v)),
            Some(ValueOrContainer::Container(_)) => Ok(Some(LoroValue::Null)),
            None => Ok(None),
        }
    }

    /// Export the oplog delta from a version to the current state.
    ///
    /// Returns the operations that transform `from_version` into current state.
    /// Used for DIFF rendering and delta sync.
    pub fn export_updates_since(&self, from_version: &loro::VersionVector) -> Result<Vec<u8>> {
        self.doc
            .export(loro::ExportMode::updates(from_version))
            .map_err(|e| CrdtError::Loro(format!("delta export: {e}")))
    }

    /// Next op counter this document's own peer will author.
    ///
    /// Equivalently, how many ops this peer has authored so far. Looked up
    /// directly in the oplog version vector rather than tracked separately,
    /// so it can never drift from what `doc.oplog_vv()` actually reports.
    pub fn local_op_counter(&self) -> i32 {
        self.doc.oplog_vv().get(&self.peer_id).copied().unwrap_or(0)
    }

    /// Export exactly the ops this document's own peer authored in
    /// `[from_counter, to_counter)`.
    ///
    /// A deferred batch of local writes must be split into one
    /// self-contained delta per row so each can be committed independently
    /// downstream. Because each row's ops occupy a contiguous range in this
    /// peer's own op sequence (interleaving never happens within a single
    /// author), a bounded range export over that peer's `IdSpan` yields
    /// exactly that row's operations — nothing from before, nothing from
    /// after, and nothing from any other peer. Unlike `export_updates_since`,
    /// whose cost is proportional to everything after a version, this is
    /// bounded by the width of the requested span.
    ///
    /// An empty or inverted range (`to_counter <= from_counter`) is not an
    /// error — it simply exports nothing.
    pub fn export_local_range(&self, from_counter: i32, to_counter: i32) -> Result<Vec<u8>> {
        if to_counter <= from_counter {
            return Ok(Vec::new());
        }
        let span = loro::IdSpan::new(self.peer_id, from_counter, to_counter);
        self.doc
            .export(loro::ExportMode::updates_in_range(vec![span]))
            .map_err(|e| CrdtError::Loro(format!("bounded range export failed: {e}")))
    }

    /// Compact history at a specific version (not just current frontiers).
    ///
    /// Discards oplog entries before the target version. Current state and
    /// every version at or after the target, including the target itself,
    /// stays readable.
    ///
    /// A target at or below the current compaction boundary is a no-op. A
    /// compaction is re-driven after a restart or a re-delivery, and it or a
    /// newer compaction may already have moved the boundary there.
    pub fn compact_at_version(&mut self, version: &loro::VersionVector) -> Result<()> {
        let frontiers = self.doc.vv_to_frontiers(version);
        if self.doc.is_shallow()
            && (self.doc.shallow_since_vv().to_vv().includes_vv(version)
                || self.doc.shallow_since_frontiers() == frontiers)
        {
            return Ok(());
        }
        self.compact_to_frontiers(&frontiers)
    }

    /// Generate a forward restore delta without changing authoritative state.
    ///
    /// The source must be quiescent: Loro's fork barrier can otherwise commit
    /// a pending source transaction. The working fork has a distinct peer ID,
    /// so its generated operations can safely be imported into the source.
    pub fn preview_restore_to_version(
        &self,
        collection: &str,
        row_id: &str,
        version: &loro::VersionVector,
    ) -> Result<Vec<u8>> {
        let pending_operations = self.doc.get_pending_txn_len();
        if pending_operations != 0 {
            return Err(CrdtError::PreviewSourceTransactionPending {
                operations: pending_operations,
            });
        }
        let historical = historical_row(&self.doc, collection, row_id, version)?;
        let historical_value = historical.get_deep_value();
        if self.read_row_deep(collection, row_id).as_ref() == Some(&historical_value) {
            return Ok(Vec::new());
        }

        let working = self.doc.fork();
        let base = working.oplog_vv();
        apply_restore_to_document(&working, collection, row_id, &historical)?;
        working
            .export(loro::ExportMode::updates(&base))
            .map_err(|e| CrdtError::Loro(format!("restore preview delta export: {e}")))
    }

    /// Restore a document to a historical version by creating a forward delta.
    ///
    /// Reads the state at the target version, then generates a new mutation
    /// that sets the current state to match the historical state. History is
    /// preserved — this is a forward operation, not a rollback.
    ///
    /// Short-circuits before mutating when the historical deep row projection
    /// already equals the live row: `doc.export(ExportMode::updates(vv))`
    /// always writes a small magic/checksum/mode header regardless of
    /// whether any ops fall in range, so a caller checking
    /// `bytes.is_empty()` on a post-write export would never see `true` for
    /// a no-op restore. Comparing deep projections up front detects nested
    /// container edits while avoiding emitting a write (and the header-only
    /// export) for an actual no-op.
    ///
    /// Returns the delta bytes to be applied through the normal write path,
    /// or a genuinely empty `Vec` — with no row mutation performed — when
    /// restoring would not change the live row (e.g. restoring to the
    /// version the document is already at).
    ///
    /// The restore operations commit before the export, on success and on
    /// error.
    ///
    /// Historical fields are inspected on the *live* forked container (via
    /// `LoroMap::get` → `ValueOrContainer`), not the flattened
    /// `read_at_version` projection: scalar entries are replaced the same
    /// way `upsert` replaces them, but container-shaped entries (e.g. a
    /// Notion-style block list) are rebuilt structurally via
    /// `insert_container` plus recursive repopulation — see
    /// `restore_containers` — so restoring a row never collapses its nested
    /// CRDT containers into plain flattened values.
    pub fn restore_to_version(
        &self,
        collection: &str,
        row_id: &str,
        version: &loro::VersionVector,
    ) -> Result<Vec<u8>> {
        let historical = historical_row(&self.doc, collection, row_id, version)?;
        if self.read_row_deep(collection, row_id).as_ref() == Some(&historical.get_deep_value()) {
            return Ok(Vec::new());
        }
        let vv_before = self.doc.oplog_vv();
        self.doc
            .mutate(|doc| apply_restore_to_document(doc, collection, row_id, &historical))?;
        self.record_row_lamport(collection, row_id);
        self.doc
            .export(loro::ExportMode::updates(&vv_before))
            .map_err(|e| CrdtError::Loro(format!("restore delta export: {e}")))
    }
}

/// A private copy of `doc` holding the state at `version`.
///
/// Compaction turns a document shallow: the operations before the shallow
/// boundary are discarded. Two Loro behaviours make a versioned read on such
/// a document wrong, and this is the one place that handles both.
///
/// `fork_at` refuses every shallow document, whatever version is asked for,
/// so a document stays readable only by forking whole and checking the fork
/// out. The fork is what moves — checking out `doc` itself detaches the live
/// document and changes what concurrent readers see.
///
/// `vv_to_frontiers` drops each peer the shallow boundary already covers
/// rather than reporting the version as unreachable. A version below the
/// boundary therefore resolves to a different frontier, and reading there
/// returns plausible state for the wrong version. The guard rejects those
/// versions before any frontier is computed.
fn fork_at_version(doc: &LoroDoc, version: &loro::VersionVector) -> Result<LoroDoc> {
    if !doc.is_shallow() {
        return doc
            .fork_at(&doc.vv_to_frontiers(version))
            .map_err(|e| CrdtError::Loro(format!("fork at version: {e}")));
    }

    // The boundary counts, per peer, the operations compaction discarded:
    // Loro documents it as the operations the shallow history does not hold.
    // A version must therefore ask for more than that count to name any
    // operation the document still carries. Asking for exactly the discarded
    // count names the state before the shallow root, which no longer exists.
    // One peer short of it makes the whole version unreachable.
    let boundary = doc.shallow_since_vv();
    for (peer, discarded) in boundary.iter() {
        let requested = version.get(peer).copied().unwrap_or(0);
        if *discarded > 0 && requested <= *discarded {
            return Err(CrdtError::VersionBeforeCompactionBoundary {
                peer: *peer,
                requested,
                discarded: *discarded,
            });
        }
    }

    let forked = doc.fork();
    forked
        .checkout(&doc.vv_to_frontiers(version))
        .map_err(|e| CrdtError::Loro(format!("checkout at version: {e}")))?;
    Ok(forked)
}

fn historical_row(
    doc: &LoroDoc,
    collection: &str,
    row_id: &str,
    version: &loro::VersionVector,
) -> Result<LoroMap> {
    let forked = fork_at_version(doc, version)?;
    match forked.get_map(collection).get(row_id) {
        Some(ValueOrContainer::Container(loro::Container::Map(row))) => Ok(row),
        Some(other) => Err(CrdtError::NonMapRowValue {
            collection: collection.to_string(),
            row_id: row_id.to_string(),
            value: match other {
                ValueOrContainer::Value(value) => format!("the scalar {value:?}"),
                ValueOrContainer::Container(container) => {
                    format!("a {:?} container", container.get_type())
                }
            },
        }),
        None => Err(CrdtError::RowAbsentAtVersion {
            collection: collection.to_string(),
            row_id: row_id.to_string(),
        }),
    }
}

fn apply_restore_to_document(
    doc: &LoroDoc,
    collection: &str,
    row_id: &str,
    historical_row: &LoroMap,
) -> Result<()> {
    let coll = doc.get_map(collection);
    let live_row = match coll.get(row_id) {
        Some(ValueOrContainer::Container(loro::Container::Map(row))) => row,
        _ => coll
            .insert_container(row_id, LoroMap::new())
            .map_err(|e| CrdtError::Loro(e.to_string()))?,
    };
    let historical_keys: HashSet<String> =
        historical_row.keys().map(|key| key.to_string()).collect();
    let keys_to_delete: Vec<String> = live_row
        .keys()
        .filter(|key| !historical_keys.contains(key.as_ref()))
        .map(|key| key.to_string())
        .collect();
    for key in &keys_to_delete {
        live_row
            .delete(key)
            .map_err(|e| CrdtError::Loro(e.to_string()))?;
    }
    for key in historical_row.keys() {
        if let Some(value) = historical_row.get(&key) {
            restore_containers::rebuild_map_field(&live_row, &key, value)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use loro::LoroValue;

    use super::CrdtState;
    use crate::error::CrdtError;

    /// Three committed versions of one row, and the version vector captured
    /// after each. Shared by the compaction-boundary tests so they all agree
    /// on where the boundary falls.
    struct History {
        state: CrdtState,
        after_v1: loro::VersionVector,
        after_v2: loro::VersionVector,
        after_v3: loro::VersionVector,
    }

    fn three_versions() -> History {
        let state = CrdtState::new(1).expect("state");
        let mut versions = Vec::new();
        for title in ["v1", "v2", "v3"] {
            state
                .upsert(
                    "docs",
                    "doc-1",
                    &[("title", LoroValue::String(title.into()))],
                )
                .expect("write");
            versions.push(state.oplog_version_vector());
        }
        History {
            state,
            after_v1: versions[0].clone(),
            after_v2: versions[1].clone(),
            after_v3: versions[2].clone(),
        }
    }

    fn title_of(row: &LoroValue) -> Option<LoroValue> {
        match row {
            LoroValue::Map(fields) => fields.get("title").cloned(),
            _ => None,
        }
    }

    #[test]
    fn version_above_compaction_boundary_reads_its_own_value() {
        let mut history = three_versions();
        history
            .state
            .compact_at_version(&history.after_v1)
            .expect("compact");
        assert!(history.state.doc.is_shallow());

        let row = history
            .state
            .read_at_version("docs", "doc-1", &history.after_v2)
            .expect("read above boundary")
            .expect("row exists");
        assert_eq!(title_of(&row), Some(LoroValue::String("v2".into())));

        let row = history
            .state
            .read_at_version("docs", "doc-1", &history.after_v3)
            .expect("read current")
            .expect("row exists");
        assert_eq!(title_of(&row), Some(LoroValue::String("v3".into())));
    }

    #[test]
    fn version_below_compaction_boundary_is_refused() {
        let mut history = three_versions();
        history
            .state
            .compact_at_version(&history.after_v2)
            .expect("compact");

        let error = history
            .state
            .read_at_version("docs", "doc-1", &history.after_v1)
            .expect_err("a discarded version must not read");
        assert!(
            matches!(error, CrdtError::VersionBeforeCompactionBoundary { .. }),
            "expected a compaction-boundary refusal, got {error:?}"
        );
    }

    /// Compacting to a target the document already discarded changes nothing
    /// and succeeds, so a re-driven older compaction cannot fail forever.
    #[test]
    fn compaction_below_the_boundary_is_a_no_op() {
        let mut history = three_versions();
        history
            .state
            .compact_at_version(&history.after_v2)
            .expect("compact");
        history
            .state
            .compact_at_version(&history.after_v1)
            .expect("an older target is already compacted");

        let row = history
            .state
            .read_at_version("docs", "doc-1", &history.after_v2)
            .expect("the newer target still reads")
            .expect("row exists");
        assert_eq!(title_of(&row), Some(LoroValue::String("v2".into())));
    }

    /// Re-running the same compaction succeeds and keeps the target readable.
    #[test]
    fn repeating_a_compaction_succeeds() {
        let mut history = three_versions();
        history
            .state
            .compact_at_version(&history.after_v2)
            .expect("compact");
        history
            .state
            .compact_at_version(&history.after_v2)
            .expect("a repeated compaction");

        let row = history
            .state
            .read_at_version("docs", "doc-1", &history.after_v2)
            .expect("the target still reads")
            .expect("row exists");
        assert_eq!(title_of(&row), Some(LoroValue::String("v2".into())));
    }

    /// The compaction target itself stays readable. It names the shallow
    /// root, which the document keeps, so the guard must admit it.
    #[test]
    fn the_compaction_target_version_still_reads() {
        let mut history = three_versions();
        history
            .state
            .compact_at_version(&history.after_v2)
            .expect("compact");

        let row = history
            .state
            .read_at_version("docs", "doc-1", &history.after_v2)
            .expect("the compaction target must read")
            .expect("row exists");
        assert_eq!(title_of(&row), Some(LoroValue::String("v2".into())));
    }

    #[test]
    fn full_history_still_reads_an_old_version() {
        let history = three_versions();
        assert!(!history.state.doc.is_shallow());

        let row = history
            .state
            .read_at_version("docs", "doc-1", &history.after_v1)
            .expect("read old version")
            .expect("row exists");
        assert_eq!(title_of(&row), Some(LoroValue::String("v1".into())));
    }

    #[test]
    fn restore_preview_works_above_compaction_boundary() {
        let mut history = three_versions();
        history
            .state
            .compact_at_version(&history.after_v2)
            .expect("compact");

        let delta = history
            .state
            .preview_restore_to_version("docs", "doc-1", &history.after_v2)
            .expect("preview restore above boundary");
        assert!(!delta.is_empty());

        history.state.import(&delta).expect("apply preview delta");
        assert_eq!(
            history.state.read_field("docs", "doc-1", "title"),
            Some(LoroValue::String("v2".into()))
        );
    }

    fn prepared_state() -> (CrdtState, loro::VersionVector, Vec<u8>) {
        let state = CrdtState::new(1).expect("state");
        state
            .upsert(
                "pages",
                "doc-1",
                &[("title", LoroValue::String("v1".into()))],
            )
            .expect("v1");
        state
            .list_insert_fields(
                "pages",
                "doc-1",
                "blocks",
                0,
                &[("id".into(), LoroValue::String("blk-0".into()))],
            )
            .expect("block");
        let historical_version = state.oplog_version_vector();
        state
            .upsert(
                "pages",
                "doc-1",
                &[("title", LoroValue::String("v2".into()))],
            )
            .expect("v2");
        let pre_restore = state.export_snapshot().expect("pre-restore snapshot");
        (state, historical_version, pre_restore)
    }

    #[test]
    fn preview_restore_is_non_mutating_and_replays_nested_containers() {
        let (state, historical_version, pre_restore) = prepared_state();
        let before_snapshot = state.export_snapshot().expect("before snapshot");
        let before_frontier = state.oplog_version_vector();
        let before_row = state.read_row("pages", "doc-1");

        let delta = state
            .preview_restore_to_version("pages", "doc-1", &historical_version)
            .expect("preview restore");
        assert!(!delta.is_empty());
        assert_eq!(
            state.export_snapshot().expect("after snapshot"),
            before_snapshot
        );
        assert_eq!(state.oplog_version_vector(), before_frontier);
        assert_eq!(state.read_row("pages", "doc-1"), before_row);

        state.import(&delta).expect("apply preview delta");
        assert_eq!(
            state.read_field("pages", "doc-1", "title"),
            Some(LoroValue::String("v1".into()))
        );
        assert_eq!(
            state
                .list_length("pages", "doc-1", "blocks")
                .expect("blocks"),
            1
        );

        let peer = CrdtState::new(2).expect("peer");
        peer.import(&pre_restore).expect("pre-state");
        peer.import(&delta).expect("restore delta");
        assert_eq!(
            peer.read_field("pages", "doc-1", "title"),
            Some(LoroValue::String("v1".into()))
        );
        assert_eq!(
            peer.list_length("pages", "doc-1", "blocks")
                .expect("blocks"),
            1
        );
    }

    #[test]
    fn preview_restore_to_current_version_is_empty() {
        let state = CrdtState::new(1).expect("state");
        state
            .upsert("docs", "doc-1", &[("body", LoroValue::String("v1".into()))])
            .expect("write");
        let current = state.oplog_version_vector();
        assert!(
            state
                .preview_restore_to_version("docs", "doc-1", &current)
                .expect("preview")
                .is_empty()
        );
    }

    #[test]
    fn local_op_counter_starts_at_zero_and_advances() {
        let state = CrdtState::new(1).expect("state");
        assert_eq!(state.local_op_counter(), 0);

        state
            .upsert("docs", "a", &[("v", LoroValue::I64(1))])
            .expect("write a");
        let after_a = state.local_op_counter();
        assert!(after_a > 0);

        state
            .upsert("docs", "b", &[("v", LoroValue::I64(2))])
            .expect("write b");
        let after_b = state.local_op_counter();
        assert!(after_b > after_a);
    }

    #[test]
    fn export_local_range_round_trips_one_row() {
        let state = CrdtState::new(1).expect("state");

        let start_a = state.local_op_counter();
        state
            .upsert("docs", "a", &[("v", LoroValue::I64(1))])
            .expect("write a");
        let end_a = state.local_op_counter();

        state
            .upsert("docs", "b", &[("v", LoroValue::I64(2))])
            .expect("write b");

        let row_a_delta = state
            .export_local_range(start_a, end_a)
            .expect("export row a range");

        let target = CrdtState::new(2).expect("target state");
        target.import(&row_a_delta).expect("import row a delta");

        assert!(target.row_exists("docs", "a"));
        assert!(!target.row_exists("docs", "b"));
    }

    #[test]
    fn empty_range_exports_nothing() {
        let state = CrdtState::new(1).expect("state");
        state
            .upsert("docs", "a", &[("v", LoroValue::I64(1))])
            .expect("write a");

        let delta = state.export_local_range(5, 5).expect("empty range export");
        assert!(delta.is_empty());

        // An empty range yields no bytes at all — there is nothing to send, and
        // an empty blob is NOT importable (it carries no header). Callers must
        // skip an empty export rather than enqueue or import it.
        let target = CrdtState::new(2).expect("target state");
        assert!(
            target.import(&delta).is_err(),
            "an empty export is not a valid delta; callers must skip it"
        );
        assert!(!target.row_exists("docs", "a"));
    }

    #[test]
    fn restoring_a_row_absent_at_the_version_is_a_typed_refusal() {
        let state = CrdtState::new(1).expect("state");
        let before = state.oplog_version_vector();
        state
            .upsert("docs", "late", &[("v", LoroValue::I64(1))])
            .expect("write");

        for result in [
            state.preview_restore_to_version("docs", "late", &before),
            state.restore_to_version("docs", "late", &before),
        ] {
            match result {
                Err(CrdtError::RowAbsentAtVersion { collection, row_id }) => {
                    assert_eq!((collection.as_str(), row_id.as_str()), ("docs", "late"));
                }
                other => panic!("expected RowAbsentAtVersion, got {other:?}"),
            }
        }
        assert_eq!(
            state.read_field("docs", "late", "v"),
            Some(LoroValue::I64(1))
        );
    }

    #[test]
    fn preview_and_restore_detect_and_revert_nested_container_edits() {
        let state = CrdtState::new(1).expect("state");
        state
            .upsert(
                "pages",
                "doc-1",
                &[("title", LoroValue::String("v1".into()))],
            )
            .expect("v1");
        state
            .doc
            .mutate(|doc| {
                let row = match doc.get_map("pages").get("doc-1") {
                    Some(loro::ValueOrContainer::Container(loro::Container::Map(m))) => m,
                    other => panic!("expected row map, got {other:?}"),
                };
                let meta = row
                    .insert_container("meta", loro::LoroMap::new())
                    .expect("insert nested meta map");
                meta.insert("author", LoroValue::String("alice".into()))
                    .expect("set author");
                Ok(())
            })
            .expect("seed nested map");
        state
            .list_insert_fields(
                "pages",
                "doc-1",
                "blocks",
                0,
                &[("id".into(), LoroValue::String("blk-0".into()))],
            )
            .expect("seed block");

        let historical_version = state.oplog_version_vector();
        let expected_deep = state
            .read_row_deep("pages", "doc-1")
            .expect("historical deep row");
        let shallow_before = state.read_row("pages", "doc-1").expect("shallow before");

        // Mutate only inside the nested map and movable list so top-level shallow
        // ContainerIDs remain identical.
        state
            .doc
            .mutate(|doc| {
                let row = match doc.get_map("pages").get("doc-1") {
                    Some(loro::ValueOrContainer::Container(loro::Container::Map(m))) => m,
                    other => panic!("expected row map, got {other:?}"),
                };
                let meta = match row.get("meta") {
                    Some(loro::ValueOrContainer::Container(loro::Container::Map(m))) => m,
                    other => panic!("expected nested meta map, got {other:?}"),
                };
                meta.insert("author", LoroValue::String("bob".into()))
                    .expect("update nested author");
                Ok(())
            })
            .expect("mutate nested map");
        state
            .list_insert_fields(
                "pages",
                "doc-1",
                "blocks",
                1,
                &[("id".into(), LoroValue::String("blk-1".into()))],
            )
            .expect("mutate nested list");

        assert_eq!(
            state.read_row("pages", "doc-1").expect("shallow after"),
            shallow_before,
            "shallow map stays equal despite nested edits"
        );
        assert_ne!(
            state.read_row_deep("pages", "doc-1").expect("deep after"),
            expected_deep
        );

        let pre_restore = state.export_snapshot().expect("pre-restore snapshot");
        let preview_delta = state
            .preview_restore_to_version("pages", "doc-1", &historical_version)
            .expect("preview restore");
        assert!(
            !preview_delta.is_empty(),
            "preview must detect nested container edit"
        );

        let peer = CrdtState::from_local_snapshot(2, &pre_restore).expect("peer snapshot");
        peer.import(&preview_delta).expect("apply preview delta");
        assert_eq!(
            peer.read_row_deep("pages", "doc-1"),
            Some(expected_deep.clone())
        );

        let restore_delta = state
            .restore_to_version("pages", "doc-1", &historical_version)
            .expect("restore");
        assert!(
            !restore_delta.is_empty(),
            "restore must detect nested container edit"
        );
        assert_eq!(
            state.read_row_deep("pages", "doc-1"),
            Some(expected_deep),
            "restore must revert nested map and list edits"
        );
        assert!(
            state
                .preview_restore_to_version("pages", "doc-1", &historical_version)
                .expect("preview after restore")
                .is_empty(),
            "preview at restored state should be a no-op"
        );
        assert!(
            state
                .restore_to_version("pages", "doc-1", &historical_version)
                .expect("restore after restore")
                .is_empty(),
            "restore at restored state should be a no-op"
        );
    }
}
