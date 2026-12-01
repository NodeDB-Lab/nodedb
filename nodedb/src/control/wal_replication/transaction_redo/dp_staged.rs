// SPDX-License-Identifier: BUSL-1.1

//! Merge Data-Plane staged write markers with buffered Control-Plane plans
//! when assembling a committed transaction's redo metadata and config pins.

use std::collections::BTreeSet;

use nodedb_physical::physical_plan::{
    PhysicalPlan, PinnedWrite, pin_required_collections, written_collections,
};
use nodedb_types::{DatabaseId, QualifiedCollection};

use crate::control::planner::calvin::incarnation_names::{NamedIncarnation, incarnation_names};
use crate::control::server::shared::session::DpStagedMarker;
use crate::control::server::shared::write_admission::plan_adds_storage;

/// Combined collections, incarnation names, required pins, and storage-growth
/// flag across buffered plans and DP-staged markers.
pub(super) struct MergedCommitMeta {
    pub collections: Vec<String>,
    pub incarnation_names: Vec<NamedIncarnation>,
    pub required: Vec<String>,
    pub dp_sum_targets: Vec<String>,
    pub adds_storage: bool,
}

/// Merge `plans` and `dp_staged` metadata for `database_id`.
pub(super) fn merge_dp_staged(
    database_id: DatabaseId,
    plans: &[PhysicalPlan],
    dp_staged: &[DpStagedMarker],
) -> crate::Result<MergedCommitMeta> {
    let mut collections: BTreeSet<String> = written_collections(plans).into_iter().collect();
    collections.extend(dp_staged.iter().map(|m| m.collection.as_str().to_owned()));

    let mut incarnation_set: BTreeSet<NamedIncarnation> = incarnation_names(plans, |plan| {
        written_collections(std::slice::from_ref(plan))
    })
    .into_iter()
    .collect();
    incarnation_set.extend(
        dp_staged
            .iter()
            .map(|m| (m.collection.as_str().to_owned(), m.incarnation_kind)),
    );

    let dp_sum_targets = dp_staged
        .iter()
        .flat_map(|m| &m.sum_targets)
        .map(|target| {
            QualifiedCollection::from_request(database_id, target).map(|q| q.as_str().to_owned())
        })
        .collect::<Result<Vec<String>, _>>()?;

    let mut required = pin_required_collections(plans);
    if PinnedWrite::SumTarget.requires_pin() {
        required.extend(dp_sum_targets.iter().cloned());
    }

    Ok(MergedCommitMeta {
        collections: collections.into_iter().collect(),
        incarnation_names: incarnation_set.into_iter().collect(),
        required,
        dp_sum_targets,
        adds_storage: plans.iter().any(plan_adds_storage)
            || dp_staged.iter().any(|m| m.adds_storage),
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_cluster::calvin::types::IncarnationKind;
    use nodedb_types::{DatabaseId, QualifiedCollection, TenantId};

    use super::super::TransactionRedoPayload;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::catalog::StoredCollection;
    use crate::control::server::shared::session::DpStagedMarker;
    use crate::control::state::SharedState;
    use crate::event::EventSource;
    use crate::types::VShardId;
    use crate::wal::{RedoRecord, WalManager};

    fn state_with_catalog(collections: &[&str]) -> (Arc<SharedState>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("dp-staged-payload.wal")).expect("wal"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("state");
        for name in collections {
            let stored = StoredCollection::stamped_for_test(1, name, "owner");
            state
                .credentials
                .catalog()
                .put_collection(DatabaseId::DEFAULT, &stored)
                .expect("put collection");
        }
        (state, dir)
    }

    fn empty_redo() -> RedoRecord {
        RedoRecord {
            version: 1,
            ops: Vec::new(),
            calvin_stamp: None,
            cross_shard_applied: None,
            row_sources: Vec::new(),
            publishes: Vec::new(),
            row_changes: Vec::new(),
            user_roles: Vec::new(),
            sum_targets: Vec::new(),
            pins: Default::default(),
        }
    }

    fn marker(
        collection: &str,
        kind: IncarnationKind,
        sum_targets: Vec<&str>,
        adds_storage: bool,
    ) -> DpStagedMarker {
        DpStagedMarker {
            vshard_id: VShardId::new(1),
            database_id: DatabaseId::DEFAULT,
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
            incarnation_kind: kind,
            sum_targets: sum_targets.into_iter().map(str::to_owned).collect(),
            adds_storage,
            lease_scope: None,
        }
    }

    #[test]
    fn dp_staged_markers_merge_into_payload_fields_and_require_sum_target_pins() {
        let (state, _dir) = state_with_catalog(&["orders", "accounts"]);

        let missing = vec![marker(
            "orders",
            IncarnationKind::Collection,
            vec!["missing_sum"],
            false,
        )];
        let err = TransactionRedoPayload::from_commit(
            &state,
            DatabaseId::DEFAULT,
            TenantId::new(1),
            empty_redo(),
            &[],
            &missing,
            EventSource::User,
        )
        .expect_err("missing sum target must refuse with CollectionNotFound");
        assert!(matches!(
            err,
            crate::Error::CollectionNotFound { collection, .. } if collection == "missing_sum"
        ));

        let valid = vec![
            marker(
                "orders",
                IncarnationKind::Collection,
                vec!["accounts"],
                false,
            ),
            marker("grid", IncarnationKind::Array, Vec::new(), true),
        ];
        let payload = TransactionRedoPayload::from_commit(
            &state,
            DatabaseId::DEFAULT,
            TenantId::new(1),
            empty_redo(),
            &[],
            &valid,
            EventSource::User,
        )
        .expect("payload");
        assert_eq!(payload.collections, vec!["grid", "orders"]);
        assert_eq!(
            payload.incarnation_names,
            vec![
                ("grid".to_owned(), IncarnationKind::Array),
                ("orders".to_owned(), IncarnationKind::Collection),
            ]
        );
        assert!(payload.adds_storage);
        let pinned: Vec<&str> = payload
            .pins
            .configs
            .iter()
            .map(|p| p.key.collection.as_str())
            .collect();
        assert_eq!(pinned, vec!["accounts", "orders"]);
    }
}
