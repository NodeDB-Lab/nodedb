// SPDX-License-Identifier: BUSL-1.1

//! Prepare a Calvin transaction for its sequencer submit.
//!
//! Every submit stamps its class the same way: stamp incarnations and
//! UNIQUE claims, slice edge batches by home pair, stamp config pins, raise
//! the metadata floor, and split the plans into parts when one sequencer
//! entry cannot carry them. The plan batch decodes once here, and every
//! stage reads the decoded plans. The class's plan bytes change only when edge slicing
//! changes the plans, and then encode once. A class whose plans carry a full
//! `RETURNING` list also gets its response contract here.

use nodedb_cluster::calvin::types::TxClass;
use nodedb_physical::physical_plan::PhysicalPlan;

use super::reported_results::ReplyFold;
use super::stream::PartStream;
use crate::Error;
use crate::control::state::SharedState;

#[cfg(test)]
thread_local! {
    /// Plan batch decodes this thread ran through [`decode_plans`].
    static PLAN_DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// A class ready for its sequencer submit.
pub(crate) struct Prepared {
    /// The parts to stream after the header, when the class travels as
    /// parts.
    pub stream: Option<PartStream>,
    /// How the coordinator folds the participants' answers.
    pub fold: ReplyFold,
}

/// Stamp `tx_class` for its submit on this node, and split its plans into
/// parts when one sequencer entry cannot carry them.
///
/// A class already split into parts was stamped and split by its
/// coordinator. Only its metadata floor rises here.
///
/// The stamps read the catalog in one order: incarnations, then config
/// pins, then the metadata floor.
pub(crate) fn prepare_submit(
    state: &SharedState,
    tx_class: &mut TxClass,
) -> crate::Result<Prepared> {
    check_carried_bytes(tx_class)?;
    if tx_class.is_multi_part() {
        super::local::raise_metadata_floor(state, tx_class);
        return Ok(Prepared {
            stream: None,
            fold: ReplyFold::of_prepared(tx_class, &[]),
        });
    }
    // The first stage that reads the plans names a decode error.
    let stage = if tx_class.incarnations.is_empty() {
        "calvin incarnation stamp"
    } else {
        "calvin unique claims"
    };
    let plans = bind_volatile_defaults(state, tx_class, decode_plans(&tx_class.plans, stage)?)?;
    super::local::stamp_incarnations(state, tx_class, &plans)?;
    super::unique_claims::stamp_unique_claims(state, tx_class, &plans)?;
    super::chain_heads::stamp_chain_heads(state, tx_class, &plans)?;
    super::period_lock_reads::stamp_period_lock_reads(state, tx_class, &plans)?;
    super::sum_target_rows::stamp_sum_target_rows(state, tx_class, &plans)?;
    // A batch edge op spans the homes of all its edges. Split into one batch
    // per home pair, it spans at most two, which every part can carry.
    let sliced = super::edge_slices::slice_edge_batches(tx_class, plans)?;
    // The pins are read at or after the incarnations.
    super::config_pins::stamp_config_pins(state, tx_class, &sliced.plans)?;
    // The contract keys each plan by its index in the plans the class
    // carries, which are the sliced plans.
    super::returning_contract::stamp_returning_contract(state, tx_class, &sliced.plans)?;
    // The floor is stamped last. It never moves backward, so it covers every
    // catalog state the reads above saw.
    super::local::raise_metadata_floor(state, tx_class);
    nodedb_cluster::calvin::types::coarsen_tx_class(
        tx_class,
        nodedb_cluster::calvin::types::CoarsenLimits::default(),
    )
    .map_err(|e| Error::Internal {
        detail: format!("calvin lock-key coarsening: {e}"),
    })?;
    let stream = super::parts::split_into_parts(state, tx_class, &sliced)?;
    let fold = ReplyFold::of_prepared(tx_class, &sliced.plans);
    Ok(Prepared { stream, fold })
}

/// Refuse a class whose published messages, applied key or config pins do
/// not decode.
///
/// A participant decodes them when it stages or builds its redo. A decode
/// error after the COMMIT verdict halts its vShard. Here it refuses the
/// submit before the class is sequenced.
fn check_carried_bytes(tx_class: &TxClass) -> crate::Result<()> {
    crate::wal::RedoPublish::decode_all(&tx_class.publishes)?;
    super::config_pins::decode_config_pins(tx_class)?;
    if !tx_class.applied_key.is_empty() {
        zerompk::from_msgpack::<crate::wal::CrossShardAppliedKey>(&tx_class.applied_key).map_err(
            |e| Error::Serialization {
                format: "msgpack".into(),
                detail: format!("Calvin transaction applied key: {e}"),
            },
        )?;
    }
    Ok(())
}

/// `plans` with every volatile DEFAULT their bodies leave unset bound once,
/// here on the submitter. Every participant replica executes the sequenced
/// plans on its own, so a DEFAULT left for the apply would draw a different
/// value on each. The class's plan bytes re-encode only when a body changed.
/// A class an earlier submit already bound binds nothing again. Each KV
/// write's pending declared columns resolve here too.
fn bind_volatile_defaults(
    state: &SharedState,
    tx_class: &mut TxClass,
    mut plans: Vec<PhysicalPlan>,
) -> crate::Result<Vec<PhysicalPlan>> {
    let mut changed = false;
    for plan in &mut plans {
        if let Some(bound) = crate::control::write_resolve::bind_volatile_defaults(
            state,
            tx_class.tenant_id,
            tx_class.database_id,
            plan,
        )? {
            *plan = bound;
            changed = true;
        }
        // Every participant re-types a KV value under the declared columns
        // resolved here, on the submitter.
        changed |= crate::control::planner::kv_declared_columns::resolve_kv_declared_columns(
            state,
            tx_class.tenant_id,
            plan,
        )?;
    }
    if changed {
        tx_class.plans =
            nodedb_physical::physical_plan::wire::encode_batch(&plans).map_err(|e| {
                Error::Serialization {
                    format: "msgpack".into(),
                    detail: format!("calvin default binding: plan encode: {e}"),
                }
            })?;
    }
    Ok(plans)
}

/// Decode the plan batch `bytes`. `stage` names the reader in a decode
/// error.
fn decode_plans(bytes: &[u8], stage: &str) -> crate::Result<Vec<PhysicalPlan>> {
    #[cfg(test)]
    PLAN_DECODES.with(|count| count.set(count.get() + 1));
    nodedb_physical::physical_plan::wire::decode_batch(bytes).map_err(|e| Error::Serialization {
        format: "msgpack".into(),
        detail: format!("{stage}: plan decode: {e}"),
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_cluster::calvin::types::{
        EngineKeySet, HomedPair, ReadWriteSet, SortedVec, VersionedReadSet,
    };
    use nodedb_physical::physical_plan::{BatchEdge, DocumentOp, GraphOp};
    use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::wal::WalManager;

    fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
        let directory = tempfile::tempdir().expect("create submit prepare test directory");
        let wal = Arc::new(
            WalManager::open_for_testing(&directory.path().join("submit-prepare.wal"))
                .expect("open submit prepare test WAL"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("construct submit prepare state");
        (state, directory)
    }

    fn decodes() -> usize {
        PLAN_DECODES.with(std::cell::Cell::get)
    }

    /// Write a committed catalog row of tenant 1 for each of `names`.
    fn register(state: &SharedState, names: &[&str]) {
        for name in names {
            state
                .credentials
                .catalog()
                .put_collection(
                    DatabaseId::DEFAULT,
                    &crate::control::security::catalog::StoredCollection::stamped_for_test(
                        1, name, "owner",
                    ),
                )
                .expect("put collection");
        }
    }

    /// A truncate of `collection` that folds into `target`.
    fn truncate_into(collection: &str, target: &str) -> PhysicalPlan {
        PhysicalPlan::Document(DocumentOp::Truncate {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
            restart_identity: false,
            resolved_sum_targets: vec![nodedb_physical::physical_plan::ResolvedSumTarget::new(
                target,
                "a1",
                Surrogate::new(1),
            )],
            declared_primary_key: None,
        })
    }

    fn pinned_names(class: &TxClass) -> Vec<String> {
        super::super::config_pins::decode_config_pins(class)
            .expect("pins decode")
            .configs
            .iter()
            .map(|pin| pin.key.collection.clone())
            .collect()
    }

    fn edge(i: usize) -> BatchEdge {
        BatchEdge {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "g"),
            src_id: format!("src{i}"),
            label: "L".into(),
            dst_id: format!("dst{i}"),
            src_surrogate: Surrogate::new(1),
            dst_surrogate: Surrogate::new(2),
            valid_from_ms: None,
            valid_until_ms: None,
            properties: Vec::new(),
        }
    }

    fn truncate(collection: &str) -> PhysicalPlan {
        PhysicalPlan::Document(DocumentOp::Truncate {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
            restart_identity: false,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
        })
    }

    /// A class over `plans` whose write set names an edge, so every stage
    /// of the prepare reads the plans.
    fn edge_class(plans: &[PhysicalPlan], body_plans: Vec<u32>) -> TxClass {
        let bytes =
            nodedb_physical::physical_plan::wire::encode_batch(&plans.to_vec()).expect("encode");
        let write_set = ReadWriteSet::new(vec![EngineKeySet::Edge {
            collection: "g".to_owned(),
            edges: SortedVec::new(vec![HomedPair::everywhere((1, 2))]),
            home_vshards: SortedVec::new(vec![1, 2]),
        }]);
        let mut class = TxClass::new_single_vshard(
            ReadWriteSet::new(Vec::new()),
            write_set,
            bytes,
            nodedb_types::TenantId::new(1),
            None,
            VersionedReadSet::default(),
        )
        .expect("tx class");
        class.set_body_plans(body_plans);
        class
    }

    /// One submit decodes its plan batch once, through every stage, and
    /// re-encodes it once when edge slicing changes the plans.
    #[tokio::test]
    async fn one_submit_decodes_its_plan_batch_once() {
        let (state, _directory) = test_state();
        register(&state, &["before"]);
        let plans = vec![
            truncate("before"),
            PhysicalPlan::Graph(GraphOp::EdgePutBatch {
                edges: (0..40).map(edge).collect(),
            }),
        ];
        let mut class = edge_class(&plans, vec![1, 1, 0]);

        let before = decodes();
        let prepared = prepare_submit(&state, &mut class).expect("prepares");
        assert_eq!(decodes() - before, 1, "one decode per submit");

        assert!(prepared.stream.is_none(), "the class fits one entry");
        let stamped = nodedb_physical::physical_plan::wire::decode_batch(&class.plans)
            .expect("the sliced plans decode");
        assert!(stamped.len() > plans.len(), "the batch splits by home pair");
        let body: Vec<u32> = (0u32..).take(stamped.len()).collect();
        assert_eq!(
            class.body_plans, body,
            "every slice of a body task is a body task"
        );
        assert!(!class.incarnations.is_empty(), "the plans name collections");
    }

    /// A class whose messages or applied key do not decode is refused before
    /// it is sequenced. A participant decodes both after the COMMIT verdict,
    /// where an error halts its vShard.
    #[tokio::test]
    async fn undecodable_carried_bytes_are_refused_before_sequencing() {
        let (state, _directory) = test_state();
        // 0xc1 is never a valid MessagePack byte.
        let mut class = edge_class(&[truncate("a")], Vec::new());
        class.publishes = vec![0xc1];
        assert!(matches!(
            prepare_submit(&state, &mut class),
            Err(Error::Serialization { .. })
        ));

        let mut class = edge_class(&[truncate("a")], Vec::new());
        class.applied_key = vec![0xc1];
        assert!(matches!(
            prepare_submit(&state, &mut class),
            Err(Error::Serialization { .. })
        ));
    }

    /// A class split into parts by its coordinator decodes nothing.
    #[tokio::test]
    async fn a_split_class_decodes_nothing() {
        let (state, _directory) = test_state();
        let mut class = edge_class(&[truncate("a")], Vec::new());
        class.multi_part = Some(nodedb_cluster::calvin::types::MultiPartPlans::default());
        class.plans = Vec::new();

        let before = decodes();
        prepare_submit(&state, &mut class).expect("prepares");
        assert_eq!(decodes(), before);
    }

    /// The submit pins every written collection and every sum target the
    /// writes fold into, and the CRS set. An edge collection with no row
    /// takes no pin.
    #[tokio::test]
    async fn a_submit_pins_written_collections_sum_targets_and_the_crs_set() {
        let (state, _directory) = test_state();
        register(&state, &["orders", "accounts"]);
        let mut class = edge_class(&[truncate_into("orders", "accounts")], Vec::new());

        prepare_submit(&state, &mut class).expect("prepares");

        assert_eq!(pinned_names(&class), vec!["accounts", "orders"]);
        let pins = super::super::config_pins::decode_config_pins(&class).expect("pins decode");
        assert!(pins.pinned(), "the CRS set is pinned");
    }

    /// A class that arrives pinned keeps its pins: a forwarded submit is
    /// stamped by its coordinator.
    #[tokio::test]
    async fn a_pinned_class_keeps_its_pins() {
        let (state, _directory) = test_state();
        let mut class = edge_class(&[truncate("ghost")], Vec::new());
        let stamped = zerompk::to_msgpack_vec(&nodedb_physical::physical_plan::RedoPins::default())
            .expect("encode pins");
        class.set_config_pins(stamped.clone().into());

        prepare_submit(&state, &mut class).expect("prepares");

        assert_eq!(class.config_pins.as_slice(), stamped.as_slice());
    }

    /// A write to a collection with no catalog row cannot be pinned, so the
    /// submit is refused before it is sequenced.
    #[tokio::test]
    async fn a_write_to_a_missing_collection_is_refused() {
        let (state, _directory) = test_state();
        let mut class = edge_class(&[truncate("ghost")], Vec::new());

        let Err(refused) = prepare_submit(&state, &mut class) else {
            panic!("a write to a missing collection is refused");
        };

        assert!(
            matches!(&refused, Error::CollectionNotFound { collection, .. } if collection == "ghost"),
            "{refused:?}"
        );
        assert!(class.config_pins.is_empty());
    }

    /// A balance delta's task writes its target row on the target's vShard,
    /// so the submit pins the target. A target with no row refuses it.
    #[tokio::test]
    async fn a_balance_delta_target_is_pinned() {
        let (state, _directory) = test_state();
        let delta = PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "accounts"),
            document_id: "01".into(),
            surrogate: Surrogate::new(1),
            column: "balance".into(),
            delta: "5".into(),
            join_column: "id".into(),
            join_value: "a1".into(),
            declared_primary_key: None,
        });
        let mut refused = edge_class(std::slice::from_ref(&delta), Vec::new());
        let Err(error) = prepare_submit(&state, &mut refused) else {
            panic!("a target with no row refuses the submit");
        };
        assert!(
            matches!(&error, Error::CollectionNotFound { collection, .. } if collection == "accounts"),
            "{error:?}"
        );

        register(&state, &["accounts"]);
        let mut class = edge_class(&[delta], Vec::new());
        prepare_submit(&state, &mut class).expect("prepares");
        assert_eq!(pinned_names(&class), vec!["accounts"]);
    }

    /// The metadata floor is stamped after the pins. A submit whose pin read
    /// refuses raises no floor. A pinned submit takes the floor of the
    /// catalog its pins saw, or a later one.
    #[tokio::test]
    async fn the_metadata_floor_is_stamped_after_the_pins() {
        let (state, _directory) = test_state();
        state
            .applied_index_watcher(nodedb_cluster::METADATA_GROUP_ID)
            .bump(7);
        let mut refused = edge_class(&[truncate("late")], Vec::new());
        assert!(prepare_submit(&state, &mut refused).is_err());
        assert_eq!(
            refused.metadata_floor, 0,
            "a refused pin read stamps no floor"
        );

        register(&state, &["late"]);
        let mut class = edge_class(&[truncate("late")], Vec::new());
        prepare_submit(&state, &mut class).expect("prepares");
        assert_eq!(pinned_names(&class), vec!["late"]);
        assert_eq!(class.metadata_floor, 7);
    }

    #[tokio::test]
    async fn large_batch_insert_with_unique_claims_coarsens_and_blocks_point_write() {
        use std::collections::BTreeSet;

        use nodedb_cluster::calvin::types::SequencedTxn;
        use nodedb_physical::physical_plan::ValidTimeBounds;
        use nodedb_types::{CollectionKey, RlsWriteCheck, TenantId};

        use crate::control::cluster::calvin::scheduler::driver::helpers::{
            LockSite, expand_rw_set,
        };
        use crate::control::cluster::calvin::scheduler::lock_manager::{
            AcquireOutcome, LockManager, TxnId,
        };
        use crate::control::security::catalog::{IndexBuildState, StoredCollection, StoredIndex};

        let (state, _directory) = test_state();
        let mut seen = BTreeSet::new();
        let mut cols = Vec::new();
        for i in 0u32..512 {
            let name = format!("col_{i:04}");
            let v = CollectionKey::from_bare(DatabaseId::DEFAULT, &name)
                .vshard()
                .as_u32();
            if seen.insert(v) {
                cols.push((name, v));
                if cols.len() == 2 {
                    break;
                }
            }
        }
        let (users, va) = cols[0].clone();
        let (other, _) = cols[1].clone();

        let mut stored_users = StoredCollection::stamped_for_test(1, &users, "owner");
        stored_users.indexes.push(StoredIndex {
            name: "users_email".to_owned(),
            field: "$.email".to_owned(),
            unique: true,
            case_insensitive: true,
            predicate: None,
            state: IndexBuildState::Ready,
            owner: "owner".to_owned(),
        });
        state
            .credentials
            .catalog()
            .put_collection(DatabaseId::DEFAULT, &stored_users)
            .expect("put users");
        register(&state, &[&other]);

        let documents: Vec<(String, Vec<u8>)> = (0u32..600)
            .map(|i| {
                let body = nodedb_types::json_to_msgpack(
                    &serde_json::json!({ "email": format!("u{i}@x.io") }),
                )
                .expect("encode body");
                (format!("doc_{i}"), body)
            })
            .collect();
        let surrogates: Vec<Surrogate> = (1u32..=600).map(Surrogate::new).collect();
        let plans = vec![
            PhysicalPlan::Document(DocumentOp::BatchInsert {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, &users),
                documents,
                if_absent: false,
                surrogates,
                returning: None,
                rls_filters: Vec::new(),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
                resolved_sum_targets: Vec::new(),
                deferred_sum_targets: Vec::new(),
                valid_times: vec![ValidTimeBounds::default(); 600],
            }),
            truncate(&other),
        ];
        let plan_bytes =
            nodedb_physical::physical_plan::wire::encode_batch(&plans).expect("encode plans");
        let write_set = ReadWriteSet::new(vec![
            EngineKeySet::Document {
                collection: users.clone(),
                surrogates: SortedVec::new((1u32..=600).collect()),
            },
            EngineKeySet::Document {
                collection: other.clone(),
                surrogates: SortedVec::new(vec![1]),
            },
        ]);
        let mut class = TxClass::new(
            ReadWriteSet::new(Vec::new()),
            write_set,
            plan_bytes,
            TenantId::new(1),
            None,
            VersionedReadSet::default(),
        )
        .expect("tx class");

        let prepared = prepare_submit(&state, &mut class).expect("prepares");
        assert_eq!(prepared.fold, ReplyFold::SumSlices);
        assert_eq!(
            class.write_set.0,
            vec![
                EngineKeySet::Collection {
                    collection: users.clone(),
                    vshards: SortedVec::new(Vec::new()),
                },
                EngineKeySet::Document {
                    collection: other,
                    surrogates: SortedVec::new(vec![1]),
                },
            ]
        );

        let sequenced = |tc| SequencedTxn {
            epoch: 1,
            position: 0,
            tx_class: Arc::new(tc),
            epoch_system_ms: 1_700_000_000_000,
            epoch_vshard_txn_count: 1,
            lock_owner: None,
            local_plans: None,
        };
        let point_write = TxClass::new_single_vshard(
            ReadWriteSet::new(Vec::new()),
            ReadWriteSet::new(vec![EngineKeySet::Document {
                collection: users,
                surrogates: SortedVec::new(vec![9_999]),
            }]),
            Vec::new(),
            TenantId::new(1),
            None,
            VersionedReadSet::default(),
        )
        .expect("point write");

        let mut locks = LockManager::new();
        let coarsened_keys = expand_rw_set(&sequenced(class), LockSite::On(va));
        let point_keys = expand_rw_set(&sequenced(point_write), LockSite::On(va));
        assert_eq!(
            locks.acquire(TxnId::new(1, 0), coarsened_keys).outcome,
            AcquireOutcome::Ready
        );
        assert_eq!(
            locks.acquire(TxnId::new(1, 1), point_keys).outcome,
            AcquireOutcome::Blocked
        );
        assert_eq!(locks.release(TxnId::new(1, 0)), vec![TxnId::new(1, 1)]);
    }

    #[tokio::test]
    async fn large_edge_put_batch_slices_coarsens_and_folds_sum_owned_edges() {
        use std::collections::BTreeSet;

        let (state, _directory) = test_state();
        let edges: Vec<BatchEdge> = (0u32..600)
            .map(|i| BatchEdge {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "g"),
                src_id: format!("src{i}"),
                label: "L".into(),
                dst_id: format!("dst{i}"),
                src_surrogate: Surrogate::new(i * 2 + 1),
                dst_surrogate: Surrogate::new(i * 2 + 2),
                valid_from_ms: None,
                valid_until_ms: None,
                properties: Vec::new(),
            })
            .collect();

        let mut home_vshards = BTreeSet::new();
        let mut homed_pairs = Vec::new();
        for e in &edges {
            for home in crate::types::RecordHomes::edge(&e.src_id, &e.dst_id).iter() {
                let h = home.as_u32();
                home_vshards.insert(h);
                homed_pairs.push(HomedPair::on(
                    h,
                    (e.src_surrogate.as_u32(), e.dst_surrogate.as_u32()),
                ));
            }
        }
        assert!(homed_pairs.len() > 512);
        let expected_vshards: Vec<u32> = home_vshards.iter().copied().collect();

        let plans = vec![PhysicalPlan::Graph(GraphOp::EdgePutBatch { edges })];
        let plan_bytes =
            nodedb_physical::physical_plan::wire::encode_batch(&plans).expect("encode");
        let write_set = ReadWriteSet::new(vec![EngineKeySet::Edge {
            collection: "g".to_owned(),
            edges: SortedVec::new(homed_pairs),
            home_vshards: SortedVec::new(expected_vshards.clone()),
        }]);
        let mut class = TxClass::new(
            ReadWriteSet::new(Vec::new()),
            write_set,
            plan_bytes,
            nodedb_types::TenantId::new(1),
            None,
            VersionedReadSet::default(),
        )
        .expect("tx class");

        let prepared = prepare_submit(&state, &mut class).expect("prepares");
        assert_eq!(prepared.fold, ReplyFold::SumOwnedEdges);
        assert_eq!(
            class.write_set.0,
            vec![EngineKeySet::Collection {
                collection: "g".to_owned(),
                vshards: SortedVec::new(expected_vshards.clone()),
            }]
        );
        assert_eq!(
            class
                .participating_vshards()
                .iter()
                .map(|v| v.as_u32())
                .collect::<Vec<_>>(),
            expected_vshards
        );
        assert!(
            class.is_multi_part(),
            "600 distinct edges span > 64 vShards"
        );
        let manifest = class.multi_part.as_ref().expect("manifest");
        assert!(manifest.edge_write);
        assert!(!manifest.user_write);
        assert!(prepared.stream.is_some());
        assert_eq!(
            ReplyFold::of_prepared(&class, &[]),
            ReplyFold::SumOwnedEdges
        );
    }
}
