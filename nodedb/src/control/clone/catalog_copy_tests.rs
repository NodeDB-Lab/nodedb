use super::*;

use nodedb_types::{StoredVectorIndexParams, VectorModelEntry, VectorModelMetadata};

use crate::control::security::catalog::StoredCollection;
use crate::control::security::catalog::column_stats::StoredColumnStats;
use crate::control::security::catalog::index_record::{IndexKind, StoredIndexRecord};
use crate::control::security::catalog::sequence_types::StoredSequence;

const TENANT: u64 = 7;
const SOURCE: DatabaseId = DatabaseId::new(2);
const TARGET: DatabaseId = DatabaseId::new(3);

fn open() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().expect("tmpdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("open catalog");
    (dir, catalog)
}

/// Seed one source collection carrying a vector index, a vector model row,
/// and column statistics.
fn seed_source(catalog: &SystemCatalog) {
    let mut coll = StoredCollection::stamped_for_test(TENANT, "chunks", "cloner");
    coll.database_id = SOURCE;
    catalog
        .put_collection(SOURCE, &coll)
        .expect("seed collection");

    catalog
        .put_vector_index_params(&StoredVectorIndexParams {
            database_id: SOURCE.as_u64(),
            tenant_id: TENANT,
            collection: "chunks".into(),
            field_name: "embedding".into(),
            dim: 384,
            metric: "cosine".into(),
            m: 24,
            ef_construction: 200,
            index_type: String::new(),
            pq_m: 0,
            ivf_cells: 0,
            ivf_nprobe: 0,
            modification_hlc: nodedb_types::Hlc::ZERO,
        })
        .expect("seed vector index params");

    catalog
        .put_index_record(&StoredIndexRecord {
            database_id: SOURCE.as_u64(),
            tenant_id: TENANT,
            name: "chunks_emb_idx".into(),
            kind: IndexKind::Vector,
            collection: "chunks".into(),
            fields: vec!["embedding".into()],
            is_active: true,
            state: crate::control::security::catalog::IndexRecordState::Ready,
            analyzer: None,
            fuzzy_default: None,
        })
        .expect("seed index record");

    catalog
        .put_vector_model(&VectorModelEntry {
            database_id: SOURCE.as_u64(),
            tenant_id: TENANT,
            collection: "chunks".into(),
            column: "embedding".into(),
            metadata: VectorModelMetadata {
                model: "all-MiniLM-L6-v2".into(),
                dimensions: 384,
                created_at: "2026-01-01".into(),
                strict_dimensions: true,
            },
        })
        .expect("seed vector model");

    catalog
        .put_column_stats(&StoredColumnStats {
            database_id: SOURCE.as_u64(),
            tenant_id: TENANT,
            collection: "chunks".into(),
            column: "body".into(),
            row_count: 10_000,
            null_count: 12,
            distinct_count: 9_800,
            min_value: Some("aardvark".into()),
            max_value: Some("zebra".into()),
            avg_value_len: Some(31),
            analyzed_at: 1_700_000_000_000,
        })
        .expect("seed column stats");
}

#[test]
fn the_target_holds_every_copied_row_under_its_own_database() {
    let (_dir, catalog) = open();
    seed_source(&catalog);

    copy_database_metadata(&catalog, SOURCE, TARGET).expect("copy metadata");

    let params = catalog
        .get_vector_index_params(TARGET.as_u64(), TENANT, "chunks", "embedding")
        .expect("read params")
        .expect("params must land in the target");
    assert_eq!(params.database_id, TARGET.as_u64());
    assert_eq!(params.dim, 384);
    assert_eq!(params.m, 24);
    assert_eq!(params.ef_construction, 200);
    assert_eq!(params.metric, "cosine");

    let model = catalog
        .get_vector_model(TARGET.as_u64(), TENANT, "chunks", "embedding")
        .expect("read model")
        .expect("model must land in the target");
    assert_eq!(model.database_id, TARGET.as_u64());
    assert_eq!(model.metadata.dimensions, 384);
    assert_eq!(model.metadata.model, "all-MiniLM-L6-v2");

    let stats = catalog
        .load_column_stats(TARGET.as_u64(), TENANT, "chunks")
        .expect("read stats");
    assert_eq!(stats.len(), 1);
    assert_eq!(stats[0].database_id, TARGET.as_u64());
    assert_eq!(stats[0].row_count, 10_000);
    assert_eq!(stats[0].distinct_count, 9_800);
    assert_eq!(stats[0].max_value.as_deref(), Some("zebra"));

    let records = catalog
        .list_index_records_in_database(TARGET.as_u64())
        .expect("read index records");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].database_id, TARGET.as_u64());
    assert_eq!(records[0].name, "chunks_emb_idx");
    assert_eq!(records[0].kind, IndexKind::Vector);
    assert_eq!(records[0].fields, vec!["embedding".to_string()]);
}

/// A `SERIAL` column's sequence must reach the clone with its counter
/// intact. A clone restarting at START reissues identifiers the copied-up
/// rows already carry.
#[test]
fn a_sequence_and_its_counter_follow_the_database_into_the_clone() {
    use crate::control::security::catalog::sequence_types::{SequenceState, StoredSequence};

    let (_dir, catalog) = open();
    seed_source(&catalog);
    catalog
        .put_sequence(&StoredSequence::new(
            SOURCE.as_u64(),
            TENANT,
            "chunks_id_seq".into(),
            "cloner".into(),
        ))
        .expect("seed sequence");
    catalog
        .put_sequence_state(&SequenceState::new(
            SOURCE.as_u64(),
            TENANT,
            "chunks_id_seq".into(),
            4_200,
            1,
        ))
        .expect("seed sequence state");

    copy_database_metadata(&catalog, SOURCE, TARGET).expect("copy metadata");

    let copied = catalog
        .get_sequence(TARGET.as_u64(), TENANT, "chunks_id_seq")
        .expect("read sequence")
        .expect("the sequence must land in the target");
    assert_eq!(copied.database_id, TARGET.as_u64());
    assert_eq!(copied.owner, "cloner");

    let state = catalog
        .get_sequence_state(TARGET.as_u64(), TENANT, "chunks_id_seq")
        .expect("read sequence state")
        .expect("the counter must land in the target");
    assert_eq!(state.current_value, 4_200);

    assert!(
        catalog
            .get_sequence(SOURCE.as_u64(), TENANT, "chunks_id_seq")
            .expect("read source sequence")
            .is_some(),
        "the source keeps its sequence"
    );
}

#[test]
fn the_source_rows_survive_the_copy_unchanged() {
    let (_dir, catalog) = open();
    seed_source(&catalog);

    copy_database_metadata(&catalog, SOURCE, TARGET).expect("copy metadata");

    let params = catalog
        .get_vector_index_params(SOURCE.as_u64(), TENANT, "chunks", "embedding")
        .expect("read params")
        .expect("the source keeps its params");
    assert_eq!(params.database_id, SOURCE.as_u64());
    assert_eq!(params.dim, 384);

    let stats = catalog
        .load_column_stats(SOURCE.as_u64(), TENANT, "chunks")
        .expect("read stats");
    assert_eq!(stats.len(), 1);
    assert_eq!(stats[0].database_id, SOURCE.as_u64());
    assert_eq!(stats[0].row_count, 10_000);

    let records = catalog
        .list_index_records_in_database(SOURCE.as_u64())
        .expect("read index records");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].database_id, SOURCE.as_u64());
}

/// The clone stamps a descriptor for `chunks`, so its named checkpoints
/// must reach the target under the target's own key.
#[test]
fn checkpoints_follow_the_collection_into_the_clone() {
    use crate::control::security::catalog::types::{CheckpointDoc, CheckpointRecord};

    let (_dir, catalog) = open();
    seed_source(&catalog);
    catalog
        .put_checkpoint(&CheckpointRecord {
            database_id: SOURCE.as_u64(),
            tenant_id: TENANT,
            collection: "chunks".into(),
            doc_id: "doc-1".into(),
            checkpoint_name: "launch".into(),
            version_vector_json: "{\"n1\":4}".into(),
            created_by: "cloner".into(),
            created_at: 10,
        })
        .expect("seed checkpoint");

    copy_database_metadata(&catalog, SOURCE, TARGET).expect("copy metadata");

    let doc = CheckpointDoc::new(TARGET.as_u64(), TENANT, "chunks", "doc-1");
    let copied = catalog
        .get_checkpoint(doc, "launch")
        .expect("read checkpoint")
        .expect("the checkpoint must land in the target");
    assert_eq!(copied.database_id, TARGET.as_u64());
    assert_eq!(copied.version_vector_json, "{\"n1\":4}");

    let source_doc = CheckpointDoc::new(SOURCE.as_u64(), TENANT, "chunks", "doc-1");
    assert!(
        catalog
            .get_checkpoint(source_doc, "launch")
            .expect("read source")
            .is_some(),
        "the source keeps its checkpoint"
    );
}

/// The clone stamps the view's target collection, so the definition must
/// travel with it.
#[test]
fn a_materialized_view_definition_reaches_the_clone() {
    let (_dir, catalog) = open();
    seed_source(&catalog);
    seed_owner_paired_objects(&catalog);

    copy_database_metadata(&catalog, SOURCE, TARGET).expect("copy metadata");

    let copied = catalog
        .get_committed_materialized_view(TARGET.as_u64(), TENANT, "chunk_counts")
        .expect("read view")
        .expect("the definition must land in the target");
    assert_eq!(copied.database_id, TARGET.as_u64());
    assert_eq!(copied.source, "chunks");
    assert!(
        catalog
            .get_committed_materialized_view(SOURCE.as_u64(), TENANT, "chunk_counts")
            .expect("read source")
            .is_some(),
        "the source keeps its definition"
    );
}

/// Seed one source object of every kind the integrity check pairs with an
/// owner row and `copy_scoped_objects` copies.
fn seed_owner_paired_objects(catalog: &SystemCatalog) {
    use crate::control::security::catalog::StoredContinuousAggregate;
    use crate::control::security::catalog::StoredMaterializedView;
    use crate::control::security::catalog::trigger_types::{
        StoredTrigger, TriggerEvents, TriggerGranularity, TriggerTiming,
    };
    use crate::event::streaming_mv::StreamingMvDef;

    catalog
        .put_trigger(&StoredTrigger {
            tenant_id: TENANT,
            database_id: SOURCE,
            name: "chunks_audit".into(),
            collection: "chunks".into(),
            timing: TriggerTiming::After,
            events: TriggerEvents {
                on_insert: true,
                on_update: false,
                on_delete: false,
            },
            granularity: TriggerGranularity::Row,
            when_condition: None,
            body_sql: "BEGIN END".into(),
            priority: 0,
            enabled: true,
            execution_mode: Default::default(),
            security: Default::default(),
            batch_mode: Default::default(),
            owner: "cloner".into(),
            created_at: 0,
            descriptor_version: 1,
            modification_hlc: Default::default(),
        })
        .expect("seed trigger");

    catalog
        .put_materialized_view(&StoredMaterializedView {
            database_id: SOURCE.as_u64(),
            tenant_id: TENANT,
            name: "chunk_counts".into(),
            source: "chunks".into(),
            query_sql: "SELECT count(*) FROM chunks".into(),
            refresh_mode: "auto".into(),
            owner: "cloner".into(),
            created_at: 0,
            descriptor_version: 1,
            modification_hlc: Default::default(),
        })
        .expect("seed materialized view");

    catalog
        .put_continuous_aggregate(&StoredContinuousAggregate {
            database_id: SOURCE.as_u64(),
            tenant_id: TENANT,
            name: "chunks_hourly".into(),
            source: "chunks".into(),
            def_bytes: Vec::new(),
            owner: "cloner".into(),
            created_at: 0,
            descriptor_version: 1,
            modification_hlc: Default::default(),
        })
        .expect("seed continuous aggregate");

    catalog
        .put_streaming_mv(&StreamingMvDef {
            database_id: SOURCE,
            tenant_id: TENANT,
            name: "chunks_live".into(),
            source_stream: "chunks_stream".into(),
            group_by_columns: Vec::new(),
            aggregates: Vec::new(),
            filter_expr: None,
            owner: "cloner".into(),
            created_at: 0,
        })
        .expect("seed streaming mv");
}

/// Every copied object the integrity check pairs with an owner gets that
/// row under the target database, so DDL authorization works on the clone
/// without waiting for a later pass.
#[test]
fn every_owner_paired_copy_lands_its_owner_row() {
    let (_dir, catalog) = open();
    seed_source(&catalog);
    seed_owner_paired_objects(&catalog);

    copy_database_metadata(&catalog, SOURCE, TARGET).expect("copy metadata");

    let owners = catalog.load_all_owners().expect("read owners");
    for (kind, name) in [
        (object_type::TRIGGER, "chunks_audit"),
        (object_type::MATERIALIZED_VIEW, "chunk_counts"),
        (object_type::CONTINUOUS_AGGREGATE, "chunks_hourly"),
        (object_type::STREAMING_MATERIALIZED_VIEW, "chunks_live"),
    ] {
        assert!(
            owners
                .iter()
                .any(|owner| owner.database_id == TARGET.as_u64()
                    && owner.object_type == kind
                    && owner.object_name == name
                    && owner.tenant_id == TENANT
                    && owner.owner_username == "cloner"),
            "{kind} '{name}' must carry an owner row in the target database"
        );
    }
}

/// Synonym groups and custom types stay with the source here. Each needs
/// the in-memory registry and, for a group, the per-node FTS backend —
/// neither of which this module can reach. The clone handler proposes a
/// catalog entry per row instead, and the clone handler's own test covers
/// that they arrive.
#[test]
fn synonym_groups_and_custom_types_stay_with_the_source() {
    use crate::control::security::catalog::{CustomTypeDef, StoredCustomType, StoredSynonymGroup};

    let (_dir, catalog) = open();
    seed_source(&catalog);
    catalog
        .put_synonym_group(&StoredSynonymGroup {
            database_id: SOURCE.as_u64(),
            tenant_id: TENANT,
            name: "db_terms".into(),
            terms: vec!["database".into(), "db".into()],
            created_at: 5,
            modification_hlc: nodedb_types::Hlc::ZERO,
        })
        .expect("seed synonym group");
    catalog
        .put_custom_type(&StoredCustomType {
            database_id: SOURCE.as_u64(),
            tenant_id: TENANT,
            name: "mood".into(),
            def: CustomTypeDef::Enum {
                labels: vec!["joy".into(), "anger".into()],
            },
            oid: 70_005,
            created_at: 5,
        })
        .expect("seed custom type");

    copy_database_metadata(&catalog, SOURCE, TARGET).expect("copy metadata");

    assert!(
        catalog
            .get_synonym_group(TARGET.as_u64(), TENANT, "db_terms")
            .expect("read target group")
            .is_none(),
        "a catalog-only copy would list a group whose expansion does nothing"
    );
    assert!(
        catalog
            .get_custom_type(TARGET.as_u64(), TENANT, "mood")
            .expect("read target type")
            .is_none(),
        "a catalog-only copy would leave the type unresolvable until restart"
    );
    assert!(
        catalog
            .get_synonym_group(SOURCE.as_u64(), TENANT, "db_terms")
            .expect("read source group")
            .is_some(),
        "the source keeps its group"
    );
}

/// A database the clone never touched keeps an empty metadata set.
#[test]
fn an_unrelated_database_gains_nothing() {
    let (_dir, catalog) = open();
    seed_source(&catalog);

    copy_database_metadata(&catalog, SOURCE, TARGET).expect("copy metadata");

    let other = DatabaseId::new(9);
    assert!(
        catalog
            .list_vector_index_params_in_database(other.as_u64())
            .expect("read params")
            .is_empty()
    );
    assert!(
        catalog
            .load_column_stats_in_database(other.as_u64())
            .expect("read stats")
            .is_empty()
    );
}

#[test]
fn cloned_rls_policy_gets_target_database_id_and_survives_source_teardown() {
    use crate::control::catalog_entry::CatalogEntry;
    use crate::control::security::catalog::StoredRlsPolicy;
    use crate::control::server::shared::ddl::neutral::database::teardown::plan_database_teardown;

    let (_dir, catalog) = open();
    seed_source(&catalog);

    let src_qual = QualifiedCollection::new(SOURCE, "chunks")
        .as_str()
        .to_string();
    let tgt_qual = QualifiedCollection::new(TARGET, "chunks")
        .as_str()
        .to_string();
    catalog
        .put_rls_policy(&StoredRlsPolicy {
            tenant_id: TENANT,
            database_id: SOURCE.as_u64(),
            collection: src_qual.clone(),
            display_collection: "chunks".into(),
            name: "owner_only".into(),
            policy_type_tag: 0,
            predicate_text: String::new(),
            mode_tag: 0,
            on_deny_json: sonic_rs::to_string(&crate::control::security::deny::DenyMode::default())
                .expect("ser deny mode"),
            enabled: true,
            created_by: "cloner".into(),
            created_at: 1,
        })
        .expect("seed source rls policy");

    copy_database_metadata(&catalog, SOURCE, TARGET).expect("copy metadata");

    let copied = catalog
        .get_rls_policy(TENANT, &tgt_qual, "owner_only")
        .expect("read target rls policy")
        .expect("target rls policy must exist");
    assert_eq!(copied.database_id, TARGET.as_u64());
    assert_eq!(copied.collection, tgt_qual);

    let plan = plan_database_teardown(&catalog, SOURCE).expect("plan source teardown");
    let deleted_rls_collections: Vec<String> = plan
        .into_iter()
        .filter_map(|entry| match entry {
            CatalogEntry::DeleteRlsPolicy { collection, .. } => Some(collection),
            _ => None,
        })
        .collect();
    assert_eq!(deleted_rls_collections, vec![src_qual]);
}

#[test]
fn a_copied_sequence_has_its_owner_row_in_the_target() {
    let (_dir, catalog) = open();
    catalog
        .put_sequence(&StoredSequence::new(
            SOURCE.as_u64(),
            TENANT,
            "ids".into(),
            "cloner".into(),
        ))
        .expect("seed sequence");

    copy_database_metadata(&catalog, SOURCE, TARGET).expect("copy");

    let owners = catalog.load_all_owners().expect("owners");
    let keyed: Vec<u64> = owners
        .iter()
        .filter(|o| o.object_type == object_type::SEQUENCE && o.object_name == "ids")
        .map(|o| o.database_id)
        .collect();
    assert_eq!(keyed, vec![TARGET.as_u64()]);
}
