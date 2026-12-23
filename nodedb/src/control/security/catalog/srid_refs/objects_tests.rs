use super::*;
use crate::control::security::catalog::custom_types::{
    CompositeField, StoredCustomType, UNASSIGNED_OID,
};
use crate::control::security::catalog::materialized_view::StoredMaterializedView;
use crate::control::security::catalog::rls::StoredRlsPolicy;
use crate::event::alert::types::{AlertCondition, AlertDef, CompareOp};
use crate::event::scheduler::types::{MissedPolicy, ScheduleDef, ScheduleScope};
use crate::event::streaming_mv::types::{AggDef, AggFunction, StreamingMvDef};
use nodedb_types::DatabaseId;

const CODE: u32 = 910_042;

/// The lines a catalog holding what `put` writes reports. The same catalog
/// reports nothing for another code.
#[track_caller]
fn referrers(put: impl FnOnce(&SystemCatalog)) -> Vec<String> {
    let dir = tempfile::tempdir().expect("tmpdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("open");
    put(&catalog);
    let lines = |code: u32| {
        let mut lines = Vec::new();
        catalog
            .stored_object_referrers(code, &mut lines)
            .expect("scan");
        lines
    };
    assert_eq!(lines(CODE + 1), Vec::<String>::new());
    lines(CODE)
}

#[test]
fn an_empty_catalog_reports_nothing() {
    assert!(referrers(|_| {}).is_empty());
}

#[test]
fn a_materialized_view_query_is_read() {
    let view = StoredMaterializedView {
        database_id: 0,
        tenant_id: 1,
        name: "mv_local".into(),
        source: "parcels".into(),
        query_sql: "SELECT id, ST_Transform(g, 910042) AS g FROM parcels".into(),
        refresh_mode: "auto".into(),
        owner: "admin".into(),
        created_at: 0,
        descriptor_version: 0,
        modification_hlc: Default::default(),
    };
    assert_eq!(
        referrers(|catalog| catalog.put_materialized_view(&view).expect("put")),
        vec!["materialized view 'mv_local' (tenant 1, database 0): query"]
    );
}

#[test]
fn a_streaming_view_filter_and_input_are_read() {
    let view = StreamingMvDef {
        database_id: DatabaseId::DEFAULT,
        tenant_id: 1,
        name: "smv".into(),
        source_stream: "changes".into(),
        group_by_columns: Vec::new(),
        aggregates: vec![AggDef {
            output_name: "east".into(),
            function: AggFunction::Max,
            input_expr: "ST_X(ST_Transform(g, 910042))".into(),
        }],
        filter_expr: Some("ST_X(ST_Transform(g, 910042)) > 0".into()),
        owner: "admin".into(),
        created_at: 0,
    };
    assert_eq!(
        referrers(|catalog| catalog.put_streaming_mv(&view).expect("put")),
        vec![
            "streaming materialized view 'smv' (tenant 1, database 0): WHERE",
            "streaming materialized view 'smv' (tenant 1, database 0): aggregate 'east'",
        ]
    );
}

#[test]
fn a_schedule_body_is_read() {
    let schedule = ScheduleDef {
        database_id: 0,
        tenant_id: 1,
        name: "nightly".into(),
        cron_expr: "0 3 * * *".into(),
        body_sql: "BEGIN UPDATE parcels SET g = ST_SetSRID(g, 910042) WHERE id = 'a'; END".into(),
        scope: ScheduleScope::Normal,
        missed_policy: MissedPolicy::Skip,
        allow_overlap: true,
        enabled: true,
        target_collection: None,
        owner: "admin".into(),
        created_at: 0,
    };
    assert_eq!(
        referrers(|catalog| catalog.put_schedule(&schedule).expect("put")),
        vec!["schedule 'nightly' (tenant 1, database 0): body"]
    );
}

fn policy(predicate: &str) -> StoredRlsPolicy {
    StoredRlsPolicy {
        tenant_id: 1,
        database_id: 0,
        collection: "0/parcels".into(),
        display_collection: "parcels".into(),
        name: "at_origin".into(),
        policy_type_tag: 0,
        predicate_text: predicate.into(),
        mode_tag: 0,
        on_deny_json: "\"Silent\"".into(),
        enabled: true,
        created_by: "admin".into(),
        created_at: 0,
    }
}

#[test]
fn an_rls_predicate_is_read() {
    let lines = |predicate: &str| {
        let policy = policy(predicate);
        referrers(|catalog| catalog.put_rls_policy(&policy).expect("put"))
    };
    assert_eq!(
        lines("g = 'SRID=910042;POINT(0 0)'"),
        vec!["RLS policy 'at_origin' on 'parcels' (tenant 1, database 0): USING"]
    );
    assert!(lines("amount = 910042").is_empty());
    // No text is no row filter.
    assert!(lines("").is_empty());
}

#[test]
fn an_alert_filter_is_read() {
    let alert = AlertDef {
        database_id: 0,
        tenant_id: 1,
        name: "drift".into(),
        collection: "sensors".into(),
        where_filter: Some("ST_X(ST_Transform(g, 910042)) > 0".into()),
        condition: AlertCondition {
            agg_func: "avg".into(),
            column: "temperature".into(),
            op: CompareOp::Gt,
            threshold: 90.0,
        },
        group_by: Vec::new(),
        window_ms: 300_000,
        fire_after: 1,
        recover_after: 1,
        severity: "warning".into(),
        notify_targets: Vec::new(),
        enabled: true,
        owner: "admin".into(),
        created_at: 0,
    };
    assert_eq!(
        referrers(|catalog| catalog.put_alert_rule(&alert).expect("put")),
        vec!["alert 'drift' (tenant 1, database 0): WHERE"]
    );
}

#[test]
fn a_composite_field_type_is_read() {
    let custom = |def: CustomTypeDef| StoredCustomType {
        database_id: 0,
        tenant_id: 1,
        name: "site".into(),
        def,
        oid: UNASSIGNED_OID,
        created_at: 0,
    };
    let composite = custom(CustomTypeDef::Composite {
        fields: vec![CompositeField {
            name: "loc".into(),
            type_name: "GEOMETRY(Point, 910042)".into(),
        }],
    });
    assert_eq!(
        referrers(|catalog| catalog.put_custom_type(&composite).expect("put")),
        vec!["type 'site' (tenant 1, database 0): field 'loc' type"]
    );
    let labels = custom(CustomTypeDef::Enum {
        labels: vec!["910042".into()],
    });
    assert!(referrers(|catalog| catalog.put_custom_type(&labels).expect("put")).is_empty());
}
