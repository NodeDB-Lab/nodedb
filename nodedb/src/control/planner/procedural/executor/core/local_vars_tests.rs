use super::*;

use nodedb_types::{DatabaseId, Value};

use crate::bridge::dispatch::{BridgeResponse, CoreChannelDataSide};
use crate::bridge::envelope::{Response, Status, describe_row_context};
use crate::control::cluster::test_one_node::{OneNodeCluster, boot_with_core};
use crate::control::planner::procedural::parse_block;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::neutral::collection::create::handler::create_collection;
use crate::control::server::shared::ddl::neutral::collection::create::request::CreateCollectionRequest;
use crate::control::state::SharedState;
use crate::data::executor::response_codec::RowContext;
use crate::types::{Lsn, TenantId};

#[test]
fn parse_select_into_preserves_projection_order_and_strict() {
    let plan = parse_select_into("SELECT z, a INTO STRICT x, y FROM items WHERE id = 'k1'")
        .expect("valid parse")
        .expect("detected SELECT INTO");
    assert!(plan.strict);
    assert_eq!(plan.targets, vec!["x", "y"]);
    assert_eq!(plan.plain_sql, "SELECT z, a FROM items WHERE id = 'k1'");
}

#[test]
fn parse_select_into_ignores_comments_and_quoted_strings() {
    let ignored = parse_select_into(
        "/* SELECT a INTO STRICT x */ SELECT 'INTO STRICT x' AS col FROM items WHERE note = 'SELECT q INTO r'",
    )
    .expect("parse succeeds");
    assert_eq!(ignored, None);

    let plan = parse_select_into(
        "/* c */ SELECT /* INTO STRICT fake */ z, 'INTO STRICT' INTO /* c2 */ x, y FROM items WHERE note = 'INTO x'",
    )
    .expect("parse succeeds")
    .expect("detected outer INTO");
    assert!(!plan.strict);
    assert_eq!(plan.targets, vec!["x", "y"]);
    assert!(plan.plain_sql.contains("'INTO STRICT'"));
    assert!(plan.plain_sql.contains("'INTO x'"));
}

#[test]
fn parse_select_into_rejects_table_missing_target_and_union() {
    assert!(parse_select_into("SELECT a INTO TABLE tmp_tbl FROM items").is_err());
    assert!(parse_select_into("SELECT a INTO STRICT FROM items").is_err());
    assert!(parse_select_into("SELECT a INTO x FROM items UNION SELECT a FROM other").is_err());
}

#[derive(Clone, Default)]
struct StubScanCore {
    rows: Arc<Mutex<Vec<serde_json::Value>>>,
}

impl StubScanCore {
    fn set_rows(&self, rows: Vec<serde_json::Value>) {
        *self.rows.lock().expect("rows lock") = rows;
    }

    fn spawn(
        &self,
        state: Arc<SharedState>,
        mut side: CoreChannelDataSide,
    ) -> tokio::task::JoinHandle<()> {
        let rows = Arc::clone(&self.rows);
        tokio::spawn(async move {
            loop {
                while let Ok(req) = side.request_rx.try_pop() {
                    let req = req.inner;
                    let current = rows.lock().expect("rows lock").clone();
                    let payload = match describe_row_context(&req.plan) {
                        RowContext::ScanEnvelope => {
                            let wrapped: Vec<serde_json::Value> = current
                                .into_iter()
                                .enumerate()
                                .map(|(i, data)| {
                                    let key =
                                        crate::engine::document::store::StorageKey::for_surrogate(
                                            nodedb_types::Surrogate::new((i + 1) as u32),
                                        );
                                    serde_json::json!({ "id": key.to_string(), "data": data })
                                })
                                .collect();
                            nodedb_types::json_to_msgpack(&serde_json::Value::Array(wrapped))
                                .expect("msgpack scan")
                        }
                        RowContext::Flat => {
                            nodedb_types::json_to_msgpack(&serde_json::Value::Array(current))
                                .expect("msgpack flat")
                        }
                    };
                    let resp = Response {
                        request_id: req.request_id,
                        status: Status::Ok,
                        attempt: 1,
                        partial: false,
                        payload: crate::bridge::envelope::Payload::from_vec(payload),
                        watermark_lsn: Lsn::ZERO,
                        error_code: None,
                        stage_vote: None,
                        read_vshards: crate::types::ReadShards::new(),
                        write_set: Vec::new(),
                        read_surrogates: None,
                    };
                    side.response_tx
                        .try_push(BridgeResponse { inner: resp })
                        .expect("push response");
                }
                state.poll_and_route_responses();
                tokio::task::yield_now().await;
            }
        })
    }
}

fn test_identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        1,
        "local_vars_test",
        TenantId::new(1),
        vec![],
        true,
        None,
        AuthenticatedIdentity::default_database_set(true),
    )
}

async fn setup_cluster(core: &StubScanCore) -> OneNodeCluster {
    let spawner = core.clone();
    let cluster = boot_with_core(|_| {}, move |s, side| spawner.spawn(s, side)).await;
    let columns = vec![
        ("id".to_string(), "TEXT PRIMARY KEY".to_string()),
        ("z".to_string(), "INT".to_string()),
        ("a".to_string(), "TEXT".to_string()),
        ("note".to_string(), "TEXT".to_string()),
    ];
    create_collection(
        &cluster.state,
        &test_identity(),
        &CreateCollectionRequest {
            name: "lv_items",
            engine: Some("document_strict"),
            columns: &columns,
            options: &[],
            flags: &[],
            balanced_raw: None,
            if_not_exists: false,
        },
        DatabaseId::DEFAULT,
    )
    .await
    .expect("create lv_items");
    cluster
}

#[tokio::test]
async fn select_into_binds_projection_order_and_strict_cases() {
    let core = StubScanCore::default();
    let cluster = setup_cluster(&core).await;
    let exec = StatementExecutor::new(&cluster.state, test_identity(), TenantId::new(1), 0);

    // Multi-column projection order: z precedes a even though z > a alphabetically.
    core.set_rows(vec![
        serde_json::json!({ "id": "k1", "z": 42, "a": "alpha", "note": "ok" }),
    ]);
    let block = parse_block(
        "BEGIN \
           DECLARE v_z INT := 0; \
           DECLARE v_a TEXT; \
           DECLARE filter_text TEXT := 'INTO STRICT'; \
           SELECT z, a INTO STRICT v_z, v_a FROM lv_items WHERE note = filter_text; \
           out_z := v_z + 1; \
           out_a := v_a || '-ok'; \
         END",
    )
    .expect("parse block");
    exec.execute_block(&block, &RowBindings::empty())
        .await
        .expect("1-row STRICT succeeds");
    let outs = exec.take_out_values();
    assert_eq!(outs.get("out_z"), Some(&Value::Integer(43)));
    assert_eq!(outs.get("out_a"), Some(&Value::String("alpha-ok".into())));

    // 0 rows: STRICT errors, non-STRICT binds NULL.
    core.set_rows(vec![]);
    let strict_zero =
        parse_block("BEGIN DECLARE x INT := 7; SELECT z INTO STRICT x FROM lv_items; END")
            .expect("parse");
    let err = exec
        .execute_block(&strict_zero, &RowBindings::empty())
        .await
        .expect_err("0 rows STRICT must fail");
    assert!(err.to_string().contains("returned no rows"), "{err}");

    let non_strict_zero =
        parse_block("BEGIN DECLARE x INT := 7; SELECT z INTO x FROM lv_items; out_x := x; END")
            .expect("parse");
    exec.execute_block(&non_strict_zero, &RowBindings::empty())
        .await
        .expect("0 rows non-STRICT binds NULL");
    let outs = exec.take_out_values();
    assert_eq!(outs.get("out_x"), Some(&Value::Null));

    // >1 rows: STRICT errors, non-STRICT binds first row.
    core.set_rows(vec![
        serde_json::json!({ "id": "k1", "z": 10, "a": "first", "note": "n1" }),
        serde_json::json!({ "id": "k2", "z": 20, "a": "second", "note": "n2" }),
    ]);
    let err = exec
        .execute_block(&strict_zero, &RowBindings::empty())
        .await
        .expect_err(">1 rows STRICT must fail");
    assert!(err.to_string().contains("more than one row"), "{err}");

    let non_strict_multi =
        parse_block("BEGIN DECLARE x INT; SELECT z INTO x FROM lv_items; out_x := x; END")
            .expect("parse");
    exec.execute_block(&non_strict_multi, &RowBindings::empty())
        .await
        .expect(">1 rows non-STRICT takes first row");
    let outs = exec.take_out_values();
    assert_eq!(outs.get("out_x"), Some(&Value::Integer(10)));
}

#[tokio::test]
async fn for_loop_shadows_and_restores_local_var_on_break_and_error() {
    let core = StubScanCore::default();
    let cluster = setup_cluster(&core).await;
    let exec = StatementExecutor::new(&cluster.state, test_identity(), TenantId::new(1), 0);

    let block_break = parse_block(
        "BEGIN \
           DECLARE i INT := 99; \
           DECLARE acc INT := 0; \
           FOR i IN 1..5 LOOP \
             acc := acc + i; \
             IF i = 2 THEN BREAK; END IF; \
           END LOOP; \
           after_i := i; \
           after_acc := acc; \
         END",
    )
    .expect("parse");
    exec.execute_block(&block_break, &RowBindings::empty())
        .await
        .expect("break loop succeeds");
    let outs = exec.take_out_values();
    assert_eq!(outs.get("after_i"), Some(&Value::Integer(99)));
    assert_eq!(outs.get("after_acc"), Some(&Value::Integer(3)));

    let exec_err = StatementExecutor::new(&cluster.state, test_identity(), TenantId::new(1), 0);
    let block_err = parse_block(
        "BEGIN \
           DECLARE i INT := 77; \
           FOR i IN 1..3 LOOP \
             RAISE EXCEPTION 'boom'; \
           END LOOP; \
         EXCEPTION \
           WHEN OTHERS THEN \
             recovered_i := i; \
         END",
    )
    .expect("parse");
    exec_err
        .execute_block(&block_err, &RowBindings::empty())
        .await
        .expect("exception handler recovers i");
    let outs = exec_err.take_out_values();
    assert_eq!(outs.get("recovered_i"), Some(&Value::Integer(77)));
}
