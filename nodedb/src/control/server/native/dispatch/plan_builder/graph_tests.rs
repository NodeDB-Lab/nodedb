use super::*;
use serde_json::json;

fn algo_fields(algo_params: Option<serde_json::Value>) -> TextFields {
    TextFields {
        algorithm: Some("pagerank".to_string()),
        algo_params,
        ..Default::default()
    }
}

fn params_of(plan: PhysicalPlan) -> crate::engine::graph::algo::params::AlgoParams {
    let PhysicalPlan::Graph(GraphOp::Algo { params, .. }) = plan else {
        panic!("expected GraphOp::Algo");
    };
    params
}

#[tokio::test]
async fn build_algo_parses_personalization_from_algo_params() {
    let fields = algo_fields(Some(json!({
        "personalization_vector": { "alice": 1.0, "bob": 0.5 }
    })));
    let pv = params_of(build_algo(&fields, "social").await.unwrap())
        .personalization_vector
        .expect("personalization present");
    assert_eq!(pv.get("alice"), Some(&1.0));
    assert_eq!(pv.get("bob"), Some(&0.5));
}

#[tokio::test]
async fn build_algo_without_personalization_is_none() {
    assert!(
        params_of(build_algo(&algo_fields(None), "social").await.unwrap())
            .personalization_vector
            .is_none()
    );
    // An algo_params object that omits the key is also None.
    let fields = algo_fields(Some(json!({ "other": 1 })));
    assert!(
        params_of(build_algo(&fields, "social").await.unwrap())
            .personalization_vector
            .is_none()
    );
}

#[tokio::test]
async fn build_algo_rejects_non_numeric_weight() {
    let fields = algo_fields(Some(
        json!({ "personalization_vector": { "alice": "high" } }),
    ));
    assert!(build_algo(&fields, "social").await.is_err());
}

#[test]
fn edge_properties_store_a_native_object() {
    use nodedb_types::Value;
    let price = Value::Decimal("12.50".parse().expect("decimal"));
    let fields = std::collections::HashMap::from([
        ("weight".to_string(), Value::Integer(3)),
        ("price".to_string(), price.clone()),
    ]);
    let bytes = edge_properties_msgpack(Some(&Value::Object(fields.clone())))
        .expect("object properties encode");
    assert_eq!(
        nodedb_types::ObjectView::new(&bytes)
            .expect("object")
            .format(),
        nodedb_types::ObjectFormat::Native
    );
    assert_eq!(
        nodedb_graph::decode_edge_properties(&bytes).expect("decode"),
        fields
    );
    assert_eq!(
        nodedb_graph::csr::weights::extract_weight_from_properties(&bytes),
        3.0
    );
    assert!(edge_properties_msgpack(None).expect("absent").is_empty());
    assert!(
        edge_properties_msgpack(Some(&Value::Null))
            .expect("null")
            .is_empty()
    );
    assert!(edge_properties_msgpack(Some(&Value::Array(vec![Value::Integer(1)]))).is_err());
}

#[tokio::test]
async fn build_algo_rejects_non_object_personalization() {
    let fields = algo_fields(Some(json!({ "personalization_vector": [1, 2, 3] })));
    assert!(build_algo(&fields, "social").await.is_err());
}
