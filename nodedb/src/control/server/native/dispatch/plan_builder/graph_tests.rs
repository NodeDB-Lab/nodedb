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
    // An empty algo_params object omits personalization_vector cleanly.
    let fields = algo_fields(Some(json!({})));
    assert!(
        params_of(build_algo(&fields, "social").await.unwrap())
            .personalization_vector
            .is_none()
    );
    // Unknown keys in algo_params must be rejected, never silently dropped.
    let unknown = algo_fields(Some(json!({ "other": 1 })));
    assert!(build_algo(&unknown, "social").await.is_err());
}

#[tokio::test]
async fn build_algo_applies_and_validates_damping_and_other_algo_params() {
    let pr = algo_fields(Some(json!({ "damping": 0.5, "tolerance": 1e-4 })));
    let parsed = params_of(build_algo(&pr, "social").await.unwrap());
    assert_eq!(parsed.damping, Some(0.5));
    assert_eq!(parsed.damping_factor(), 0.5);
    assert_eq!(parsed.tolerance, Some(1e-4));

    // Out-of-range damping and wrong-algorithm damping are rejected.
    let bad_damping = algo_fields(Some(json!({ "damping": 1.5 })));
    assert!(build_algo(&bad_damping, "social").await.is_err());

    let damping_on_wcc = TextFields {
        algorithm: Some("wcc".to_string()),
        algo_params: Some(json!({ "damping": 0.5 })),
        ..Default::default()
    };
    assert!(build_algo(&damping_on_wcc, "social").await.is_err());

    let sampled = TextFields {
        algorithm: Some("betweenness".to_string()),
        algo_params: Some(json!({ "sample_size": 10 })),
        ..Default::default()
    };
    assert_eq!(
        params_of(build_algo(&sampled, "social").await.unwrap()).sample_size,
        Some(10)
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

#[tokio::test]
async fn build_algo_validates_direction_depth_personalization_and_community_alias() {
    let community = TextFields {
        algorithm: Some("community".to_string()),
        depth: Some(10),
        ..Default::default()
    };
    assert!(build_algo(&community, "social").await.is_ok());

    let bad_dir = TextFields {
        algorithm: Some("degree".to_string()),
        direction: Some("sideways".to_string()),
        ..Default::default()
    };
    assert!(build_algo(&bad_dir, "social").await.is_err());

    let dir_on_wcc = TextFields {
        algorithm: Some("wcc".to_string()),
        direction: Some("in".to_string()),
        ..Default::default()
    };
    assert!(build_algo(&dir_on_wcc, "social").await.is_err());

    let zero_depth = TextFields {
        algorithm: Some("pagerank".to_string()),
        depth: Some(0),
        ..Default::default()
    };
    assert!(build_algo(&zero_depth, "social").await.is_err());

    let huge_depth = TextFields {
        algorithm: Some("pagerank".to_string()),
        depth: Some(1_001),
        ..Default::default()
    };
    assert!(build_algo(&huge_depth, "social").await.is_err());

    let depth_on_wcc = TextFields {
        algorithm: Some("wcc".to_string()),
        depth: Some(5),
        ..Default::default()
    };
    assert!(build_algo(&depth_on_wcc, "social").await.is_err());

    let neg_pv = algo_fields(Some(json!({ "personalization_vector": { "alice": -1.0 } })));
    assert!(build_algo(&neg_pv, "social").await.is_err());

    let pv_on_wcc = TextFields {
        algorithm: Some("wcc".to_string()),
        algo_params: Some(json!({ "personalization_vector": { "alice": 1.0 } })),
        ..Default::default()
    };
    assert!(build_algo(&pv_on_wcc, "social").await.is_err());

    let empty_pv_on_wcc = TextFields {
        algorithm: Some("wcc".to_string()),
        algo_params: Some(json!({ "personalization_vector": {} })),
        ..Default::default()
    };
    assert!(build_algo(&empty_pv_on_wcc, "social").await.is_err());

    let empty_pv_on_pagerank = algo_fields(Some(json!({ "personalization_vector": {} })));
    assert!(build_algo(&empty_pv_on_pagerank, "social").await.is_ok());
}

#[tokio::test]
async fn build_algo_requires_a_source_node_for_sssp() {
    let sssp = |start: Option<&str>| TextFields {
        algorithm: Some("sssp".to_string()),
        start_node: start.map(str::to_string),
        ..Default::default()
    };
    let err = build_algo(&sssp(None), "social").await.unwrap_err();
    assert!(
        matches!(&err, crate::Error::BadRequest { detail } if detail.contains("SSSP requires FROM")),
        "{err:?}"
    );
    let plan = build_algo(&sssp(Some("a")), "social").await.unwrap();
    assert_eq!(params_of(plan).source_node.as_deref(), Some("a"));
}
