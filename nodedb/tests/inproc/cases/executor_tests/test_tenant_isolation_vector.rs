// SPDX-License-Identifier: BUSL-1.1

//! Cross-tenant isolation: Vector engine.
//!
//! Tenant A inserts vectors. Tenant B searches — must get zero results.

use nodedb::bridge::envelope::Status;
use nodedb_physical::physical_plan::{PhysicalPlan, VectorOp};
use nodedb_types::vector_distance::DistanceMetric;
use nodedb_types::{DatabaseId, QualifiedCollection};

use super::helpers::*;

#[test]
fn vector_search_isolated() {
    let (mut core, mut tx, mut rx, _dir) = make_core();

    // Tenant A inserts vectors.
    for i in 0..10u32 {
        send_ok_as_tenant(
            &mut core,
            &mut tx,
            &mut rx,
            TENANT_A,
            PhysicalPlan::Vector(VectorOp::Insert {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "embeddings"),
                vector: vec![i as f32, 0.0, 0.0],
                dim: 3,
                field_name: String::new(),
                surrogate: nodedb_types::Surrogate::new(i + 1),
                pk_bytes: None,
                provenance: None,
            }),
        );
    }

    // Tenant A can search and find results.
    let resp_a = send_raw_as_tenant(
        &mut core,
        &mut tx,
        &mut rx,
        TENANT_A,
        PhysicalPlan::Vector(VectorOp::Search {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "embeddings"),
            query_vector: vec![5.0f32, 0.0, 0.0],
            top_k: Some(3),
            ef_search: 0,
            filter_bitmap: None,
            field_name: String::new(),
            rls_filters: Vec::new(),
            filters: Vec::new(),
            inline_prefilter_plan: None,
            ann_options: Default::default(),
            skip_payload_fetch: false,
            payload_filters: Vec::new(),
            metric: Some(DistanceMetric::L2),
            system_time: nodedb_types::SystemTimeScope::Current,
        }),
    );
    assert_eq!(resp_a.status, Status::Ok);
    assert!(!resp_a.payload.is_empty(), "Tenant A should find vectors");

    // Tenant B searches the same collection — must get zero results.
    let resp_b = send_raw_as_tenant(
        &mut core,
        &mut tx,
        &mut rx,
        TENANT_B,
        PhysicalPlan::Vector(VectorOp::Search {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "embeddings"),
            query_vector: vec![5.0f32, 0.0, 0.0],
            top_k: Some(3),
            ef_search: 0,
            filter_bitmap: None,
            field_name: String::new(),
            rls_filters: Vec::new(),
            filters: Vec::new(),
            inline_prefilter_plan: None,
            ann_options: Default::default(),
            skip_payload_fetch: false,
            payload_filters: Vec::new(),
            metric: Some(DistanceMetric::L2),
            system_time: nodedb_types::SystemTimeScope::Current,
        }),
    );
    // Tenant B has no vector index for this collection — the engine returns
    // either Ok with empty results or Error (no index found). Both are correct
    // isolation: Tenant B cannot see Tenant A's vectors.
    let is_isolated = resp_b.status == Status::Error || resp_b.payload.is_empty() || {
        let json_b = payload_json(&resp_b.payload);
        let val: serde_json::Value =
            serde_json::from_str(&json_b).unwrap_or(serde_json::Value::Array(vec![]));
        let empty = vec![];
        val.as_array().unwrap_or(&empty).is_empty()
    };
    assert!(
        is_isolated,
        "Tenant B vector search must return 0 results or error, got: {:?}",
        resp_b.status
    );
}
