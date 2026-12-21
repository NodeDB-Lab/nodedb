use super::*;

fn label_fields(labels: Option<Vec<&str>>) -> TextFields {
    TextFields {
        edge_labels: labels.map(|l| l.into_iter().map(str::to_string).collect()),
        ..Default::default()
    }
}

#[test]
fn rag_fusion_edge_label_takes_none_or_one() {
    assert_eq!(rag_fusion_edge_label(&label_fields(None)).unwrap(), None);
    assert_eq!(
        rag_fusion_edge_label(&label_fields(Some(vec![]))).unwrap(),
        None
    );
    assert_eq!(
        rag_fusion_edge_label(&label_fields(Some(vec!["hop"]))).unwrap(),
        Some("hop".to_string())
    );
}

#[test]
fn rag_fusion_edge_label_refuses_more_than_one() {
    let error = rag_fusion_edge_label(&label_fields(Some(vec!["a", "b"])))
        .expect_err("two labels must be refused");
    assert!(error.to_string().contains("one edge label"), "{error}");
}

#[test]
fn check_rrf_k_rejects_non_positive_and_non_finite() {
    assert_eq!(check_rrf_k("text_k", 35.0).unwrap(), 35.0);
    assert!(check_rrf_k("vector_k", 0.0).is_err());
    assert!(check_rrf_k("graph_k", -1.0).is_err());
    assert!(check_rrf_k("text_k", f64::NAN).is_err());
    assert!(check_rrf_k("text_k", f64::INFINITY).is_err());
}
