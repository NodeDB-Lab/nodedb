// SPDX-License-Identifier: BUSL-1.1

use super::*;

fn parse(sql: &str) -> Result<VectorIndexParams, DdlError> {
    let stmt = parse_index_statement(sql, LEADING, &HEADER, OPTIONS, CONTEXT)?;
    validate(&stmt.options)
}

const BASE: &str = "CREATE VECTOR INDEX idx ON coll (emb)";

#[test]
fn documented_form_resolves_to_its_stated_values() {
    let p = parse(&format!(
        "{BASE} METRIC cosine DIM 384 M 32 EF_CONSTRUCTION 400"
    ))
    .unwrap();
    assert_eq!(p.metric, "cosine");
    assert_eq!(p.dim, 384);
    assert_eq!(p.m, 32);
    assert_eq!(p.ef_construction, 400);
    assert_eq!(p.index_type, "hnsw");
}

#[test]
fn metric_defaults_to_cosine_when_omitted() {
    assert_eq!(parse(&format!("{BASE} DIM 4")).unwrap().metric, "cosine");
}

#[test]
fn unknown_metric_is_rejected() {
    assert!(parse(&format!("{BASE} METRIC euclidian DIM 4")).is_err());
}

#[test]
fn metric_alias_is_normalized_not_rejected() {
    assert_eq!(
        parse(&format!("{BASE} METRIC EUCLIDEAN DIM 4"))
            .unwrap()
            .metric,
        "euclidean"
    );
}

#[test]
fn dim_is_required() {
    assert!(parse(&format!("{BASE} METRIC cosine")).is_err());
}

#[test]
fn zero_dim_is_rejected() {
    assert!(parse(&format!("{BASE} DIM 0")).is_err());
}

#[test]
fn non_numeric_dim_is_rejected() {
    assert!(parse(&format!("{BASE} DIM three")).is_err());
}

#[test]
fn non_numeric_ef_construction_is_rejected() {
    assert!(parse(&format!("{BASE} DIM 4 EF_CONSTRUCTION high")).is_err());
}

#[test]
fn zero_valued_build_parameter_is_rejected() {
    assert!(parse(&format!("{BASE} DIM 4 M 0")).is_err());
}

#[test]
fn unrecognized_option_syntax_is_rejected() {
    assert!(parse(&format!("{BASE} WITH (dim = 3, metric = 'cosine')")).is_err());
}

#[test]
fn unknown_index_type_is_rejected() {
    assert!(parse(&format!("{BASE} DIM 4 INDEX_TYPE bogus_type")).is_err());
}

#[test]
fn pq_m_must_divide_dim() {
    assert!(parse(&format!("{BASE} DIM 6 INDEX_TYPE hnsw_pq PQ_M 4")).is_err());
    assert!(parse(&format!("{BASE} DIM 4 INDEX_TYPE hnsw_pq PQ_M 2")).is_ok());
}

#[test]
fn quantization_parameters_require_a_quantized_index_type() {
    assert!(parse(&format!("{BASE} DIM 4 PQ_M 2")).is_err());
}

#[test]
fn ivf_nprobe_must_not_exceed_ivf_cells() {
    assert!(
        parse(&format!(
            "{BASE} DIM 4 INDEX_TYPE ivf_pq PQ_M 2 IVF_CELLS 8 IVF_NPROBE 64"
        ))
        .is_err()
    );
    assert!(
        parse(&format!(
            "{BASE} DIM 4 INDEX_TYPE ivf_pq PQ_M 2 IVF_CELLS 64 IVF_NPROBE 8"
        ))
        .is_ok()
    );
}

#[test]
fn if_not_exists_is_parsed_off_the_header() {
    let stmt = parse_index_statement(
        "CREATE VECTOR INDEX IF NOT EXISTS idx ON coll (emb) DIM 4",
        LEADING,
        &HEADER,
        OPTIONS,
        CONTEXT,
    )
    .unwrap();
    assert!(stmt.header.if_not_exists);
    assert_eq!(stmt.header.name, "idx");
    assert_eq!(stmt.header.column(), "emb");
}

#[test]
fn column_clause_is_optional() {
    let stmt = parse_index_statement(
        "CREATE VECTOR INDEX idx ON coll DIM 4",
        LEADING,
        &HEADER,
        OPTIONS,
        CONTEXT,
    )
    .unwrap();
    assert_eq!(stmt.header.column(), "");
}
