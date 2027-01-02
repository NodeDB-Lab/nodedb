// SPDX-License-Identifier: Apache-2.0

//! Graph DSL entry point.

use super::super::statement::{GraphStmt, NodedbStatement};
use super::{edge_list, edge_predicate, tokenizer, variants};
use crate::error::SqlError;
use crate::parser::preprocess::temporal::{ExprBoundary, extract_bounded};
use crate::temporal::{TemporalScope, ValidTime};
use nodedb_types::protocol::MAX_EDGE_STATEMENT_SQL_BYTES;

/// Parse a graph DSL statement.
///
/// `None` means the input is not graph DSL and the caller should keep trying
/// other statement families. `Some(Err(..))` means it *is* graph DSL and is
/// malformed — the two must stay apart, because returning `None` for a
/// malformed statement sends it to the general SQL parser, which can only
/// report that `GRAPH` is not an SQL statement and says nothing about the
/// clause actually at fault.
pub fn try_parse(sql: &str) -> Option<Result<NodedbStatement, SqlError>> {
    let trimmed = sql.trim();
    let upper = trimmed.to_ascii_uppercase();

    if upper.starts_with("MATCH ") || upper.starts_with("OPTIONAL MATCH ") {
        return Some(parse_match(trimmed));
    }

    if !upper.starts_with("GRAPH ") {
        return None;
    }

    Some(parse_graph(trimmed))
}

/// A MATCH statement: its temporal clauses split off, the rest kept for the
/// pattern compiler. Comments are not blanked: `--` is not a comment inside
/// a pattern.
fn parse_match(sql: &str) -> Result<NodedbStatement, SqlError> {
    let (body, temporal) = split_temporal(sql)?;
    Ok(NodedbStatement::Graph(GraphStmt::MatchQuery {
        body: body.trim().to_string(),
        temporal,
    }))
}

/// Remove the `AS OF SYSTEM TIME` / `AS OF VALID TIME` clauses of a graph
/// read. A valid-time range is refused: a graph read selects the edges valid
/// at one instant.
fn split_temporal(sql: &str) -> Result<(String, TemporalScope), SqlError> {
    let extracted = extract_bounded(sql, ExprBoundary::Token)
        .map_err(|error| SqlError::Parse { detail: error.0 })?;
    let Some(extracted) = extracted else {
        return Ok((sql.to_string(), TemporalScope::default()));
    };
    if let ValidTime::Range(lo, hi) = extracted.temporal.valid_time {
        return Err(SqlError::Parse {
            detail: format!(
                "FOR VALID_TIME FROM {lo} TO {hi} is not supported on graph reads; use \
                 AS OF VALID TIME <t>"
            ),
        });
    }
    Ok((extracted.sql, extracted.temporal))
}

/// Parse a statement known to start with `GRAPH `. Comments are blanked
/// first, then the temporal clauses split off. A trailing `EDGE WHERE`
/// predicate splits off next, so the clause text before it tokenizes alone.
fn parse_graph(sql: &str) -> Result<NodedbStatement, SqlError> {
    let blanked = tokenizer::blank_comments(sql);
    let (text, temporal) = split_temporal(blanked.trim())?;
    let trimmed = text.trim();
    let upper = trimmed.to_ascii_uppercase();
    let upper = upper.as_str();
    refuse_oversized_edge_write(upper, sql.len())?;
    if temporal.is_temporal() && is_graph_write(upper) {
        return Err(SqlError::Parse {
            detail: format!(
                "{} does not accept AS OF: a write applies at the current system time",
                graph_command(upper)
            ),
        });
    }
    let (head, predicate_text) = edge_predicate::split_edge_where(trimmed)?;
    let predicate = match predicate_text {
        Some(text) => edge_predicate::parse_edge_predicate(text)?,
        None => Vec::new(),
    };
    let toks = tokenizer::tokenize(head);

    if upper.starts_with("GRAPH TRAVERSE ") {
        return variants::parse_traverse(&toks, predicate, temporal);
    }
    if upper.starts_with("GRAPH PATH ") {
        return variants::parse_path(&toks, predicate, temporal);
    }
    if predicate_text.is_some() {
        return Err(SqlError::Parse {
            detail: format!(
                "{} does not accept EDGE WHERE: only GRAPH TRAVERSE and GRAPH PATH filter on \
                 edge properties",
                graph_command(upper)
            ),
        });
    }

    if upper.starts_with("GRAPH INSERT EDGE ") {
        edge_list::parse_insert_edge(&toks)
    } else if upper.starts_with("GRAPH DELETE EDGE ") {
        edge_list::parse_delete_edge(&toks)
    } else if upper.starts_with("GRAPH LABEL ") {
        variants::parse_set_labels(&toks, false)
    } else if upper.starts_with("GRAPH UNLABEL ") {
        variants::parse_set_labels(&toks, true)
    } else if upper.starts_with("GRAPH NEIGHBORS ") {
        variants::parse_neighbors(&toks, temporal)
    } else if upper.starts_with("GRAPH ALGO ") {
        variants::parse_algo(&toks, temporal)
    } else if upper.starts_with("GRAPH RAG FUSION ") {
        variants::parse_rag_fusion(&toks, temporal)
    } else {
        // Starts with `GRAPH ` but names no known command. Still graph DSL,
        // so report it here rather than letting the SQL parser guess.
        Err(SqlError::Parse {
            detail: "unrecognised GRAPH command".to_owned(),
        })
    }
}

/// Refuse a `GRAPH INSERT EDGE` or `GRAPH DELETE EDGE` statement whose text
/// is longer than [`MAX_EDGE_STATEMENT_SQL_BYTES`], before it is tokenized.
fn refuse_oversized_edge_write(upper: &str, sql_bytes: usize) -> Result<(), SqlError> {
    let command = graph_command(upper);
    let edge_list = command == "GRAPH INSERT EDGE" || command == "GRAPH DELETE EDGE";
    if !edge_list || sql_bytes <= MAX_EDGE_STATEMENT_SQL_BYTES {
        return Ok(());
    }
    Err(SqlError::Parse {
        detail: format!(
            "{command} text is {sql_bytes} bytes; the cap is {MAX_EDGE_STATEMENT_SQL_BYTES} \
             bytes per statement; split the batch into smaller statements"
        ),
    })
}

/// A graph statement that writes: edges or node labels.
fn is_graph_write(upper: &str) -> bool {
    [
        "GRAPH INSERT EDGE ",
        "GRAPH DELETE EDGE ",
        "GRAPH LABEL ",
        "GRAPH UNLABEL ",
    ]
    .iter()
    .any(|command| upper.starts_with(command))
}

/// The command words of a `GRAPH` statement, for an error message:
/// `GRAPH NEIGHBORS`, `GRAPH INSERT EDGE`, `GRAPH RAG FUSION`.
fn graph_command(upper: &str) -> String {
    const MULTI_WORD: [&str; 3] = ["GRAPH INSERT EDGE", "GRAPH DELETE EDGE", "GRAPH RAG FUSION"];
    if let Some(command) = MULTI_WORD.iter().find(|c| upper.starts_with(*c)) {
        return (*command).to_owned();
    }
    upper
        .split_whitespace()
        .take(2)
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ddl_ast::statement::{GraphDirection, GraphProperties};

    /// Parse a statement that must be both graph DSL and well-formed.
    fn parsed(sql: &str) -> NodedbStatement {
        try_parse(sql)
            .expect("input is graph DSL")
            .expect("statement is well-formed")
    }

    #[test]
    fn parse_graph_insert_edge_keyword_shaped_ids() {
        let stmt = parsed("GRAPH INSERT EDGE IN 'myedges' FROM 'TO' TO 'FROM' TYPE 'LABEL'");
        match stmt {
            NodedbStatement::Graph(GraphStmt::GraphInsertEdge { collection, edges }) => {
                assert_eq!(collection, "myedges");
                assert_eq!(edges.len(), 1);
                let edge = &edges[0];
                assert_eq!(edge.valid_from_ms, None);
                assert_eq!(edge.valid_until_ms, None);
                assert_eq!(edge.src, "TO");
                assert_eq!(edge.dst, "FROM");
                assert_eq!(edge.label, "LABEL");
                assert_eq!(edge.id, crate::ddl_ast::GraphEdgeId::Default);
                assert_eq!(edge.weight, None);
                assert_eq!(edge.properties, GraphProperties::None);
            }
            other => panic!("expected GraphInsertEdge, got {other:?}"),
        }
    }

    #[test]
    fn parse_graph_delete_edge_with_collection() {
        let stmt = parsed("GRAPH DELETE EDGE IN 'myedges' FROM 'a' TO 'b' TYPE 'l'");
        match stmt {
            NodedbStatement::Graph(GraphStmt::GraphDeleteEdge { collection, edges }) => {
                assert_eq!(collection, "myedges");
                assert_eq!(
                    edges,
                    vec![crate::ddl_ast::GraphEdgeKey {
                        src: "a".into(),
                        dst: "b".into(),
                        label: "l".into(),
                        edge_id: None,
                    }]
                );
            }
            other => panic!("expected GraphDeleteEdge, got {other:?}"),
        }
    }

    /// A missing required clause is a malformed graph statement, not a
    /// non-graph one. `None` here would send it to the SQL parser, which
    /// reports only that `GRAPH` is not SQL.
    #[test]
    fn parse_graph_insert_edge_missing_collection_names_the_clause() {
        let error = try_parse("GRAPH INSERT EDGE FROM 'a' TO 'b' TYPE 'l'")
            .expect("input is graph DSL")
            .expect_err("missing IN <collection> must not produce a statement");
        assert!(
            error.to_string().contains("IN <collection>"),
            "the error must name the missing clause: {error}"
        );
    }

    #[test]
    fn parse_graph_insert_edge_with_object_properties() {
        let stmt = parsed(
            "GRAPH INSERT EDGE IN 'edges' FROM 'a' TO 'b' TYPE 'l' PROPERTIES { note: '} DEPTH 999' }",
        );
        match stmt {
            NodedbStatement::Graph(GraphStmt::GraphInsertEdge { collection, edges }) => {
                assert_eq!(collection, "edges");
                match edges[0].properties.clone() {
                    GraphProperties::Object(s) => assert!(s.contains("} DEPTH 999")),
                    other => panic!("expected Object properties, got {other:?}"),
                }
            }
            other => panic!("expected GraphInsertEdge, got {other:?}"),
        }
    }

    #[test]
    fn parse_graph_traverse_keyword_substring_id() {
        let stmt =
            parsed("GRAPH TRAVERSE IN 'kw' FROM 'node_with_DEPTH_in_name' DEPTH 2 LABEL 'l'");
        match stmt {
            NodedbStatement::Graph(GraphStmt::GraphTraverse {
                collection,
                start,
                depth,
                ..
            }) => {
                assert_eq!(collection, "kw");
                assert_eq!(start, "node_with_DEPTH_in_name");
                assert_eq!(depth, 2);
            }
            other => panic!("expected GraphTraverse, got {other:?}"),
        }
    }

    #[test]
    fn parse_graph_path() {
        let stmt = parsed("GRAPH PATH IN 'docs' FROM 'a' TO 'b' MAX_DEPTH 5 LABEL 'l'");
        match stmt {
            NodedbStatement::Graph(GraphStmt::GraphPath {
                collection,
                src,
                dst,
                max_depth,
                edge_labels,
                edge_predicate,
                temporal,
            }) => {
                assert!(!temporal.is_temporal());
                assert!(edge_predicate.is_empty());
                assert_eq!(collection, "docs");
                assert_eq!(src, "a");
                assert_eq!(dst, "b");
                assert_eq!(max_depth, 5);
                assert_eq!(edge_labels, vec!["l".to_string()]);
            }
            other => panic!("expected GraphPath, got {other:?}"),
        }
    }

    fn labels_of(sql: &str) -> Vec<String> {
        match parsed(sql) {
            NodedbStatement::Graph(
                GraphStmt::GraphTraverse { edge_labels, .. }
                | GraphStmt::GraphNeighbors { edge_labels, .. }
                | GraphStmt::GraphPath { edge_labels, .. },
            ) => edge_labels,
            other => panic!("expected a graph walk statement, got {other:?}"),
        }
    }

    fn ab() -> Vec<String> {
        vec!["a".to_string(), "b".to_string()]
    }

    #[test]
    fn label_list_parses_on_every_walk_statement() {
        assert_eq!(
            labels_of("GRAPH TRAVERSE IN 'c' FROM 'x' DEPTH 2 LABEL 'a', 'b' DIRECTION out"),
            ab()
        );
        assert_eq!(
            labels_of("GRAPH NEIGHBORS IN 'c' OF 'x' LABEL 'a', 'b' DIRECTION both"),
            ab()
        );
        assert_eq!(
            labels_of("GRAPH PATH IN 'c' FROM 'x' TO 'y' MAX_DEPTH 3 LABEL 'a', 'b'"),
            ab()
        );
    }

    #[test]
    fn parenthesised_label_list_parses() {
        assert_eq!(
            labels_of("GRAPH TRAVERSE IN 'c' FROM 'x' LABEL ('a','b')"),
            ab()
        );
        assert_eq!(
            labels_of("GRAPH NEIGHBORS IN 'c' OF 'x' LABEL ('a', 'b')"),
            ab()
        );
        assert_eq!(
            labels_of("GRAPH PATH IN 'c' FROM 'x' TO 'y' LABEL ('a','b')"),
            ab()
        );
    }

    #[test]
    fn omitted_label_clause_is_an_empty_set() {
        assert!(labels_of("GRAPH TRAVERSE IN 'c' FROM 'x' DEPTH 2").is_empty());
        assert!(labels_of("GRAPH NEIGHBORS IN 'c' OF 'x'").is_empty());
        assert!(labels_of("GRAPH PATH IN 'c' FROM 'x' TO 'y'").is_empty());
    }

    #[test]
    fn label_clause_without_quoted_labels_is_refused() {
        for sql in [
            "GRAPH TRAVERSE IN 'c' FROM 'x' LABEL DIRECTION out",
            "GRAPH TRAVERSE IN 'c' FROM 'x' LABEL knows",
            "GRAPH NEIGHBORS IN 'c' OF 'x' LABEL",
            "GRAPH PATH IN 'c' FROM 'x' TO 'y' LABEL knows",
        ] {
            let error = try_parse(sql)
                .expect("graph DSL")
                .expect_err("a LABEL clause with no quoted label must be refused");
            assert!(
                error.to_string().contains("LABEL"),
                "the error must name the LABEL clause: {error}"
            );
        }
    }

    #[test]
    fn quoted_keyword_label_does_not_shadow_the_keyword() {
        let stmt = parsed("GRAPH TRAVERSE IN 'c' FROM 'x' LABEL 'DIRECTION', 'b' DIRECTION in");
        match stmt {
            NodedbStatement::Graph(GraphStmt::GraphTraverse {
                edge_labels,
                direction,
                ..
            }) => {
                assert_eq!(edge_labels, vec!["DIRECTION".to_string(), "b".to_string()]);
                assert_eq!(direction, GraphDirection::In);
            }
            other => panic!("expected GraphTraverse, got {other:?}"),
        }
    }

    #[test]
    fn parse_graph_labels_list() {
        let stmt = parsed("GRAPH LABEL 'alice' AS 'Person', 'User'");
        match stmt {
            NodedbStatement::Graph(GraphStmt::GraphSetLabels {
                node_id,
                labels,
                remove,
            }) => {
                assert_eq!(node_id, "alice");
                assert_eq!(labels, vec!["Person".to_string(), "User".to_string()]);
                assert!(!remove);
            }
            other => panic!("expected GraphSetLabels, got {other:?}"),
        }
    }

    #[test]
    fn parse_graph_algo_pagerank() {
        let stmt = parsed("GRAPH ALGO PAGERANK ON users ITERATIONS 5 DAMPING 0.85");
        match stmt {
            NodedbStatement::Graph(GraphStmt::GraphAlgo {
                algorithm,
                collection,
                damping,
                max_iterations,
                ..
            }) => {
                assert_eq!(algorithm, "PAGERANK");
                assert_eq!(collection, "users");
                assert_eq!(damping, Some(0.85));
                assert_eq!(max_iterations, Some(5));
            }
            other => panic!("expected GraphAlgo, got {other:?}"),
        }
    }

    #[test]
    fn parse_graph_algo_personalization() {
        let stmt = parsed(
            r#"GRAPH ALGO PAGERANK ON 'users' DAMPING 0.9 PERSONALIZATION {"alice": 1.0, "bob": 0.5}"#,
        );
        match stmt {
            NodedbStatement::Graph(GraphStmt::GraphAlgo {
                algorithm,
                collection,
                damping,
                personalization,
                ..
            }) => {
                assert_eq!(algorithm, "PAGERANK");
                assert_eq!(collection, "users");
                assert_eq!(damping, Some(0.9));
                let raw = personalization.expect("personalization object present");
                assert!(raw.contains("alice"));
                assert!(raw.contains("bob"));
                // Round-trips as a JSON node→weight map.
                let map: std::collections::HashMap<String, f64> = sonic_rs::from_str(&raw).unwrap();
                assert_eq!(map.get("alice"), Some(&1.0));
                assert_eq!(map.get("bob"), Some(&0.5));
            }
            other => panic!("expected GraphAlgo, got {other:?}"),
        }
    }

    #[test]
    fn parse_graph_algo_personalization_json_string_edges() {
        let cases = [
            (
                r#"GRAPH ALGO PAGERANK ON 'users' PERSONALIZATION {"a}b": 1.0}"#,
                "a}b",
                None,
            ),
            (
                r#"GRAPH ALGO PAGERANK ON 'users' PERSONALIZATION {"a{b": 1.0} ITERATIONS 5"#,
                "a{b",
                Some(5),
            ),
            (
                r#"GRAPH ALGO PAGERANK ON 'users' PERSONALIZATION {"o'neil": 1.0} ITERATIONS 5"#,
                "o'neil",
                Some(5),
            ),
            (
                r#"GRAPH ALGO PAGERANK ON 'users' PERSONALIZATION {"a\"b}": 1.0} ITERATIONS 5"#,
                r#"a"b}"#,
                Some(5),
            ),
            (
                r#"GRAPH ALGO PAGERANK ON 'users' PERSONALIZATION {"a\\": 1.0} ITERATIONS 5"#,
                r"a\",
                Some(5),
            ),
        ];
        for (sql, expected_key, expected_iterations) in cases {
            match parsed(sql) {
                NodedbStatement::Graph(GraphStmt::GraphAlgo {
                    personalization,
                    max_iterations,
                    ..
                }) => {
                    let raw = personalization.expect("personalization present");
                    let map: std::collections::HashMap<String, f64> =
                        sonic_rs::from_str(&raw).unwrap_or_else(|e| panic!("{sql}: {raw}: {e}"));
                    assert_eq!(map.get(expected_key), Some(&1.0), "{sql}");
                    assert_eq!(max_iterations, expected_iterations, "{sql}");
                }
                other => panic!("{sql}: expected GraphAlgo, got {other:?}"),
            }
        }
    }

    #[test]
    fn parse_graph_algo_personalization_nested_braces() {
        let sql = r#"GRAPH ALGO PAGERANK ON 'users' PERSONALIZATION {"nested": {"k": "v}x"}} ITERATIONS 3"#;
        match parsed(sql) {
            NodedbStatement::Graph(GraphStmt::GraphAlgo {
                personalization,
                max_iterations,
                ..
            }) => {
                assert_eq!(
                    personalization.as_deref(),
                    Some(r#"{"nested": {"k": "v}x"}}"#)
                );
                assert_eq!(max_iterations, Some(3));
            }
            other => panic!("expected GraphAlgo, got {other:?}"),
        }
    }

    #[test]
    fn parse_match_query_captures_raw() {
        let stmt = parsed("MATCH (x)-[:l]->(y) RETURN x, y");
        match stmt {
            NodedbStatement::Graph(GraphStmt::MatchQuery { body, .. }) => {
                assert!(body.starts_with("MATCH"));
            }
            other => panic!("expected MatchQuery, got {other:?}"),
        }
    }

    #[test]
    fn non_graph_returns_none() {
        assert!(try_parse("SELECT * FROM users").is_none());
        assert!(try_parse("CREATE COLLECTION users").is_none());
    }

    // ── GraphRagFusion parser tests ──────────────────────────────────────

    #[test]
    fn parse_rag_fusion_full_syntax() {
        let stmt = parsed(
            "GRAPH RAG FUSION ON entities \
             QUERY ARRAY[0.1, 0.2, 0.3] \
             VECTOR_TOP_K 50 \
             EXPANSION_DEPTH 2 \
             EDGE_LABEL 'related_to' \
             FINAL_TOP_K 10 \
             RRF_K (60.0, 35.0)",
        );
        match stmt {
            NodedbStatement::Graph(GraphStmt::GraphRagFusion {
                collection, params, ..
            }) => {
                assert_eq!(collection, "entities");
                let v = params.query_vector.expect("QUERY ARRAY parsed");
                assert_eq!(v.len(), 3);
                assert!((v[0] - 0.1f32).abs() < 1e-5);
                assert_eq!(params.vector_top_k, Some(50));
                assert_eq!(params.expansion_depth, Some(2));
                assert_eq!(params.edge_label.as_deref(), Some("related_to"));
                assert_eq!(params.final_top_k, Some(10));
                let (k1, k2) = params.rrf_k.unwrap();
                assert!((k1 - 60.0).abs() < 1e-10);
                assert!((k2 - 35.0).abs() < 1e-10);
            }
            other => panic!("expected GraphRagFusion, got {other:?}"),
        }
    }

    #[test]
    fn parse_rag_fusion_minimal_defaults_to_none() {
        let stmt = parsed("GRAPH RAG FUSION ON mycol QUERY ARRAY[1.0, 0.0]");
        match stmt {
            NodedbStatement::Graph(GraphStmt::GraphRagFusion {
                collection, params, ..
            }) => {
                assert_eq!(collection, "mycol");
                assert!(params.query_vector.is_some());
                assert_eq!(params.vector_top_k, None);
                assert_eq!(params.expansion_depth, None);
                assert_eq!(params.edge_label, None);
                assert_eq!(params.final_top_k, None);
                assert_eq!(params.rrf_k, None);
                assert_eq!(params.vector_field, None);
                assert_eq!(params.direction, None);
                assert_eq!(params.max_visited, None);
            }
            other => panic!("expected GraphRagFusion, got {other:?}"),
        }
    }

    #[test]
    fn parse_rag_fusion_direction_and_max_visited() {
        let stmt =
            parsed("GRAPH RAG FUSION ON col QUERY ARRAY[0.5] DIRECTION both MAX_VISITED 500");
        match stmt {
            NodedbStatement::Graph(GraphStmt::GraphRagFusion { params, .. }) => {
                assert_eq!(params.direction, Some(GraphDirection::Both));
                assert_eq!(params.max_visited, Some(500));
            }
            other => panic!("expected GraphRagFusion, got {other:?}"),
        }
    }

    #[test]
    fn parse_rag_fusion_vector_field_is_captured() {
        let stmt = parsed("GRAPH RAG FUSION ON col QUERY ARRAY[0.5] VECTOR_FIELD 'embedding'");
        match stmt {
            NodedbStatement::Graph(GraphStmt::GraphRagFusion { params, .. }) => {
                assert_eq!(params.vector_field.as_deref(), Some("embedding"));
            }
            other => panic!("expected GraphRagFusion, got {other:?}"),
        }
    }

    #[test]
    fn parse_rag_fusion_rrf_k_both_values_captured() {
        let stmt = parsed("GRAPH RAG FUSION ON col QUERY ARRAY[0.5] RRF_K (1.0, 99.5)");
        match stmt {
            NodedbStatement::Graph(GraphStmt::GraphRagFusion { params, .. }) => {
                let (k1, k2) = params.rrf_k.expect("RRF_K must be parsed");
                assert!((k1 - 1.0).abs() < 1e-10, "vector_k must be 1.0, got {k1}");
                assert!((k2 - 99.5).abs() < 1e-10, "graph_k must be 99.5, got {k2}");
            }
            other => panic!("expected GraphRagFusion, got {other:?}"),
        }
    }

    #[test]
    fn parse_rag_fusion_missing_collection_names_the_clause() {
        let error = try_parse("GRAPH RAG FUSION QUERY ARRAY[0.1] VECTOR_TOP_K 5")
            .expect("input is graph DSL")
            .expect_err("missing ON <collection> must not produce a statement");
        assert!(
            error.to_string().contains("ON <collection>"),
            "the error must name the missing clause: {error}"
        );
    }

    /// The two states `try_parse` must never confuse.
    #[test]
    fn malformed_graph_is_distinguishable_from_non_graph() {
        assert!(
            try_parse("SELECT * FROM users").is_none(),
            "non-graph input must stay None so other families get a turn"
        );
        assert!(
            matches!(try_parse("GRAPH TRAVERSE FROM 'b'"), Some(Err(_))),
            "malformed graph input must report its own error"
        );
    }

    /// An unrecognised direction is refused; an omitted one still defaults.
    #[test]
    fn direction_vocabulary_is_closed() {
        for word in ["IN", "OUT", "BOTH", "both"] {
            let sql = format!("GRAPH TRAVERSE IN 'c' FROM 'a' DIRECTION {word}");
            assert!(
                try_parse(&sql).expect("graph DSL").is_ok(),
                "'{word}' is documented vocabulary and must parse"
            );
        }
        for word in ["INBOUND", "BANANA"] {
            let sql = format!("GRAPH TRAVERSE IN 'c' FROM 'a' DIRECTION {word}");
            let error = try_parse(&sql)
                .expect("graph DSL")
                .expect_err("'{word}' is outside the vocabulary");
            assert!(
                error.to_string().contains(word),
                "the error must name the offending value: {error}"
            );
        }
        assert!(
            try_parse("GRAPH TRAVERSE IN 'c' FROM 'a'")
                .expect("graph DSL")
                .is_ok(),
            "an omitted DIRECTION must keep defaulting"
        );
    }

    // ── Unconsumed and misplaced tokens ───────────────────────────────────

    fn parse_error(sql: &str) -> String {
        try_parse(sql)
            .expect("input is graph DSL")
            .expect_err("statement must be refused")
            .to_string()
    }

    #[test]
    fn misspelled_clause_keyword_is_named() {
        let error = parse_error("GRAPH TRAVERSE FROM 1 DEPTS 3 IN g");
        assert!(
            error.contains("unexpected token 'DEPTS' in GRAPH TRAVERSE"),
            "{error}"
        );
        let error = parse_error("GRAPH NEIGHBORS OF 1 LABELS 'follows' IN g");
        assert!(
            error.contains("unexpected token 'LABELS' in GRAPH NEIGHBORS"),
            "{error}"
        );
    }

    #[test]
    fn stray_tokens_are_refused() {
        for (sql, token) in [
            ("GRAPH TRAVERSE FROM 1 SIDEWAYS IN g", "SIDEWAYS"),
            ("GRAPH TRAVERSE FROM 1 BANANA PHONE IN g", "BANANA"),
            ("GRAPH INSERT EDGE IN 'e' FROM 'a' TO 'b' TYP 'x'", "TYP"),
            (
                "GRAPH DELETE EDGE IN 'e' FROM 'a' TO 'b' TYPE 'x' EXTRA",
                "EXTRA",
            ),
            ("GRAPH PATH IN 'g' FROM 'a' TO 'b' MAXDEPTH 3", "MAXDEPTH"),
            ("GRAPH LABEL 'a' AS 'P' EXTRA", "EXTRA"),
            ("GRAPH ALGO PAGERANK ON g ITERATION 5", "ITERATION"),
            (
                "GRAPH RAG FUSION ON e QUERY ARRAY[0.1] VECTOR_TOPK 5",
                "VECTOR_TOPK",
            ),
            ("GRAPH TRAVERSE IN 'g' FROM 'a' ]", "]"),
        ] {
            let error = parse_error(sql);
            assert!(
                error.contains(&format!("unexpected token '{token}'")),
                "{sql}: {error}"
            );
        }
    }

    #[test]
    fn stray_string_at_clause_position_is_refused() {
        let error = parse_error("GRAPH TRAVERSE IN 'g' FROM 'a' 'b'");
        assert!(error.contains("unexpected string 'b'"), "{error}");
    }

    #[test]
    fn repeated_clause_is_refused() {
        let error = parse_error("GRAPH TRAVERSE IN 'g' FROM 'a' DEPTH 1 DEPTH 3");
        assert!(
            error.contains("DEPTH given more than once in GRAPH TRAVERSE"),
            "{error}"
        );
    }

    #[test]
    fn direction_value_in_does_not_shadow_in_clause() {
        match parsed("GRAPH TRAVERSE FROM 'b' DIRECTION in IN 'g'") {
            NodedbStatement::Graph(GraphStmt::GraphTraverse {
                collection,
                start,
                direction,
                ..
            }) => {
                assert_eq!(collection, "g");
                assert_eq!(start, "b");
                assert_eq!(direction, GraphDirection::In);
            }
            other => panic!("expected GraphTraverse, got {other:?}"),
        }
    }

    #[test]
    fn non_numeric_clause_values_are_refused() {
        let error = parse_error("GRAPH ALGO PAGERANK ON g DAMPING abc");
        assert!(error.contains("DAMPING must be a number"), "{error}");
        let error = parse_error("GRAPH TRAVERSE IN 'g' FROM 'a' DEPTH '3'");
        assert!(
            error.contains("DEPTH must be a non-negative integer"),
            "{error}"
        );
        let error = parse_error("GRAPH RAG FUSION ON e QUERY ARRAY[0.1, x]");
        assert!(error.contains("'x'"), "{error}");
    }

    #[test]
    fn comments_are_not_tokens() {
        match parsed("GRAPH TRAVERSE IN 'g' /* note */ FROM 'a' -- trailing note") {
            NodedbStatement::Graph(GraphStmt::GraphTraverse {
                collection, start, ..
            }) => {
                assert_eq!(collection, "g");
                assert_eq!(start, "a");
            }
            other => panic!("expected GraphTraverse, got {other:?}"),
        }
    }

    #[test]
    fn quoted_identifier_is_a_value() {
        match parsed(r#"GRAPH NEIGHBORS IN "My Graph" OF 'a'"#) {
            NodedbStatement::Graph(GraphStmt::GraphNeighbors { collection, .. }) => {
                assert_eq!(collection, "My Graph");
            }
            other => panic!("expected GraphNeighbors, got {other:?}"),
        }
    }

    #[test]
    fn rag_fusion_bm25_field_is_the_on_after_bm25() {
        let params_of = |sql: &str| match parsed(sql) {
            NodedbStatement::Graph(GraphStmt::GraphRagFusion {
                collection, params, ..
            }) => {
                assert_eq!(collection, "entities");
                params
            }
            other => panic!("expected GraphRagFusion, got {other:?}"),
        };
        let params = params_of(
            "GRAPH RAG FUSION ON entities QUERY ARRAY[0.1] BM25 'q' ON 'body' \
             RRF_K (1.0, 2.0, 3.0)",
        );
        assert_eq!(params.bm25_query.as_deref(), Some("q"));
        assert_eq!(params.bm25_field.as_deref(), Some("body"));
        assert_eq!(params.rrf_k_triple, Some((1.0, 2.0, 3.0)));
        let params = params_of("GRAPH RAG FUSION ON entities QUERY ARRAY[0.1]");
        assert_eq!(params.bm25_field, None);
    }

    // ── Temporal clauses ─────────────────────────────────────────────────

    fn temporal_of(sql: &str) -> TemporalScope {
        match parsed(sql) {
            NodedbStatement::Graph(
                GraphStmt::GraphTraverse { temporal, .. }
                | GraphStmt::GraphNeighbors { temporal, .. }
                | GraphStmt::GraphPath { temporal, .. }
                | GraphStmt::GraphAlgo { temporal, .. }
                | GraphStmt::GraphRagFusion { temporal, .. }
                | GraphStmt::MatchQuery { temporal, .. },
            ) => temporal,
            other => panic!("expected a graph read, got {other:?}"),
        }
    }

    #[test]
    fn every_graph_read_accepts_as_of() {
        use nodedb_types::SystemTimeScope;
        for sql in [
            "GRAPH TRAVERSE FROM 'x' IN coll DEPTH 2 AS OF SYSTEM TIME 1700",
            "GRAPH TRAVERSE IN coll FROM 'x' AS OF SYSTEM TIME 1700 DEPTH 2",
            "GRAPH NEIGHBORS IN coll OF 'x' AS OF SYSTEM TIME 1700",
            "GRAPH PATH IN coll FROM 'a' TO 'b' AS OF SYSTEM TIME 1700 MAX_DEPTH 3",
            "GRAPH ALGO PAGERANK ON coll AS OF SYSTEM TIME 1700 ITERATIONS 5",
            "GRAPH RAG FUSION ON coll QUERY ARRAY[0.1] AS OF SYSTEM TIME 1700",
            "MATCH (a)-[:l]->(b) IN coll AS OF SYSTEM TIME 1700 RETURN a, b",
        ] {
            assert_eq!(
                temporal_of(sql).system_time,
                SystemTimeScope::AsOf(1700),
                "{sql}"
            );
        }
    }

    #[test]
    fn traverse_with_as_of_keeps_its_other_clauses() {
        match parsed(
            "GRAPH TRAVERSE IN 'g' FROM 'a' AS OF SYSTEM TIME 5 AS OF VALID TIME 9 DEPTH 3 \
             EDGE WHERE w > 1",
        ) {
            NodedbStatement::Graph(GraphStmt::GraphTraverse {
                depth,
                edge_predicate,
                temporal,
                ..
            }) => {
                assert_eq!(depth, 3);
                assert_eq!(edge_predicate.len(), 1);
                assert_eq!(temporal.valid_time, ValidTime::At(9));
            }
            other => panic!("expected GraphTraverse, got {other:?}"),
        }
    }

    #[test]
    fn match_body_loses_its_as_of_text() {
        match parsed("MATCH (a)-[:l]->(b) AS OF SYSTEM TIME 5 WHERE a.x = 1 RETURN a AS n") {
            NodedbStatement::Graph(GraphStmt::MatchQuery { body, temporal }) => {
                assert_eq!(body, "MATCH (a)-[:l]->(b) WHERE a.x = 1 RETURN a AS n");
                assert!(temporal.is_temporal());
            }
            other => panic!("expected MatchQuery, got {other:?}"),
        }
    }

    #[test]
    fn as_of_on_a_graph_write_is_refused() {
        for (sql, command) in [
            (
                "GRAPH INSERT EDGE IN 'e' FROM 'a' TO 'b' TYPE 'l' AS OF SYSTEM TIME 5",
                "GRAPH INSERT EDGE",
            ),
            (
                "GRAPH DELETE EDGE IN 'e' FROM 'a' TO 'b' TYPE 'l' AS OF SYSTEM TIME 5",
                "GRAPH DELETE EDGE",
            ),
            ("GRAPH LABEL 'a' AS 'P' AS OF VALID TIME 5", "GRAPH LABEL"),
        ] {
            let error = parse_error(sql);
            assert!(
                error.contains(command) && error.contains("AS OF"),
                "{sql}: {error}"
            );
        }
    }

    #[test]
    fn valid_time_range_is_refused_on_graph_reads() {
        let error = parse_error("GRAPH NEIGHBORS IN 'g' OF 'a' FOR VALID_TIME FROM 1 TO 5");
        assert!(error.contains("AS OF VALID TIME"), "{error}");
    }

    #[test]
    fn insert_edge_valid_time_interval_parses() {
        match parsed(
            "GRAPH INSERT EDGE IN 'e' FROM 'a' TO 'b' TYPE 'l' \
             VALID_TIME '2024-01-01T00:00:00Z' UNTIL 1704153600000",
        ) {
            NodedbStatement::Graph(GraphStmt::GraphInsertEdge { edges, .. }) => {
                assert_eq!(edges[0].valid_from_ms, Some(1_704_067_200_000));
                assert_eq!(edges[0].valid_until_ms, Some(1_704_153_600_000));
            }
            other => panic!("expected GraphInsertEdge, got {other:?}"),
        }
    }

    #[test]
    fn insert_edge_empty_or_unanchored_interval_is_refused() {
        let error =
            parse_error("GRAPH INSERT EDGE IN 'e' FROM 'a' TO 'b' TYPE 'l' VALID_TIME 5 UNTIL 5");
        assert!(error.contains("UNTIL must be after VALID_TIME"), "{error}");
        let error = parse_error("GRAPH INSERT EDGE IN 'e' FROM 'a' TO 'b' TYPE 'l' UNTIL 5");
        assert!(error.contains("UNTIL needs VALID_TIME"), "{error}");
        let error =
            parse_error("GRAPH INSERT EDGE IN 'e' FROM 'a' TO 'b' TYPE 'l' VALID_TIME 'soon'");
        assert!(error.contains("VALID_TIME"), "{error}");
    }

    /// The edge clause takes the value forms of a `_ts_valid_from` column.
    /// These are BIGINT ms, a TIMESTAMP literal and an ISO-8601 string. A
    /// word such as `NOW` is no time and is refused.
    #[test]
    fn insert_edge_valid_time_takes_the_shared_value_forms() {
        match parsed(
            "GRAPH INSERT EDGE IN 'e' FROM 'a' TO 'b' TYPE 'l' \
             VALID_TIME -5 UNTIL TIMESTAMP '2024-01-01T00:00:00Z'",
        ) {
            NodedbStatement::Graph(GraphStmt::GraphInsertEdge { edges, .. }) => {
                assert_eq!(edges[0].valid_from_ms, Some(-5));
                assert_eq!(edges[0].valid_until_ms, Some(1_704_067_200_000));
            }
            other => panic!("expected GraphInsertEdge, got {other:?}"),
        }
        for value in ["NOW", "1.5", "NULL"] {
            let error = parse_error(&format!(
                "GRAPH INSERT EDGE IN 'e' FROM 'a' TO 'b' TYPE 'l' VALID_TIME {value}"
            ));
            assert!(
                error.contains("VALID_TIME takes a time") && error.contains("on 'e'"),
                "{value}: {error}"
            );
        }
    }

    #[test]
    fn insert_edge_takes_several_edges_in_one_statement() {
        match parsed(
            "GRAPH INSERT EDGE IN 'e' \
             FROM 'a' TO 'b' TYPE 'l1' PROPERTIES { w: 1 } \
             FROM 'c' TO 'd' TYPE 'l2' VALID_TIME 5 UNTIL 9, \
             TYPE 'l3' TO 'f' FROM 'e'",
        ) {
            NodedbStatement::Graph(GraphStmt::GraphInsertEdge { collection, edges }) => {
                assert_eq!(collection, "e");
                assert_eq!(edges.len(), 3);
                assert_eq!((edges[0].src.as_str(), edges[0].dst.as_str()), ("a", "b"));
                assert!(matches!(edges[0].properties, GraphProperties::Object(_)));
                assert_eq!(edges[1].label, "l2");
                assert_eq!(edges[1].valid_from_ms, Some(5));
                assert_eq!(edges[1].valid_until_ms, Some(9));
                assert_eq!(edges[1].properties, GraphProperties::None);
                assert_eq!(edges[2].label, "l3");
                assert_eq!((edges[2].src.as_str(), edges[2].dst.as_str()), ("e", "f"));
            }
            other => panic!("expected GraphInsertEdge, got {other:?}"),
        }
    }

    #[test]
    fn insert_edge_refuses_an_incomplete_later_edge() {
        let error =
            parse_error("GRAPH INSERT EDGE IN 'e' FROM 'a' TO 'b' TYPE 'l' FROM 'c' TYPE 'l'");
        assert!(error.contains("requires TO <node>"), "{error}");
        let error = parse_error("GRAPH INSERT EDGE IN 'e' FROM 'a' TO 'b' TYPE 'l' TYPE 'm'");
        assert!(error.contains("requires FROM <node>"), "{error}");
        let error = parse_error(
            "GRAPH INSERT EDGE IN 'e' FROM 'a' TO 'b' TYPE 'l' FROM 'c' TO 'd' TYPE 'l' \
             VALID_TIME 5 UNTIL 5",
        );
        assert!(error.contains("UNTIL must be after VALID_TIME"), "{error}");
    }

    #[test]
    fn delete_edge_takes_several_edges_in_one_statement() {
        match parsed(
            "GRAPH DELETE EDGE IN 'e' FROM 'a' TO 'b' TYPE 'l1', \
             FROM 'c' TO 'd' TYPE 'l2' TYPE 'l3' TO 'f' FROM 'e'",
        ) {
            NodedbStatement::Graph(GraphStmt::GraphDeleteEdge { collection, edges }) => {
                assert_eq!(collection, "e");
                let got: Vec<(&str, &str, &str)> = edges
                    .iter()
                    .map(|e| (e.src.as_str(), e.dst.as_str(), e.label.as_str()))
                    .collect();
                assert_eq!(
                    got,
                    vec![("a", "b", "l1"), ("c", "d", "l2"), ("e", "f", "l3")]
                );
            }
            other => panic!("expected GraphDeleteEdge, got {other:?}"),
        }
    }

    #[test]
    fn delete_edge_refuses_an_incomplete_edge() {
        let error =
            parse_error("GRAPH DELETE EDGE IN 'e' FROM 'a' TO 'b' TYPE 'l' FROM 'c' TYPE 'l'");
        assert!(
            error.contains("GRAPH DELETE EDGE requires TO <node>"),
            "{error}"
        );
        let error = parse_error("GRAPH DELETE EDGE IN 'e' FROM 'a' TO 'b' TYPE 'l' TYPE 'm'");
        assert!(error.contains("requires FROM <node>"), "{error}");
        let error = parse_error("GRAPH DELETE EDGE IN 'e' FROM 'a' TO 'b'");
        assert!(error.contains("requires TYPE <label>"), "{error}");
    }

    #[test]
    fn delete_edge_refuses_insert_only_clauses() {
        let error =
            parse_error("GRAPH DELETE EDGE IN 'e' FROM 'a' TO 'b' TYPE 'l' PROPERTIES { w: 1 }");
        assert!(
            error.contains("unexpected token 'PROPERTIES' in GRAPH DELETE EDGE"),
            "{error}"
        );
    }

    #[test]
    fn an_edge_statement_over_the_text_cap_is_refused() {
        for command in ["GRAPH INSERT EDGE", "GRAPH DELETE EDGE"] {
            let padding = " ".repeat(MAX_EDGE_STATEMENT_SQL_BYTES);
            let sql = format!("{command} IN 'e' {padding}FROM 'a' TO 'b' TYPE 'l'");
            let error = parse_error(&sql);
            assert!(error.contains(command), "{error}");
            assert!(
                error.contains(&format!("cap is {MAX_EDGE_STATEMENT_SQL_BYTES} bytes")),
                "{error}"
            );
            assert!(error.contains("split the batch"), "{error}");
        }
    }

    #[test]
    fn an_edge_statement_at_the_text_cap_parses() {
        let head = "GRAPH INSERT EDGE IN 'e' ";
        let tail = "FROM 'a' TO 'b' TYPE 'l'";
        let padding = " ".repeat(MAX_EDGE_STATEMENT_SQL_BYTES - head.len() - tail.len());
        let sql = format!("{head}{padding}{tail}");
        assert_eq!(sql.len(), MAX_EDGE_STATEMENT_SQL_BYTES);
        assert!(matches!(
            parsed(&sql),
            NodedbStatement::Graph(GraphStmt::GraphInsertEdge { .. })
        ));
    }

    #[test]
    fn parse_graph_insert_edge_id_and_weight_variants() {
        use crate::ddl_ast::GraphEdgeId;

        match parsed(
            "GRAPH INSERT EDGE IN 'orders' \
             FROM 'a' TO 'b' TYPE 'BUYS' ID 'p-1' WEIGHT 2.5 PROPERTIES { price: 10 } \
             FROM 'a' TO 'b' TYPE 'BUYS' ID AUTO \
             FROM 'a' TO 'b' TYPE 'BUYS' ID 'auto'",
        ) {
            NodedbStatement::Graph(GraphStmt::GraphInsertEdge { collection, edges }) => {
                assert_eq!(collection, "orders");
                assert_eq!(edges.len(), 3);
                assert_eq!(edges[0].id, GraphEdgeId::Explicit("p-1".into()));
                assert_eq!(edges[0].weight, Some(2.5));
                assert!(matches!(edges[0].properties, GraphProperties::Object(_)));
                assert_eq!(edges[1].id, GraphEdgeId::Auto);
                assert_eq!(edges[1].weight, None);
                assert_eq!(edges[2].id, GraphEdgeId::Explicit("auto".into()));
            }
            other => panic!("expected GraphInsertEdge, got {other:?}"),
        }
    }

    #[test]
    fn parse_graph_delete_edge_with_id_and_multi() {
        match parsed(
            "GRAPH DELETE EDGE IN 'orders' \
             FROM 'a' TO 'b' TYPE 'BUYS' ID 'p-1' \
             FROM 'a' TO 'b' TYPE 'BUYS' ID 'p-2'",
        ) {
            NodedbStatement::Graph(GraphStmt::GraphDeleteEdge { collection, edges }) => {
                assert_eq!(collection, "orders");
                assert_eq!(edges.len(), 2);
                assert_eq!(edges[0].edge_id.as_deref(), Some("p-1"));
                assert_eq!(edges[1].edge_id.as_deref(), Some("p-2"));
            }
            other => panic!("expected GraphDeleteEdge, got {other:?}"),
        }
    }

    #[test]
    fn a_delete_of_a_generated_edge_id_is_refused() {
        let sql = "GRAPH DELETE EDGE IN 'orders' FROM 'a' TO 'b' TYPE 'BUYS' ID AUTO";
        let error = try_parse(sql)
            .expect("a graph statement")
            .expect_err("AUTO names no stored edge");
        assert!(
            error.to_string().contains("ID AUTO names no edge"),
            "{error}"
        );
        match parsed("GRAPH DELETE EDGE IN 'orders' FROM 'a' TO 'b' TYPE 'BUYS' ID 'auto'") {
            NodedbStatement::Graph(GraphStmt::GraphDeleteEdge { edges, .. }) => {
                assert_eq!(edges[0].edge_id.as_deref(), Some("auto"));
            }
            other => panic!("expected GraphDeleteEdge, got {other:?}"),
        }
    }
}
