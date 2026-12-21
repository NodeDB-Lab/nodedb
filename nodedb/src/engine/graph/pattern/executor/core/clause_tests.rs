use nodedb_types::Value;

use super::super::triple::tests::make_csr;
use super::*;
use crate::engine::graph::pattern::compiler::parse;
use crate::engine::graph::pattern::executor::expansion::VarLenCaps;
use crate::engine::graph::pattern::executor::row::{Unnamed, bind_text, bind_unnamed};

#[test]
fn a_clause_keeps_the_unnamed_binding_its_input_row_held() {
    let (csr, _store, _dir) = make_csr(&[("a", "k", "x"), ("a", "k", "y")]);
    let query = parse("MATCH (a)-[:k]->()").expect("parse MATCH");
    let mut input = BindingRow::new();
    bind_text(&mut input, "a", "a");
    bind_unnamed(&mut input, 0, Unnamed::Destination, "earlier");
    let key = input
        .keys()
        .find(|k| k.as_str() != "a")
        .expect("unnamed key")
        .clone();

    let mut state = ExecutionState::new(None, VarLenCaps::default());
    let rows = execute_clause(
        &query.clauses[0],
        &csr,
        std::slice::from_ref(&input),
        &mut state,
        None,
        None,
    )
    .expect("execute clause");

    assert_eq!(rows.len(), 2);
    let mut later: Vec<String> = Vec::new();
    for row in &rows {
        assert_eq!(row.get(&key), Some(&Value::String("earlier".into())));
        match row.get(&format!("{key}:1")) {
            Some(Value::String(text)) => later.push(text.clone()),
            other => panic!("later binding missing: {other:?}"),
        }
    }
    later.sort();
    assert_eq!(later, vec!["x".to_string(), "y".to_string()]);
}
