//! Clause- and chain-level MATCH execution.

use crate::engine::graph::csr::{CsrIndex, GraphOverlayDelta};
use crate::engine::graph::pattern::ast::{MatchClause, PatternChain};
use crate::engine::graph::pattern::executor::continuation;
use crate::engine::graph::pattern::executor::row::keep_earlier_unnamed;
use crate::engine::graph::pattern::executor::types::{BindingRow, ExecutionState};

/// Execute a single MATCH clause.
pub(in crate::engine::graph::pattern::executor) fn execute_clause(
    clause: &MatchClause,
    csr: &CsrIndex,
    input_rows: &[BindingRow],
    state: &mut ExecutionState,
    frontier_bitmap: Option<&nodedb_types::SurrogateBitmap>,
    overlay: Option<&GraphOverlayDelta>,
) -> Result<Vec<BindingRow>, crate::Error> {
    let mut result_rows = input_rows.to_vec();

    for chain in &clause.patterns {
        let mut next_rows = Vec::new();
        for row in &result_rows {
            next_rows.extend(execute_chain(
                chain,
                csr,
                row,
                state,
                frontier_bitmap,
                overlay,
            )?);
        }
        result_rows = next_rows;
    }

    Ok(result_rows)
}

/// Execute a single pattern chain against a binding row.
///
/// Thin wrapper over [`continuation::run_chain_from`] that starts at triple 0
/// with the single supplied input row — the from-scratch execution path.
fn execute_chain(
    chain: &PatternChain,
    csr: &CsrIndex,
    input_row: &BindingRow,
    state: &mut ExecutionState,
    frontier_bitmap: Option<&nodedb_types::SurrogateBitmap>,
    overlay: Option<&GraphOverlayDelta>,
) -> Result<Vec<BindingRow>, crate::Error> {
    let mut rows = continuation::run_chain_from(
        chain,
        0,
        vec![input_row.clone()],
        csr,
        state,
        frontier_bitmap,
        overlay,
    )?;
    for row in &mut rows {
        keep_earlier_unnamed(input_row, row);
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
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
}
