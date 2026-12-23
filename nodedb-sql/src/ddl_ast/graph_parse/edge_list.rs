// SPDX-License-Identifier: Apache-2.0

//! The edge-list statements: `GRAPH INSERT EDGE` and `GRAPH DELETE EDGE`.
//!
//! Both take one or more edges after `IN <collection>`. An edge is a run of
//! clauses. A clause the current edge already has starts the next edge, so
//! `FROM 'a' TO 'b' TYPE 'l' FROM 'c' TO 'd' TYPE 'l'` names two edges. An
//! edge missing a required clause refuses the whole statement.

use super::{
    super::graph_types::{GraphEdgeId, GraphEdgeKey, GraphEdgeSpec, GraphProperties},
    super::statement::{GraphStmt, NodedbStatement},
    cursor::{Cursor, missing_clause, set_once},
    tokenizer::Tok,
};
use crate::error::SqlError;
use crate::valid_time::{ClauseBound, ValidTimeClause};

const INSERT: &str = "GRAPH INSERT EDGE";
const DELETE: &str = "GRAPH DELETE EDGE";

/// Parse `GRAPH INSERT EDGE IN <c> FROM <a> TO <b> TYPE <l> [ID <key>|AUTO]
/// [WEIGHT <w>] [PROPERTIES ...] [VALID_TIME <from> [UNTIL <until>]]`, followed
/// by any number of further edges.
pub(super) fn parse_insert_edge(toks: &[Tok<'_>]) -> Result<NodedbStatement, SqlError> {
    let mut c = Cursor::new(toks, INSERT, 3);
    let mut collection = None;
    let mut drafts = Vec::new();
    let mut draft = EdgeDraft::default();
    while let Some(clause) = c.next_clause()? {
        match clause.as_str() {
            "IN" => set_once(&mut collection, c.value("IN")?, "IN", INSERT)?,
            "FROM" | "TO" | "TYPE" | "ID" | "WEIGHT" | "PROPERTIES" | "VALID_TIME" | "UNTIL" => {
                if draft.has(&clause) {
                    drafts.push(std::mem::take(&mut draft));
                }
                draft.read(&clause, &mut c)?;
            }
            _ => return Err(c.unknown_clause()),
        }
    }
    drafts.push(draft);
    let collection = collection.ok_or_else(|| missing_clause(INSERT, "IN <collection>"))?;
    // A valid-time refusal names the collection, so each edge finishes
    // once the whole statement is read.
    let edges = drafts
        .into_iter()
        .map(|draft| draft.finish(&collection))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(NodedbStatement::Graph(GraphStmt::GraphInsertEdge {
        collection,
        edges,
    }))
}

/// Parse `GRAPH DELETE EDGE IN <c> FROM <a> TO <b> TYPE <l> [ID <key>]`,
/// followed by any number of further edges.
pub(super) fn parse_delete_edge(toks: &[Tok<'_>]) -> Result<NodedbStatement, SqlError> {
    let mut c = Cursor::new(toks, DELETE, 3);
    let mut collection = None;
    let mut edges = Vec::new();
    let mut draft = KeyDraft::default();
    while let Some(clause) = c.next_clause()? {
        match clause.as_str() {
            "IN" => set_once(&mut collection, c.value("IN")?, "IN", DELETE)?,
            "FROM" | "TO" | "TYPE" | "ID" => {
                if draft.has(&clause) {
                    edges.push(std::mem::take(&mut draft).finish()?);
                }
                draft.read(&clause, &mut c)?;
            }
            _ => return Err(c.unknown_clause()),
        }
    }
    edges.push(draft.finish()?);
    Ok(NodedbStatement::Graph(GraphStmt::GraphDeleteEdge {
        collection: collection.ok_or_else(|| missing_clause(DELETE, "IN <collection>"))?,
        edges,
    }))
}

/// The clauses of one `GRAPH INSERT EDGE` edge, read so far.
#[derive(Default)]
struct EdgeDraft {
    src: Option<String>,
    dst: Option<String>,
    label: Option<String>,
    id: Option<GraphEdgeId>,
    weight: Option<f64>,
    properties: Option<GraphProperties>,
    valid_time: ValidTimeClause,
}

impl EdgeDraft {
    /// Whether the edge already has the clause `keyword`.
    fn has(&self, keyword: &str) -> bool {
        if let Some(bound) = ClauseBound::of(keyword) {
            return self.valid_time.has(bound);
        }
        match keyword {
            "FROM" => self.src.is_some(),
            "TO" => self.dst.is_some(),
            "TYPE" => self.label.is_some(),
            "ID" => self.id.is_some(),
            "WEIGHT" => self.weight.is_some(),
            "PROPERTIES" => self.properties.is_some(),
            _ => false,
        }
    }

    /// Read the value of the clause `keyword` off `c`.
    fn read(&mut self, keyword: &str, c: &mut Cursor<'_, '_>) -> Result<(), SqlError> {
        if let Some(bound) = ClauseBound::of(keyword) {
            let value = c.valid_time_value(bound.keyword())?;
            self.valid_time.set(bound, value);
            return Ok(());
        }
        match keyword {
            "FROM" => self.src = Some(c.value("FROM")?),
            "TO" => self.dst = Some(c.value("TO")?),
            "TYPE" => self.label = Some(c.value("TYPE")?),
            "ID" => self.id = Some(c.edge_id_spec()?),
            "WEIGHT" => self.weight = Some(c.f64("WEIGHT")?),
            "PROPERTIES" => self.properties = Some(c.properties()?),
            _ => return Err(c.unknown_clause()),
        }
        Ok(())
    }

    /// The edge, its valid time resolved for a write to `collection`.
    fn finish(self, collection: &str) -> Result<GraphEdgeSpec, SqlError> {
        let valid = self.valid_time.resolve(INSERT, collection)?;
        Ok(GraphEdgeSpec {
            src: self
                .src
                .ok_or_else(|| missing_clause(INSERT, "FROM <node>"))?,
            dst: self
                .dst
                .ok_or_else(|| missing_clause(INSERT, "TO <node>"))?,
            label: self
                .label
                .ok_or_else(|| missing_clause(INSERT, "TYPE <label>"))?,
            id: self.id.unwrap_or(GraphEdgeId::Default),
            weight: self.weight,
            properties: self.properties.unwrap_or(GraphProperties::None),
            valid_from_ms: valid.map(|interval| interval.from_ms),
            valid_until_ms: valid.and_then(|interval| interval.until_ms),
        })
    }
}

/// The clauses of one `GRAPH DELETE EDGE` edge, read so far.
#[derive(Default)]
struct KeyDraft {
    src: Option<String>,
    dst: Option<String>,
    label: Option<String>,
    edge_id: Option<String>,
}

impl KeyDraft {
    /// Whether the edge already has the clause `keyword`.
    fn has(&self, keyword: &str) -> bool {
        match keyword {
            "FROM" => self.src.is_some(),
            "TO" => self.dst.is_some(),
            "TYPE" => self.label.is_some(),
            "ID" => self.edge_id.is_some(),
            _ => false,
        }
    }

    /// Read the value of the clause `keyword` off `c`.
    fn read(&mut self, keyword: &str, c: &mut Cursor<'_, '_>) -> Result<(), SqlError> {
        match keyword {
            "FROM" => self.src = Some(c.value("FROM")?),
            "TO" => self.dst = Some(c.value("TO")?),
            "TYPE" => self.label = Some(c.value("TYPE")?),
            "ID" => {
                self.edge_id = Some(match c.edge_id_spec()? {
                    GraphEdgeId::Explicit(key) => key,
                    GraphEdgeId::Auto | GraphEdgeId::Default => {
                        return Err(SqlError::Parse {
                            detail: format!(
                                "{DELETE}: ID AUTO names no edge, because AUTO only generates an \
                                 id on insert. Give the edge's id, or write ID 'auto' for an \
                                 edge with that id"
                            ),
                        });
                    }
                });
            }
            _ => return Err(c.unknown_clause()),
        }
        Ok(())
    }

    fn finish(self) -> Result<GraphEdgeKey, SqlError> {
        Ok(GraphEdgeKey {
            src: self
                .src
                .ok_or_else(|| missing_clause(DELETE, "FROM <node>"))?,
            dst: self
                .dst
                .ok_or_else(|| missing_clause(DELETE, "TO <node>"))?,
            label: self
                .label
                .ok_or_else(|| missing_clause(DELETE, "TYPE <label>"))?,
            edge_id: self.edge_id,
        })
    }
}
