// SPDX-License-Identifier: BUSL-1.1

//! The documents a MATCH tail reads, fetched on the control plane.
//!
//! A node's document lives on one data plane core and a match is found on the
//! cores that own its edges, so no core can read every property its matches
//! need. For a query that reads node properties the cores return bindings
//! (`pattern::executor::late_tail`), and this module asks the engines that own
//! the documents for them through the planned SQL path: one `SELECT ... WHERE
//! <key> IN (...)` for each batch of nodes, routed, authorized and read at the
//! query's cut as any other read of the collection is.

use nodedb_sql::temporal::{TemporalScope, ValidTime};
use nodedb_types::{SystemTimeScope, Value, quote_ident, quote_literal};
use std::collections::BTreeSet;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::neutral::materialized_view::refresh::execute_select;
use crate::control::state::SharedState;
use crate::engine::graph::pattern::ast::MatchQuery;
use crate::engine::graph::pattern::executor::{
    BindingRow, PrefetchedDocs, deferred_node_names, finish_deferred_rows, finish_match_rows,
};
use crate::types::DatabaseId;

/// Nodes named in one `IN (...)` list.
const FETCH_BATCH: usize = 500;

/// The cut a MATCH reads its node documents at.
#[derive(Debug, Clone, Copy)]
pub(crate) enum DocCut {
    /// The current document.
    Live,
    /// The document as of a system time and a valid time, in milliseconds.
    At {
        system_ms: Option<i64>,
        valid_ms: Option<i64>,
    },
    /// A cut the control plane cannot spell as an `AS OF` clause.
    Unspellable(&'static str),
}

impl DocCut {
    /// The cut a statement's temporal qualifiers name.
    pub(crate) fn of_temporal(temporal: &TemporalScope) -> Self {
        let system_ms = match temporal.system_time {
            SystemTimeScope::Current => None,
            SystemTimeScope::AsOf(ms) => Some(ms),
            _ => return Self::Unspellable("a pinned or all-versions system time"),
        };
        let valid_ms = match temporal.valid_time {
            ValidTime::Any => None,
            ValidTime::At(ms) => Some(ms),
            ValidTime::Range(..) => return Self::Unspellable("a valid-time range"),
        };
        if system_ms.is_none() && valid_ms.is_none() {
            Self::Live
        } else {
            Self::At {
                system_ms,
                valid_ms,
            }
        }
    }

    /// The cut of a plan that carries a read scope, not the statement's own
    /// qualifiers: the live cut, or a cut it names as an ordinal.
    pub(crate) fn of_scope(scope: &nodedb_physical::physical_plan::GraphReadScope) -> Self {
        use nodedb_physical::physical_plan::GraphSystemCut;
        if matches!(scope.system, GraphSystemCut::Live) && scope.valid_at_ms.is_none() {
            Self::Live
        } else {
            Self::Unspellable("a cut given as a system-time ordinal")
        }
    }

    /// The `AS OF` clauses of a read at this cut, empty for the live cut.
    fn clauses(self, collection: &str) -> crate::Result<String> {
        match self {
            Self::Live => Ok(String::new()),
            Self::At {
                system_ms,
                valid_ms,
            } => {
                let mut out = String::new();
                if let Some(ms) = system_ms {
                    out.push_str(&format!(" AS OF SYSTEM TIME {ms}"));
                }
                if let Some(ms) = valid_ms {
                    out.push_str(&format!(" AS OF VALID TIME {ms}"));
                }
                Ok(out)
            }
            Self::Unspellable(what) => Err(crate::Error::FeatureNotSupported {
                detail: format!(
                    "MATCH node properties of bitemporal collection '{collection}' at {what} \
                     are not supported"
                ),
            }),
        }
    }
}

/// The merged `rows` of `query`, finished for the client. A query that reads
/// no node property finishes at once. One that does has the documents of its
/// nodes fetched first, then its property predicates, ORDER BY keys and RETURN
/// projection run on them.
pub(crate) async fn finish_match_rows_with_docs(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    query: &MatchQuery,
    rows: Vec<BindingRow>,
    cut: DocCut,
) -> crate::Result<Vec<BindingRow>> {
    if !query.reads_node_properties() {
        return finish_match_rows(query, rows);
    }
    let mut docs = PrefetchedDocs::new(query.collection.clone());
    if let Some(collection) = query.collection.as_deref() {
        let names = deferred_node_names(query, &rows);
        fetch_docs(
            state,
            identity,
            database_id,
            collection,
            &names,
            cut,
            &mut docs,
        )
        .await?;
    }
    finish_deferred_rows(query, rows, &docs)
}

/// Read the documents of `names` from `collection` into `docs`.
async fn fetch_docs(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    collection: &str,
    names: &BTreeSet<String>,
    cut: DocCut,
    docs: &mut PrefetchedDocs,
) -> crate::Result<()> {
    if names.is_empty() {
        return Ok(());
    }
    let stored = state.credentials.catalog().get_collection(
        database_id,
        identity.tenant_id.as_u64(),
        collection,
    )?;
    let key = stored
        .as_ref()
        .and_then(|c| c.declared_primary_key.first().cloned())
        .unwrap_or_else(|| nodedb_types::DEFAULT_IDENTITY_COLUMN.to_string());
    // A collection that is not bitemporal answers every cut with its current
    // document, as the data plane read does.
    let clauses = if stored.as_ref().is_some_and(|c| c.bitemporal) {
        cut.clauses(collection)?
    } else {
        String::new()
    };

    let names: Vec<&String> = names.iter().collect();
    for batch in names.chunks(FETCH_BATCH) {
        let list = batch
            .iter()
            .map(|name| quote_literal(name))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            "SELECT * FROM {}{clauses} WHERE {} IN ({list})",
            quote_ident(collection),
            quote_ident(&key)
        );
        let found = execute_select(state, identity, database_id, &sql)
            .await
            .map_err(|e| crate::Error::Internal {
                detail: format!("MATCH node documents of '{collection}': {}", e.message),
            })?;
        for row in found {
            let Some(Value::String(name)) = row.get(&key).cloned() else {
                continue;
            };
            docs.insert(name, Value::Object(row.into_iter().collect()));
        }
    }
    Ok(())
}
