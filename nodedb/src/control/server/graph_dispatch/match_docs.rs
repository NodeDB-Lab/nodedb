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

use futures::future::join_all;
use nodedb_sql::temporal::{TemporalScope, ValidTime};
use nodedb_types::{SystemTimeScope, Value, quote_ident, quote_literal};
use std::collections::BTreeSet;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::neutral::materialized_view::refresh::execute_select_in_txn;
use crate::control::server::shared::session::TxnSnapshotCut;
use crate::control::state::SharedState;
use crate::engine::graph::pattern::ast::MatchQuery;
use crate::engine::graph::pattern::executor::{
    BindingRow, PrefetchedDocs, deferred_node_names, finish_deferred_rows, finish_match_rows,
};
use crate::types::{DatabaseId, TxnId};

/// Nodes named in one `IN (...)` list.
const FETCH_BATCH: usize = 500;

/// The cut a MATCH reads its node documents at.
#[derive(Debug, Clone, Copy)]
pub(crate) enum DocCut {
    /// The current document.
    Live,
    /// The document at a transaction block's snapshot cut (sees staged writes).
    TxnSnapshot {
        ordinal: i64,
        cut_marker: u64,
        valid_ms: Option<i64>,
    },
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
        let valid_ms = match temporal.valid_time {
            ValidTime::Any => None,
            ValidTime::At(ms) => Some(ms),
            ValidTime::Range(..) => return Self::Unspellable("a valid-time range"),
        };
        match temporal.system_time {
            SystemTimeScope::Current if valid_ms.is_none() => Self::Live,
            SystemTimeScope::Current => Self::At {
                system_ms: None,
                valid_ms,
            },
            SystemTimeScope::AsOf(ms) => Self::At {
                system_ms: Some(ms),
                valid_ms,
            },
            SystemTimeScope::TxnSnapshot {
                ordinal,
                cut_marker,
            } => Self::TxnSnapshot {
                ordinal,
                cut_marker,
                valid_ms,
            },
            _ => Self::Unspellable("a pinned or all-versions system time"),
        }
    }

    /// The cut of a plan that carries a read scope, not the statement's own
    /// qualifiers: the live cut, a transaction snapshot, or a cut it names as an
    /// ordinal.
    pub(crate) fn of_scope(scope: &nodedb_physical::physical_plan::GraphReadScope) -> Self {
        use nodedb_physical::physical_plan::GraphSystemCut;
        match scope.system {
            GraphSystemCut::Live if scope.valid_at_ms.is_none() => Self::Live,
            GraphSystemCut::Live => Self::At {
                system_ms: None,
                valid_ms: scope.valid_at_ms,
            },
            GraphSystemCut::TxnSnapshot(ordinal) => Self::TxnSnapshot {
                ordinal,
                cut_marker: scope.cut_marker,
                valid_ms: scope.valid_at_ms,
            },
            GraphSystemCut::AtOrdinal(_) | GraphSystemCut::AllVersions => {
                Self::Unspellable("a cut given as a system-time ordinal")
            }
        }
    }

    fn txn_snapshot(self) -> Option<TxnSnapshotCut> {
        match self {
            Self::TxnSnapshot {
                ordinal,
                cut_marker,
                ..
            } => Some(TxnSnapshotCut {
                ordinal,
                cut_marker,
            }),
            Self::Live | Self::At { .. } | Self::Unspellable(_) => None,
        }
    }

    /// The `AS OF` clauses of a read at this cut, empty for the live cut.
    fn clauses(self, collection: &str) -> crate::Result<String> {
        match self {
            Self::Live => Ok(String::new()),
            Self::TxnSnapshot { valid_ms, .. } => Ok(match valid_ms {
                Some(ms) => format!(" AS OF VALID TIME {ms}"),
                None => String::new(),
            }),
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
    txn_id: Option<TxnId>,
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
            txn_id,
            &mut docs,
        )
        .await?;
    }
    finish_deferred_rows(query, rows, &docs)
}

/// Read the documents of `names` from `collection` into `docs`.
#[allow(clippy::too_many_arguments)]
async fn fetch_docs(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    collection: &str,
    names: &BTreeSet<String>,
    cut: DocCut,
    txn_id: Option<TxnId>,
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
    let overlay_txn = match cut {
        DocCut::Live
        | DocCut::TxnSnapshot { .. }
        | DocCut::At {
            system_ms: None, ..
        } => txn_id,
        DocCut::At {
            system_ms: Some(_), ..
        }
        | DocCut::Unspellable(_) => None,
    };
    let txn_snapshot = cut.txn_snapshot();

    let names: Vec<&String> = names.iter().collect();
    let batches = names.chunks(FETCH_BATCH).map(|batch| {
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
        async move {
            execute_select_in_txn(
                state,
                identity,
                database_id,
                &sql,
                overlay_txn,
                txn_snapshot,
            )
            .await
            .map_err(|e| crate::Error::Internal {
                detail: format!("MATCH node documents of '{collection}': {}", e.message),
            })
        }
    });
    for found in join_all(batches).await {
        for row in found? {
            let name = match row.get(&key) {
                Some(Value::String(s)) => s.clone(),
                Some(Value::Null) | None => continue,
                Some(other) => other.to_string(),
            };
            docs.insert(name, Value::Object(row.into_iter().collect()));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_physical::physical_plan::{GraphReadScope, GraphSystemCut};

    #[test]
    fn doc_cut_preserves_txn_snapshot_for_temporal_and_scope() {
        let temporal = TemporalScope {
            system_time: SystemTimeScope::TxnSnapshot {
                ordinal: 42,
                cut_marker: 7,
            },
            valid_time: ValidTime::At(1_000),
        };
        let cut = DocCut::of_temporal(&temporal);
        assert_eq!(
            cut.txn_snapshot(),
            Some(TxnSnapshotCut {
                ordinal: 42,
                cut_marker: 7,
            })
        );
        assert_eq!(cut.clauses("bi").unwrap(), " AS OF VALID TIME 1000");

        let scope = GraphReadScope {
            system: GraphSystemCut::TxnSnapshot(99),
            valid_at_ms: None,
            cut_marker: 3,
        };
        let scoped = DocCut::of_scope(&scope);
        assert_eq!(
            scoped.txn_snapshot(),
            Some(TxnSnapshotCut {
                ordinal: 99,
                cut_marker: 3,
            })
        );
        assert_eq!(scoped.clauses("bi").unwrap(), "");
    }
}
