// SPDX-License-Identifier: BUSL-1.1

//! The enforcement a KV atomic operation judges its computed image under.

use nodedb_crs::CrsContext;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::enforcement::check_constraint::check::{CheckScope, KvRowNames};
use crate::data::executor::enforcement::check_constraint::{
    CheckSubqueries, CompiledCheckConstraint,
};
use crate::data::executor::handlers::kv::raw_body::KvRawColumn;

/// Collection-scoped enforcement metadata captured before mutably borrowing `kv_engine`.
pub(super) struct KvAtomicSpec {
    pub(super) check_constraints: Vec<CompiledCheckConstraint>,
    id_col: String,
    raw_column: KvRawColumn,
    pub(super) pk_column: Option<String>,
    subqueries: CheckSubqueries,
}

impl KvAtomicSpec {
    /// The column names the computed row takes.
    pub(super) fn names(&self) -> KvRowNames<'_> {
        KvRowNames {
            identity_column: &self.id_col,
            raw: &self.raw_column,
        }
    }

    /// What the `CHECK`s read beside the row, under `crs`.
    pub(super) fn scope<'a>(&'a self, crs: &'a CrsContext<'a>) -> CheckScope<'a> {
        CheckScope {
            crs,
            subqueries: &self.subqueries,
        }
    }
}

impl CoreLoop {
    /// Snapshot a KV collection's compiled `CHECK` constraints, identity
    /// column, and declared PK column before mutably borrowing `self.kv_engine`.
    pub(super) fn kv_check_spec(&self, did: u64, tid: u64, collection: &str) -> KvAtomicSpec {
        let config_key = (
            crate::types::DatabaseId::new(did),
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        let pk_column = self.kv_row_shape_of(did, tid, collection).declared_pk;
        let (check_constraints, id_col) = match self.judged_doc_config(&config_key) {
            Some(config) if !config.check_constraints.is_empty() => (
                config.check_constraints.clone(),
                config
                    .declared_key
                    .clone()
                    .unwrap_or_else(|| nodedb_types::DEFAULT_IDENTITY_COLUMN.to_string()),
            ),
            _ => (
                Vec::new(),
                nodedb_types::DEFAULT_IDENTITY_COLUMN.to_string(),
            ),
        };
        KvAtomicSpec {
            check_constraints,
            id_col,
            raw_column: self.kv_raw_column(did, tid, collection),
            pk_column,
            subqueries: self.check_subqueries(),
        }
    }
}
