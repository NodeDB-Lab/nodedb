// SPDX-License-Identifier: BUSL-1.1

//! The version keys a record's apply forces on the rows and edges it writes.

use std::{cell::RefCell, collections::HashMap, rc::Rc, sync::Arc};

use crate::data::executor::enforcement::check_constraint::CheckSubqueries;
use crate::data::executor::handlers::transaction::overlay::BitemporalStamp;
use crate::data::executor::handlers::transaction::redo_apply::{JudgedConfigs, RowLayout};

/// Scratch a committed or replayed record sets around its apply, so every
/// apply of the record writes the same version keys.
#[derive(Default)]
pub(in crate::data::executor) struct ApplyScope {
    /// Complete storage witnesses shared by installed outcomes in this mutation scope.
    pub(in crate::data::executor) storage_schemas: RefCell<
        HashMap<
            (crate::types::DatabaseId, crate::types::TenantId, String),
            Arc<nodedb_physical::physical_plan::StorageMode>,
        >,
    >,
    /// Surrogate to resolve-time bitemporal stamp, read ONLY by
    /// `apply_point_put` and `apply_point_delete`. Set right before a
    /// bitemporal document apply, from a committing transaction's overlay
    /// sidecar or a decoded stamped redo put or delete, and cleared right
    /// after. A surrogate with an entry is forced onto the versioned store at
    /// the carried system time, so every apply of the record agrees on the
    /// version key even when `doc_configs` is empty, as at replay-time boot.
    pub(in crate::data::executor) bitemporal_stamps: HashMap<u32, BitemporalStamp>,
    /// The transaction-resolved graph system-time ordinal every edge
    /// mutation of the current apply or replay uses.
    pub(in crate::data::executor) graph_system_from: Option<i64>,
    /// The ordinal the edge version of the current apply or replay is
    /// applied at, when it differs from `graph_system_from`: a restored
    /// version's restore ordinal. Set beside `graph_system_from` and cleared
    /// with it.
    pub(in crate::data::executor) graph_applied: Option<i64>,
    /// The ordinal of the Calvin transaction a stage or resolve runs for,
    /// from its epoch instant and position. Set only for the length of a
    /// Calvin stage or resolve. Every participant of the transaction
    /// computes the same value, so a cross-shard edge's two homes stamp one
    /// version key, and every document version of the transaction stamps
    /// the edges' ordinal.
    pub(in crate::data::executor) calvin_txn_ordinal: Option<i64>,
    /// The system-time ordinal the applied write's WAL records carry, set
    /// for the length of the apply or the replay of a record: the one the
    /// leader of a replicated data-group entry assigned, or the one the local
    /// append reserved. Every replica, and every replay of the records,
    /// applies the write with the same value, so all of them stamp the same
    /// version keys.
    pub(in crate::data::executor) replicated_ordinal: Option<i64>,
    /// The current apply installs a record a log holds: a journaled write
    /// (its task carries a WAL LSN, as a Raft entry's apply on every replica
    /// and a local autocommit append do), or a WAL replay. Every install of
    /// such a record must store the same bytes, so the apply never evaluates
    /// a volatile DEFAULT: the proposer bound it into the body. A Calvin
    /// stage or resolve is the same, through `calvin_txn_ordinal`.
    pub(in crate::data::executor) journaled: bool,
    /// The pinned view of the record being applied, open from its first
    /// slice to the end of its apply. `None` for a record with no pins.
    pub(in crate::data::executor) judged: Option<JudgedConfigs>,
    /// The record's validate runs: its rule checks read `judged`. Row bodies
    /// derive under `judged` whether or not it is set.
    pub(in crate::data::executor) judging: bool,
    /// The subquery values the write being staged carries for its `CHECK`s,
    /// set for the length of its `StageWrite`.
    pub(in crate::data::executor) check_subqueries: CheckSubqueries,
    /// The current apply validates and installs a committed redo record. Its
    /// statements' stages judged every subquery `CHECK`.
    pub(in crate::data::executor) installs_judged_record: bool,
    /// The layout of the folded target row a fold is writing, when its
    /// stored layout is newer than the install config's schema.
    pub(in crate::data::executor) row_layout: RefCell<Option<Rc<RowLayout>>>,
}

impl ApplyScope {
    /// Whether the current apply installs a logged record, per
    /// [`ApplyScope::journaled`]. A fresh evaluation on the proposer, such as
    /// a governed write's resolve, is not one.
    pub(in crate::data::executor) fn applies_logged_record(&self) -> bool {
        self.journaled || self.calvin_txn_ordinal.is_some()
    }

    /// Whether the statement's stage judged every subquery `CHECK` of the
    /// rows the current apply writes: a committed record's validate and
    /// install, or a Calvin stage or resolve. The Control Plane sends no
    /// autocommit write of such a collection to Calvin.
    pub(in crate::data::executor) fn applies_judged_checks(&self) -> bool {
        self.installs_judged_record || self.calvin_txn_ordinal.is_some()
    }

    /// The judged view a validate check reads. `None` outside a pinned
    /// record's validate.
    pub(in crate::data::executor) fn judging_view(&self) -> Option<&JudgedConfigs> {
        self.judged.as_ref().filter(|_| self.judging)
    }

    /// The RAM the judged view holds. 0 with no view.
    pub(in crate::data::executor) fn judged_resident_bytes(&self) -> usize {
        self.judged
            .as_ref()
            .map_or(0, JudgedConfigs::resident_bytes)
    }
}

impl super::CoreLoop {
    /// Scope the replay of `record` to the system ordinal it carries
    /// (`RecordHeader::system_ordinal`), the one its live apply stamped.
    /// Returns the ordinal the scope held, which the caller restores once
    /// the record applied. A record that carries none leaves the scope as
    /// it is: a committed-redo install keeps the ordinal of its entry.
    pub(in crate::data::executor) fn enter_record_ordinal(
        &mut self,
        record: &nodedb_wal::WalRecord,
    ) -> Option<i64> {
        self.apply_scope.storage_schemas.get_mut().clear();
        let outer = self.apply_scope.replicated_ordinal;
        if let Some(ordinal) = record.system_ordinal() {
            self.apply_scope.replicated_ordinal = Some(ordinal);
        }
        outer
    }
}
