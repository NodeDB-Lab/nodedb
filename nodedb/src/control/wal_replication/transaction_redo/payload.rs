// SPDX-License-Identifier: BUSL-1.1

//! One committed transaction's redo for one vShard, as a commit hands it to
//! the data-group log and as every replica applies it.

use nodedb_physical::physical_plan::{
    CalvinInstall, MetaOp, PhysicalPlan, RedoOrigin, RedoPins, RedoSumTargets,
};

use nodedb_types::calvin::VersionedReadEntry;

use crate::control::server::shared::session::DpStagedMarker;
use crate::control::state::SharedState;
use crate::control::surrogate::{CarriedIdentity, collect_plan_identities};
use crate::control::wal_replication::types::CalvinRedoMeta;
use crate::event::EventSource;
use crate::types::{DatabaseId, TenantId};
use crate::wal::RedoRecord;

use super::dp_staged::merge_dp_staged;
use super::pins::{PinScope, PinnedNames, redo_pins};
use super::sum_targets::redo_sum_targets;
use crate::control::planner::calvin::incarnation_names::NamedIncarnation;
use nodedb_cluster::calvin::types::IncarnationKind;
use nodedb_physical::physical_plan::restored_collections;

/// Everything a replica needs to apply one committed transaction's redo.
#[derive(Debug, Clone)]
pub struct TransactionRedoPayload {
    /// The resolved post-images.
    pub redo: RedoRecord,
    /// Every collection the transaction wrote.
    pub collections: Vec<String>,
    /// Every user collection and array the transaction wrote, each with its
    /// kind. The redo entry names each one for its incarnation stamp, so an
    /// array never takes a same-name collection's identity. Empty on a
    /// payload decoded from an entry: the entry carries its stamps.
    pub incarnation_names: Vec<NamedIncarnation>,
    /// Materialized-sum resolution the document writes fold into, keyed by
    /// source collection.
    pub sum_targets: Vec<RedoSumTargets>,
    /// Identities every replica binds before the apply.
    pub identities: Vec<CarriedIdentity>,
    /// Event source every replica stamps on the writes.
    pub event_source: EventSource,
    /// Which commit-boundary checks every replica's apply runs.
    pub origin: RedoOrigin,
    /// Set when the redo is a committed Calvin slice. The record's
    /// `calvin_stamp` names its `(epoch, position)`.
    pub calvin: Option<CalvinRedoMeta>,
    /// The transaction's read set. Every replica validates the entries homed
    /// on the record's vShard against `snapshot_ordinal` before it installs.
    pub reads: Vec<VersionedReadEntry>,
    /// The snapshot every read observed. `None` validates nothing: an
    /// autocommit record, or a Calvin slice its stage vote validated.
    pub snapshot_ordinal: Option<i64>,
    /// Whether the transaction can add stored bytes. The proposer sets it from
    /// the buffered plans. A Calvin slice reads `false`, because the Calvin
    /// submit classified it. A payload decoded from an entry reads `false`,
    /// because only the leader gate reads the flag.
    pub adds_storage: bool,
    /// The config content the proposer pinned for every replica's validate.
    /// Empty on a stream marker's payload: the content header carries them.
    pub pins: RedoPins,
}

/// What a committed Calvin slice's redo carries beside its record, derived
/// from the slice's local plans when it stages.
#[derive(Debug, Clone)]
pub struct CalvinSlice {
    pub collections: Vec<String>,
    pub incarnation_names: Vec<NamedIncarnation>,
    pub sum_targets: Vec<RedoSumTargets>,
    pub identities: Vec<CarriedIdentity>,
    pub event_source: EventSource,
    pub origin: RedoOrigin,
    /// The class's config pins the slice's writes and folds need, and the
    /// CRS pin. Every replica's validate judges the slice under them.
    pub pins: RedoPins,
    pub meta: CalvinRedoMeta,
}

impl TransactionRedoPayload {
    /// The payload for a commit whose buffered write plans are `plans`,
    /// DP-staged markers are `dp_staged`, and resolved redo is `redo`, built
    /// on the node that resolved it.
    pub fn from_commit(
        state: &SharedState,
        database_id: DatabaseId,
        tenant_id: TenantId,
        redo: RedoRecord,
        plans: &[PhysicalPlan],
        dp_staged: &[DpStagedMarker],
        event_source: EventSource,
    ) -> crate::Result<Self> {
        let sum_targets = redo_sum_targets(plans);
        let merged = merge_dp_staged(database_id, plans, dp_staged)?;
        // Written user collections plus DP-staged sum targets. An array takes no pin.
        let pinned_names = merged
            .incarnation_names
            .iter()
            .filter(|(_, kind)| matches!(kind, IncarnationKind::Collection))
            .map(|(name, _)| name.as_str())
            .chain(merged.dp_sum_targets.iter().map(String::as_str));
        let restored = restored_collections(plans);
        let pins = redo_pins(
            state,
            PinScope {
                database_id,
                tenant_id,
            },
            PinnedNames {
                written: pinned_names,
                required: &merged.required,
                restored: &restored,
                sum_targets: &sum_targets,
            },
        )?;
        Ok(Self {
            redo,
            collections: merged.collections,
            incarnation_names: merged.incarnation_names,
            sum_targets,
            identities: collect_plan_identities(
                &state.surrogate_assigner,
                database_id,
                tenant_id,
                plans,
            )?,
            event_source,
            origin: RedoOrigin::Commit,
            calvin: None,
            reads: Vec::new(),
            snapshot_ordinal: None,
            adds_storage: merged.adds_storage,
            pins,
        })
    }

    /// The payload with the transaction's read set and the snapshot its
    /// reads observed, which every replica's apply validates.
    pub fn with_snapshot(mut self, reads: Vec<VersionedReadEntry>, snapshot_ordinal: i64) -> Self {
        self.reads = reads;
        self.snapshot_ordinal = Some(snapshot_ordinal);
        self
    }

    /// The payload of a committed Calvin slice whose resolved redo is `redo`,
    /// built on the vShard's data-group leader. The record's `calvin_stamp`
    /// must name the slice's `(epoch, position)`.
    pub fn from_calvin(redo: RedoRecord, slice: CalvinSlice) -> Self {
        let CalvinSlice {
            collections,
            incarnation_names,
            sum_targets,
            identities,
            event_source,
            origin,
            pins,
            meta,
        } = slice;
        Self {
            redo,
            collections,
            incarnation_names,
            sum_targets,
            identities,
            event_source,
            origin,
            calvin: Some(meta),
            reads: Vec::new(),
            snapshot_ordinal: None,
            adds_storage: false,
            pins,
        }
    }

    /// The payload as a mirror of `mirror_database` applies it.
    ///
    /// Its Calvin position belongs to the source's sequencer, so it records
    /// under the mirror's own ledger. Its cross-shard applied key serves
    /// trigger dedup, and no trigger fires on a mirror.
    pub fn in_mirror(mut self, mirror_database: u64) -> Self {
        if let Some(stamp) = self.redo.calvin_stamp.as_mut() {
            stamp.mirror_database = Some(mirror_database);
        }
        self.redo.cross_shard_applied = None;
        self
    }

    /// The Data-Plane plan that applies this redo.
    pub fn apply_plan(&self) -> crate::Result<PhysicalPlan> {
        Ok(PhysicalPlan::Meta(MetaOp::ApplyTransactionRedo {
            redo: self.redo.to_bytes()?,
            collections: self.collections.clone(),
            sum_targets: self.sum_targets.clone(),
            origin: self.origin,
            calvin: self.calvin_install()?,
            reads: self.reads.clone(),
            snapshot_ordinal: self.snapshot_ordinal,
            pins: self.pins.clone(),
        }))
    }

    /// The Calvin install the apply plan carries: the slice's stamp and the
    /// meta beside it. A Calvin meta on a record with no stamp names no
    /// position, so it is refused.
    fn calvin_install(&self) -> crate::Result<Option<CalvinInstall>> {
        let Some(meta) = &self.calvin else {
            return Ok(None);
        };
        let stamp = self
            .redo
            .calvin_stamp
            .as_ref()
            .ok_or_else(|| crate::Error::Internal {
                detail: "a Calvin redo entry carries no calvin_stamp, so its install names no \
                         (epoch, position); the entry is refused"
                    .into(),
            })?;
        Ok(Some(CalvinInstall {
            epoch: stamp.epoch,
            position: stamp.position,
            epoch_system_ms: meta.epoch_system_ms,
            reply: meta.reply.clone(),
            user_write: meta.user_write,
            mirror: stamp.mirror_database.is_some(),
        }))
    }
}

#[cfg(test)]
#[path = "payload_tests.rs"]
mod tests;
