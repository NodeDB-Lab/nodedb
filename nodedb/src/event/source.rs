// SPDX-License-Identifier: BUSL-1.1

//! Write-event source tags controlling trigger and CDC side effects.

/// Source of a write event. The Event Plane uses this to decide whether
/// to fire AFTER triggers and other side effects.
///
/// Serde names match [`EventSource::as_str`]. CDC events carry the source
/// under those names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventSource {
    /// User-originated DML. AFTER triggers should fire.
    User,
    /// Trigger-generated side effect. Do NOT re-trigger (prevents loops).
    Trigger,
    /// Replicated via Raft (follower apply). Do NOT trigger.
    RaftFollower,
    /// Replicated via CRDT sync. Do NOT trigger.
    CrdtSync,
    /// Deferred trigger write. The Event Plane fires DEFERRED-mode triggers
    /// for these events (post-commit from transaction batch).
    Deferred,
    /// A row a RESTORE re-issued from a backup. AFTER triggers do not fire:
    /// they fired when the row was first written. CDC streams deliver the
    /// event tagged `restore`. Consumers that keep derived state in step
    /// with the base data process it.
    Restore,
    /// A client statement committed in an implicit transaction together with
    /// the BEFORE and SYNC AFTER bodies it fired. The transaction's own
    /// source: its rows carry `User` and fire ASYNC triggers, as an
    /// autocommit write's do. No event carries this source.
    ImplicitClient,
    /// Internal Event-Plane sink write (e.g. push delivery ledger updates).
    /// Suppressed from AFTER triggers, DEFINE EVENT actions, DML auditing,
    /// CRDT sync packaging, CDC, and materialized views.
    InternalSink,
}

impl EventSource {
    /// The source's stable name, as CDC events and logs show it.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Trigger => "trigger",
            Self::RaftFollower => "raft_follower",
            Self::CrdtSync => "crdt_sync",
            Self::Deferred => "deferred",
            Self::Restore => "restore",
            Self::ImplicitClient => "implicit_client",
            Self::InternalSink => "internal_sink",
        }
    }

    /// The source a committed transaction's document rows carry, for a
    /// record whose writes ran with `self`.
    ///
    /// A client transaction's rows fire DEFERRED-mode triggers, so they carry
    /// `Deferred`. An implicit statement transaction's rows fire ASYNC
    /// triggers, so they carry `User`. Every other source keeps its own: a
    /// trigger's transaction does not re-fire triggers, and a restored row
    /// fired its triggers when it was first written. The live apply and WAL
    /// replay both use this.
    pub const fn committed_row_source(self) -> Self {
        match self {
            Self::User => Self::Deferred,
            Self::ImplicitClient => Self::User,
            Self::Trigger => Self::Trigger,
            Self::RaftFollower => Self::RaftFollower,
            Self::CrdtSync => Self::CrdtSync,
            Self::Deferred => Self::Deferred,
            Self::Restore => Self::Restore,
            Self::InternalSink => Self::InternalSink,
        }
    }

    /// The source a committed transaction's KV, graph and CRDT rows carry.
    /// Every source keeps its own, except an implicit statement transaction,
    /// whose rows carry `User`.
    pub const fn committed_other_source(self) -> Self {
        match self {
            Self::ImplicitClient => Self::User,
            other => other,
        }
    }

    /// The source a row of a committed record carries, when the record lists
    /// the row under `row_source`. The override applies only to a record whose
    /// rows fire triggers: a replicated, synced or restored record keeps its
    /// own source for every row.
    pub const fn committed_row_override(self, row_source: Self) -> Self {
        match self {
            Self::User | Self::Deferred | Self::ImplicitClient | Self::Trigger => row_source,
            Self::RaftFollower | Self::CrdtSync | Self::Restore | Self::InternalSink => self,
        }
    }

    /// The source's code in a WAL record header. Code `0` is
    /// `nodedb_wal::NO_EVENT_SOURCE`, a record with no row write, so no source
    /// maps to it.
    pub const fn wal_code(self) -> u8 {
        match self {
            Self::User => 1,
            Self::Trigger => 2,
            Self::RaftFollower => 3,
            Self::CrdtSync => 4,
            Self::Deferred => 5,
            Self::Restore => 6,
            Self::ImplicitClient => 7,
            Self::InternalSink => 8,
        }
    }

    /// The source a WAL record header code names. `None` for
    /// `nodedb_wal::NO_EVENT_SOURCE` and for a code no source uses.
    pub const fn from_wal_code(code: u8) -> Option<Self> {
        match code {
            1 => Some(Self::User),
            2 => Some(Self::Trigger),
            3 => Some(Self::RaftFollower),
            4 => Some(Self::CrdtSync),
            5 => Some(Self::Deferred),
            6 => Some(Self::Restore),
            7 => Some(Self::ImplicitClient),
            8 => Some(Self::InternalSink),
            _ => None,
        }
    }

    /// The source named `name`, as [`Self::as_str`] spells it.
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "user" => Some(Self::User),
            "trigger" => Some(Self::Trigger),
            "raft_follower" => Some(Self::RaftFollower),
            "crdt_sync" => Some(Self::CrdtSync),
            "deferred" => Some(Self::Deferred),
            "restore" => Some(Self::Restore),
            "implicit_client" => Some(Self::ImplicitClient),
            "internal_sink" => Some(Self::InternalSink),
            _ => None,
        }
    }
}

impl std::fmt::Display for EventSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}
