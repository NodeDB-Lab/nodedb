// SPDX-License-Identifier: BUSL-1.1

//! The read cut one historical statement pins, shared by every engine.
//!
//! The statement takes its cap once ([`statement_cap`]). Every graph walk
//! and every versioned document, index, columnar, timeseries, and array
//! read of the statement pins its `AS OF SYSTEM TIME` under that cap
//! ([`StatementCap::pin`]), and every serving node waits for the cap's cut
//! marker before it reads (`super::wait`).

use crate::control::state::SharedState;

/// The cut a historical statement pins: the ordinal every read of the
/// statement reads at, and the Calvin cut marker that caps it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HistoricalCut {
    /// `AS OF SYSTEM TIME as_of_ms`, capped at the statement's read cut.
    pub ordinal: i64,
    /// The cut marker whose cut is the cap, `0` on a node without cluster
    /// routing. Every owner node waits for it before it reads at `ordinal`
    /// (`super::wait`).
    pub marker: u64,
}

/// The read cut of one historical statement: the cap every `AS OF SYSTEM
/// TIME` of the statement is pinned under, and the cut marker that fixes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatementCap {
    /// The newest ordinal any read of the statement reads at.
    pub cap: i64,
    /// The cut marker whose cut is `cap`, `0` on a node without cluster
    /// routing.
    pub marker: u64,
}

impl StatementCap {
    /// The cut a read `AS OF SYSTEM TIME as_of_ms` pins: the last ordinal of
    /// `as_of_ms`, capped at the statement's read cut. A time before the
    /// epoch reads before every write. A time past the cap reads as of the
    /// cap.
    pub(crate) fn pin(self, as_of_ms: i64) -> HistoricalCut {
        HistoricalCut {
            ordinal: nodedb_types::ms_to_ordinal_upper(as_of_ms)
                .max(0)
                .min(self.cap),
            marker: self.marker,
        }
    }
}

/// The read cut of one historical statement, taken once per statement.
/// Every graph walk and every versioned document, index, columnar,
/// timeseries, and array read of the statement pins its `AS OF SYSTEM
/// TIME` under it ([`StatementCap::pin`]), so the statement reads one cut.
///
/// `latest_as_of_ms` is the latest `AS OF SYSTEM TIME` the statement pins.
///
/// Versions carry ordinals from two sources. A write outside the Calvin
/// sequencer stamps a fresh ordinal of the node's ordinal clock, the clock
/// every Data Plane core stamps from. Applying a replicated version folds
/// its stamp into that clock. A Calvin transaction stamps the ordinal of
/// its epoch instant and position. Epoch instants rise strictly in log
/// order, and the sequencer mints each at or after its wall clock.
///
/// A past cut (`latest_as_of_ms` ends below a fresh clock ordinal) needs no
/// cap: the clock stamps every later write above it. In a cluster the
/// statement places one cut marker whose floor is that clock ordinal. Every
/// Calvin epoch sequenced after the marker carries a later instant, whatever
/// the sequencer leader's clock reads. An epoch sequenced before it can
/// still be applying, so every serving node waits for the marker.
///
/// A cut at or past now takes a cap in a cluster in three steps:
///
/// 1. A first marker. Once it resolves, every Calvin version sequenced
///    before it is installed here and folded into the clock.
/// 2. The clock part ([`settled_clock_cap`]), read after the first marker:
///    at or above every version applied here, including one stamped by a
///    node whose clock leads. The wall clock then leaves its millisecond.
/// 3. A second marker, proposed after the clock part settles, with the
///    clock part as its floor. Applying it raises the sequencer's applied
///    epoch instant to the floor's millisecond, and the sequencer leader
///    mints every epoch it appends after the marker above that floor
///    (`MultiRaft::propose_to_sequencer`). A new leader seeds from its
///    applied log. So every Calvin epoch sequenced after the marker carries
///    a later instant, with no bound on clock skew, and its versions are
///    above the cap. The marker's cut covers every epoch sequenced before
///    it and the clock part.
///
/// The cap is the higher of the clock part and the second marker's cut
/// ([`cluster_cap`]), and the plan carries the second marker. On a node
/// without cluster routing the cap is the clock part alone.
///
/// A write fixes its ordinal before it applies, so a write at or below the
/// cap can still be applying on this node. The cap returns only once every
/// write this node reserved at or below the cap applied here
/// (`super::close::close_local_cut`), within the statement deadline. Every
/// pin of the statement is at or below the cap. Every other serving node
/// closes the cut when it waits for it (`super::wait`).
pub(crate) async fn statement_cap(
    state: &SharedState,
    latest_as_of_ms: i64,
) -> crate::Result<StatementCap> {
    let cap = take_cap(state, latest_as_of_ms).await?;
    let deadline = crate::control::server::shared::session::StatementDeadline::of_statement(state);
    super::close::close_local_cut(state, cap.cap, deadline).await?;
    Ok(cap)
}

/// Open a transaction snapshot and take its cut: the block's
/// [`StatementCap`] at now, and the guard that holds the snapshot open in
/// this node's active-snapshot registry until the block ends.
///
/// The snapshot opens before the cut is taken, so no report this node sends
/// in between passes the cut (`super::snapshots`). A block on a mirror reads
/// the mirror's cap (`super::mirror_cap`).
pub async fn open_txn_snapshot(
    state: &SharedState,
    database: nodedb_types::DatabaseId,
) -> crate::Result<(StatementCap, super::snapshots::SnapshotGuard)> {
    let mut guard = state.read_cut.snapshots.open();
    let cap = match super::mirror_cap::mirror_cap(state, database)? {
        Some(cap) => cap,
        None => {
            let now_ms = nodedb_types::ordinal_to_ms(nodedb_types::wall_now_ns_i64());
            statement_cap(state, now_ms).await?
        }
    };
    guard.pin(cap.cap);
    Ok((cap, guard))
}

/// The cap [`statement_cap`] takes, before the local close.
async fn take_cap(state: &SharedState, latest_as_of_ms: i64) -> crate::Result<StatementCap> {
    let clock = state.wal.ordinal_clock();
    let probe = clock_cap(&clock);
    let clustered = state.cluster_routing.is_some();
    if is_past_cut(latest_as_of_ms, probe) {
        let marker = if clustered {
            // The marker carries the cap as its floor: no Calvin epoch
            // sequenced after it stamps at or below the cap.
            let marker = super::run_marker::new_cut_marker(state);
            resolve_read_cut(state, marker, probe).await?;
            marker
        } else {
            0
        };
        return Ok(StatementCap { cap: probe, marker });
    }
    if !clustered {
        return Ok(StatementCap {
            cap: settled_clock_cap(&clock).await,
            marker: 0,
        });
    }
    resolve_read_cut(state, super::run_marker::new_cut_marker(state), 0).await?;
    let local = settled_clock_cap(&clock).await;
    // The second marker carries the clock part as its floor. Its cut covers
    // it, and every Calvin epoch sequenced after it stamps above it.
    let marker = super::run_marker::new_cut_marker(state);
    let calvin_cut = resolve_read_cut(state, marker, local).await?;
    let cap = cluster_cap(local, calvin_cut);
    // A Calvin cut above the clock part moves the clock past the cap too.
    clock.update_from_remote(cap);
    Ok(StatementCap { cap, marker })
}

/// True when a cut at `as_of_ms` ends below `clock_now`, a fresh ordinal of
/// the clock: no later clock stamp can fall at or below it.
fn is_past_cut(as_of_ms: i64, clock_now: i64) -> bool {
    nodedb_types::ms_to_ordinal_upper(as_of_ms) < clock_now
}

async fn resolve_read_cut(state: &SharedState, marker: u64, floor: i64) -> crate::Result<i64> {
    crate::control::server::exchange::all_cores::read_cut::resolve_read_cut(state, marker, floor)
        .await
}

/// The cap of a cluster statement: the clock ordinal `local`, raised to the
/// Calvin marker's cut when the sequencer's epoch instants run ahead of the
/// clock. The marker's cut alone misses every clock-stamped version newer
/// than the last Calvin epoch, and is `0` when no epoch applied.
fn cluster_cap(local: i64, calvin_cut: i64) -> i64 {
    local.max(calvin_cut)
}

/// The longest the clock ordinal can lead the wall clock before
/// [`await_wall_past`] stops waiting for it. A clock folded far ahead
/// carries a replayed stamp from a node whose clock ran ahead. Waiting out
/// that lead stalls every historical statement for the whole lead, so the
/// wait stops at this bound.
const MAX_CLOCK_LEAD: std::time::Duration = std::time::Duration::from_millis(2);

/// The clock part of a statement's cap: a fresh ordinal of `clock`, raised
/// to the last ordinal of its millisecond once the wall clock has left that
/// millisecond. A later write then stamps above the cap, and an engine that
/// stamps milliseconds reads the cap's whole millisecond. A clock that leads
/// the wall by more than [`MAX_CLOCK_LEAD`] keeps the fresh ordinal: later
/// writes still stamp from the lead, inside its millisecond.
async fn settled_clock_cap(clock: &nodedb_types::OrdinalClock) -> i64 {
    let local = clock_cap(clock);
    if await_wall_past(local).await {
        nodedb_types::ms_to_ordinal_upper(nodedb_types::ordinal_to_ms(local))
    } else {
        local
    }
}

/// Wait until the wall clock is past the millisecond of `ordinal`. Returns
/// false at once when `ordinal` leads the wall clock by more than
/// [`MAX_CLOCK_LEAD`].
async fn await_wall_past(ordinal: i64) -> bool {
    let target_ns = nodedb_types::ms_to_ordinal_upper(nodedb_types::ordinal_to_ms(ordinal));
    loop {
        let now_ns = nodedb_types::wall_now_ns_i64();
        if now_ns > target_ns {
            return true;
        }
        let wait_ns = u64::try_from(target_ns - now_ns + 1).unwrap_or(0);
        let wait = std::time::Duration::from_nanos(wait_ns);
        if wait > MAX_CLOCK_LEAD {
            return false;
        }
        tokio::time::sleep(wait).await;
    }
}

/// The one system-time ordinal every read of a historical statement reads
/// at: `AS OF SYSTEM TIME as_of_ms`, pinned under the statement's
/// read cut ([`statement_cap`]). Every hop of a walk carries it, so the walk
/// reads one graph. A walk on a mirror pins under the mirror's cap.
pub(crate) async fn pin_historical_cut(
    state: &SharedState,
    database: nodedb_types::DatabaseId,
    as_of_ms: i64,
) -> crate::Result<HistoricalCut> {
    let cap = match super::mirror_cap::mirror_cap(state, database)? {
        Some(cap) => cap,
        None => statement_cap(state, as_of_ms).await?,
    };
    Ok(cap.pin(as_of_ms))
}

/// The clock part of a statement's cap: a fresh ordinal of `clock`. Every
/// version stamped from `clock` before the read is at or below it, and
/// every later one is above it.
fn clock_cap(clock: &nodedb_types::OrdinalClock) -> i64 {
    clock.next_ordinal()
}

#[cfg(test)]
#[path = "statement_cap_tests.rs"]
mod tests;
