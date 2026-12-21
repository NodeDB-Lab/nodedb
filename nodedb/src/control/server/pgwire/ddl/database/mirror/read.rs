// SPDX-License-Identifier: BUSL-1.1

//! Read consistency enforcement for mirror databases.
//!
//! A mirror database is a continuously-updated read-only replica of a source
//! database. The three `ReadConsistency` levels behave as follows on a mirror:
//!
//! - `Strong`: Mirrors cannot serve strong-consistency reads because they are
//!   not the Raft leader for the source's log. A strong read on a mirror would
//!   require forwarding to the source cluster, which is a different process.
//!   This function returns `STALE_READ_NOT_LEADER` immediately with the source
//!   cluster endpoint as a hint so the client can redirect.
//!
//! - `BoundedStaleness(d)`: Reads the applied cut's time from
//!   `_system.mirror_cut_state` and compares it to the current wall clock. If
//!   `now - applied_cut_ms > d`, the mirror is too stale and the function
//!   returns `STALE_READ_NOT_LEADER` with the actual lag in the error detail.
//!   Otherwise the read is served locally.
//!
//! - `Eventual`: Reads are served from the local replica. This is the
//!   lowest-latency option and is correct for use cases that accept CRDT-style
//!   monotonic convergence (e.g. mobile/edge workloads).
//!
//! A mirror still taking its first capture serves no level.

use nodedb_types::error::sqlstate;
use nodedb_types::{DatabaseId, MirrorOrigin, MirrorStatus};

use crate::control::security::catalog::SystemCatalog;
use crate::types::ReadConsistency;

/// Outcome of a mirror read consistency check.
///
/// Exhaustive matches are required — no `_ =>` arms.
#[derive(Debug)]
pub enum MirrorReadOutcome {
    /// Proceed: serve the read from the local mirror replica.
    ServeLocally,
    /// Reject: the consistency level cannot be satisfied by this mirror.
    /// Contains the SQLSTATE code and human-readable error message.
    Reject {
        sqlstate_code: &'static str,
        message: String,
    },
}

/// Check whether a read with the given `consistency` level can be served
/// from a mirror database identified by `mirror_db_id`.
///
/// `mirror_origin` must be `Some` for any database that reaches this check;
/// the caller is responsible for routing non-mirror databases past this gate.
///
/// `promoted` is true when the mirror has been promoted and the database
/// is now a writable primary — in that case all consistency levels are
/// served locally (no longer a mirror).
/// `now_ms` is the current wall-clock time (ms since epoch), supplied by the
/// caller rather than read internally so the staleness comparison is a pure
/// function of its inputs — this keeps `BoundedStaleness` boundary tests
/// deterministic instead of racing the wall clock between lag injection and
/// the check.
pub fn check_mirror_read_consistency(
    catalog: &SystemCatalog,
    mirror_db_id: DatabaseId,
    mirror_origin: &MirrorOrigin,
    consistency: ReadConsistency,
    now_ms: u64,
) -> MirrorReadOutcome {
    // A promoted mirror is a normal writable database — serve all reads locally.
    if matches!(mirror_origin.status, MirrorStatus::Promoted) {
        return MirrorReadOutcome::ServeLocally;
    }

    // A first capture lands in pieces, so what it holds is no state the source
    // ever had. Every level waits for the first cut.
    if matches!(mirror_origin.status, MirrorStatus::Bootstrapping { .. }) {
        return MirrorReadOutcome::Reject {
            sqlstate_code: sqlstate::STALE_READ_NOT_LEADER,
            message: format!(
                "mirror database is taking its first capture and serves no reads until it \
                 finishes; read source cluster '{}' or retry later",
                mirror_origin.source_cluster
            ),
        };
    }

    match consistency {
        ReadConsistency::Strong => {
            // Strong reads cannot be served by a mirror: the mirror is never
            // the Raft leader for the source's commit log. The client must
            // redirect to the source cluster for linearizable reads.
            MirrorReadOutcome::Reject {
                sqlstate_code: sqlstate::STALE_READ_NOT_LEADER,
                message: format!(
                    "database is a mirror and cannot serve strong-consistency reads; \
                     redirect to source cluster '{}'",
                    mirror_origin.source_cluster
                ),
            }
        }

        ReadConsistency::BoundedStaleness(max_lag) => {
            // With no applied cut (e.g. still bootstrapping) the lag is unbounded.
            let cut_state = match catalog.get_mirror_cut_state(mirror_db_id) {
                Ok(cut_state) => cut_state,
                Err(_) => {
                    return MirrorReadOutcome::Reject {
                        sqlstate_code: sqlstate::STALE_READ_NOT_LEADER,
                        message: format!(
                            "mirror cut state unavailable; cannot verify staleness bound. \
                             Source cluster: '{}'",
                            mirror_origin.source_cluster
                        ),
                    };
                }
            };
            let Some(actual_lag_ms) = cut_state.and_then(|state| state.lag_ms(now_ms)) else {
                return MirrorReadOutcome::Reject {
                    sqlstate_code: sqlstate::STALE_READ_NOT_LEADER,
                    message: format!(
                        "mirror database has not yet applied any source cut; \
                         lag is unbounded (bootstrapping). Source cluster: '{}'",
                        mirror_origin.source_cluster
                    ),
                };
            };
            let max_lag_ms = max_lag.as_millis() as u64;

            if actual_lag_ms > max_lag_ms {
                MirrorReadOutcome::Reject {
                    sqlstate_code: sqlstate::STALE_READ_NOT_LEADER,
                    message: format!(
                        "mirror replication lag {actual_lag_ms} ms exceeds the \
                         requested bound {max_lag_ms} ms; source cluster: '{}'",
                        mirror_origin.source_cluster
                    ),
                }
            } else {
                MirrorReadOutcome::ServeLocally
            }
        }

        ReadConsistency::Eventual => {
            // Eventual reads are served unconditionally from the local replica.
            // The caller accepts CRDT-style monotonic convergence semantics.
            MirrorReadOutcome::ServeLocally
        }
    }
}

#[cfg(test)]
#[path = "read_tests.rs"]
mod tests;
