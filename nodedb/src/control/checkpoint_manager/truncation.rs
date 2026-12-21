// SPDX-License-Identifier: BUSL-1.1

//! The WAL truncation point of one checkpoint cycle.

/// Decide the WAL truncation LSN for a checkpoint cycle.
///
/// Returns `None` (defer truncation) unless EVERY core reported a fresh
/// flush LSN. A core that failed to dispatch or missed its response
/// deadline can still hold acknowledged-but-unflushed records below the
/// reporting cores' minimum LSN; truncating there deletes them and
/// loses the writes on restart. Also returns `None` when the minimum is 0
/// (no writes yet, nothing to truncate).
///
/// ## Why the Event Plane is a floor too
///
/// The engines are not the only consumer of the WAL. Each Event Plane consumer
/// recovers from exactly one place — the WAL suffix above its persisted
/// watermark — and that watermark is flushed lazily, so it always trails the
/// engines. Once a segment below a consumer's watermark is unlinked, that
/// suffix is gone: every CDC row, trigger fire, and streaming-MV update for the
/// acknowledged writes in it is unrecoverable. Replay refuses a request
/// below the retained floor rather than returning the shorter suffix that
/// survives, so the loss is loud instead of silent. Refusing is only an
/// alarm. This floor keeps the loss from happening.
///
/// `event_watermarks` is therefore folded in exactly as each core's engine LSN
/// is, with the same conservatism: one entry per core, and a core that has
/// persisted nothing contributes 0, which defers the whole cycle. Deferring
/// costs WAL growth until the next cycle; not deferring costs the events.
pub(super) fn checkpoint_truncation_lsn(
    reported_lsns: &[u64],
    event_watermarks: &[u64],
    num_cores: usize,
) -> Option<u64> {
    if reported_lsns.len() != num_cores || event_watermarks.len() != num_cores {
        return None;
    }
    let engine_min = *reported_lsns.iter().min()?;
    let event_min = *event_watermarks.iter().min()?;
    let min = engine_min.min(event_min);
    if min == 0 { None } else { Some(min) }
}

#[cfg(test)]
#[path = "truncation_tests.rs"]
mod tests;
