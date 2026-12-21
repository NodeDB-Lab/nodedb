// SPDX-License-Identifier: BUSL-1.1

//! Timeseries lines the COMMIT-time resolve rejects beyond what the
//! transaction's statements reported.
//!
//! Each staged timeseries ingest reports the lines a stage-time preview
//! rejects. The preview chains the schemas of the transaction's earlier
//! staged ingests into the same collection, the chain the COMMIT-time resolve
//! follows, so both judge each line against the same schema unless a
//! concurrent write changed the live schema in between. The install is
//! authoritative: it rejects the lines the COMMIT-time resolve rejected plus
//! the rows that conflict with the schema at its log position, and the apply
//! answers those counts. When they exceed what the preview reported,
//! COMMIT raises a statement notice per collection, naming the extra rejected
//! count. pgwire sends it as a `NoticeResponse`, and the native protocol adds
//! it to the response's `warnings`.

use std::collections::BTreeMap;

use nodedb_physical::physical_plan::{PhysicalPlan, TimeseriesOp};
use nodedb_physical::physical_task::PhysicalTask;

/// Rejected line counts, by collection.
pub(in crate::control::server::shared::session) type RejectedByCollection = BTreeMap<String, u64>;

/// The lines the stage-time previews of `buffered` rejected, by collection.
/// `preview` holds each ingest's count by its index into `buffered`.
pub(in crate::control::server::shared::session) fn preview_by_collection(
    buffered: &[PhysicalTask],
    preview: &BTreeMap<usize, u64>,
) -> RejectedByCollection {
    let mut out = RejectedByCollection::new();
    for (index, rejected) in preview {
        if let Some(PhysicalPlan::Timeseries(TimeseriesOp::Ingest { collection, .. })) =
            buffered.get(*index).map(|task| &task.plan)
        {
            *out.entry(collection.as_str().to_owned()).or_default() += rejected;
        }
    }
    out
}

/// The lines the resolve of every resolved timeseries ingest in `tasks`
/// rejected, by collection.
pub(in crate::control::server::shared::session) fn tasks_rejected_by_collection(
    tasks: &[PhysicalTask],
) -> crate::Result<RejectedByCollection> {
    let mut out = RejectedByCollection::new();
    for task in tasks {
        let PhysicalPlan::Timeseries(TimeseriesOp::Ingest { collection, .. }) = &task.plan else {
            continue;
        };
        let rejected = crate::control::write_resolve::rejected_lines(&task.plan)?;
        if rejected > 0 {
            *out.entry(collection.as_str().to_owned()).or_default() += rejected;
        }
    }
    Ok(out)
}

/// The lines a resolve reported rejected, by collection.
pub(in crate::control::server::shared::session) fn resolved_rejected_by_collection(
    rejected: Vec<nodedb_physical::physical_plan::RejectedLines>,
) -> RejectedByCollection {
    rejected
        .into_iter()
        .map(|entry| (entry.collection, entry.lines))
        .collect()
}

/// The lines and rows the timeseries installs an applied answer reports
/// rejected, by collection. Empty when `payload` carries no install counts.
pub(in crate::control::server::shared::session) fn applied_rejected_by_collection(
    payload: &[u8],
) -> RejectedByCollection {
    crate::engine::timeseries::install_counts::TsInstallCounts::from_payload(payload)
        .map(|counts| {
            counts
                .by_collection()
                .into_iter()
                .map(|(collection, (_, rejected))| (collection, rejected))
                .collect()
        })
        .unwrap_or_default()
}

/// `resolved` with each collection an apply reported taking the larger
/// count. An install's count is its resolve's plus the rows it rejected at
/// its log position, so it never falls below the resolve's.
pub(in crate::control::server::shared::session) fn with_applied(
    mut resolved: RejectedByCollection,
    applied: &RejectedByCollection,
) -> RejectedByCollection {
    for (collection, rejected) in applied {
        let held = resolved.entry(collection.clone()).or_default();
        *held = (*held).max(*rejected);
    }
    resolved
}

/// The notices a committed transaction owes: one per collection whose
/// COMMIT-time resolve rejected more lines than its statements reported.
pub(in crate::control::server::shared::session) fn commit_rejection_notices(
    preview: &RejectedByCollection,
    committed: &RejectedByCollection,
) -> Vec<String> {
    committed
        .iter()
        .filter_map(|(collection, rejected)| {
            let reported = preview.get(collection).copied().unwrap_or(0);
            let extra = rejected.saturating_sub(reported);
            (extra > 0).then(|| {
                format!(
                    "COMMIT rejected {extra} line(s) of timeseries collection '{collection}' \
                     beyond the {reported} its statements reported: a concurrent write \
                     changed the collection schema after they were staged"
                )
            })
        })
        .collect()
}

/// Raise the notices [`commit_rejection_notices`] names for the statement
/// now running.
pub(in crate::control::server::shared::session) fn raise_commit_rejections(
    preview: &RejectedByCollection,
    committed: &RejectedByCollection,
) {
    for notice in commit_rejection_notices(preview, committed) {
        super::super::statement_notice::raise(notice);
    }
}

#[cfg(test)]
#[path = "ts_rejections_tests.rs"]
mod tests;
