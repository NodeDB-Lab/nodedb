// SPDX-License-Identifier: BUSL-1.1

//! Write-admission chokepoint guard for the SPSC enqueue points.
//!
//! Both [`crate::bridge::dispatch::Dispatcher::dispatch`] and
//! `dispatch_to_core` funnel every request into a Data-Plane core here: no
//! write-class plan may reach a core marked exempt-as-read — that marker means
//! the plan claimed to be a non-write and skipped the write-admission gate.
//! Debug builds trip loudly; release builds increment a counter so a future
//! write path that bypasses the write-admission gate is caught even when the
//! assertion is compiled out — turning "a missed write path is a silent
//! serializability hole" into a loud, observable regression.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::bridge::envelope::Request;

/// Count of write-class Requests that reached an SPSC enqueue point marked
/// [`Admission::Exempt`]`(`[`ExemptReason::Read`]`)` — i.e. hand-labeled a
/// non-write and thus bypassed the write-admission gate.
///
/// [`Admission::Exempt`]: crate::bridge::envelope::Admission::Exempt
/// [`ExemptReason::Read`]: crate::bridge::envelope::ExemptReason::Read
///
/// Stays at zero by construction: a base-state write is either
/// [`Admission::Admitted`] by the gate or [`Admission::Exempt`] with
/// [`ExemptReason::AlreadyOrdered`]. A non-zero value signals a regressed write
/// path that was marked exempt-as-read.
///
/// [`Admission::Admitted`]: crate::bridge::envelope::Admission::Admitted
/// [`ExemptReason::AlreadyOrdered`]: crate::bridge::envelope::ExemptReason::AlreadyOrdered
static WRITES_BYPASSED_ADMISSION_GATE: AtomicU64 = AtomicU64::new(0);

/// Read the count of writes that reached an SPSC enqueue point marked
/// exempt-as-read (bypassing the write-admission gate). Exposed for the metrics
/// exporter and tests.
pub fn writes_bypassed_admission_gate() -> u64 {
    WRITES_BYPASSED_ADMISSION_GATE.load(Ordering::Relaxed)
}

/// Chokepoint guard shared by both SPSC enqueue points: catch a write-class
/// plan that reached a Data-Plane core marked exempt-as-read — i.e. bypassed
/// the write-admission gate while claiming to be a non-write.
#[inline]
pub(crate) fn assert_write_admitted(request: &Request) {
    let bypassed = crate::control::server::shared::write_admission::plan_is_write(&request.plan)
        && request.admission.is_exempt_as_read();
    if bypassed {
        WRITES_BYPASSED_ADMISSION_GATE.fetch_add(1, Ordering::Relaxed);
    }
    debug_assert!(
        !bypassed,
        "a write-class plan reached the SPSC enqueue marked Exempt(Read) — it bypassed the write-admission gate"
    );
}

/// Refuse a write plan that reached the Data Plane before RLS injection
/// filled in its write check.
///
/// A write op's `RlsWriteCheck` starts as `PendingInjection` when the plan
/// is built, and RLS injection later replaces it with the real decision
/// (`Predicate`, `NoPolicyApplies`, or one of the other resolved states).
/// If any check on the plan is still `PendingInjection` here, injection was
/// skipped, and letting the write through would silently run it with no
/// write policy at all. This returns `Err` in every build — unlike
/// [`assert_write_admitted`], which only counts in release builds, a
/// `PendingInjection` write must never reach the Data Plane.
pub(crate) fn reject_uninjected_write(request: &Request) -> crate::Result<()> {
    let has_pending = request
        .plan
        .rls_write_checks()
        .into_iter()
        .any(|check| check.is_pending_injection());
    if !has_pending {
        return Ok(());
    }
    let detail = match request.plan.collection() {
        Some(collection) => format!(
            "internal invariant break: write plan for collection '{collection}' reached the \
             Data Plane before RLS injection ran (RlsWriteCheck::PendingInjection); this is not \
             a policy rejection, it is a skipped injection step"
        ),
        None => "internal invariant break: write plan reached the Data Plane before RLS \
                  injection ran (RlsWriteCheck::PendingInjection); this is not a policy \
                  rejection, it is a skipped injection step"
            .to_string(),
    };
    Err(crate::Error::Internal { detail })
}

#[cfg(test)]
#[path = "admission_chokepoint_tests.rs"]
mod tests;
