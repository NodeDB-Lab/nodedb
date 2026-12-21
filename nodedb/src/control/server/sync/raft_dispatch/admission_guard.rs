// SPDX-License-Identifier: BUSL-1.1

//! The guard that keeps a CRDT apply from reaching the Data Plane without
//! having gone through admission.
//!
//! An apply that skips admission skips the post-merge RLS evaluation and the
//! frontier fence with it, so it will durably land a delta nobody authorized
//! against its real post-image. Refusing loudly here is what makes the
//! admission path non-optional rather than merely conventional.

use crate::bridge::envelope::PhysicalPlan;

pub(super) fn reject_unadmitted_crdt_apply(plan: &PhysicalPlan) -> crate::Result<()> {
    if matches!(
        plan,
        PhysicalPlan::Crdt(
            nodedb_physical::physical_plan::CrdtOp::Apply { .. }
                | nodedb_physical::physical_plan::CrdtOp::ApplyAuthenticated { .. }
                | nodedb_physical::physical_plan::CrdtOp::ImportSnapshot { .. }
        )
    ) {
        return Err(crate::Error::CrdtApplyRequiresAdmission);
    }
    Ok(())
}

#[cfg(test)]
#[path = "admission_guard_tests.rs"]
mod tests;
