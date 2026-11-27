// SPDX-License-Identifier: BUSL-1.1

//! Bridge lowering for the ON subqueries of a LEFT JOIN LATERAL.
//!
//! Each subquery plan lowers to one physical plan the lateral op embeds.
//! The coordinator materializes it into rows before dispatch, as it does the
//! outer side. The Data Plane runs it once and tests each merged row against
//! its rows.

use nodedb_physical::physical_plan::{LateralOnSubquery as PhysicalOnSubquery, LateralOnTest};
use nodedb_sql::types::{LateralOnKind, LateralOnSubquery};

use crate::types::TenantId;

use super::convert::ConvertContext;
use super::filter::serialize_join_post_filters;
use super::lateral::single_task;

/// Lower each ON subquery to the physical form the lateral op embeds.
pub(super) fn convert_on_subqueries(
    on_subqueries: &[LateralOnSubquery],
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<Vec<PhysicalOnSubquery>> {
    on_subqueries
        .iter()
        .map(|on| {
            let task = single_task(&on.plan, "an ON subquery", tenant_id, ctx)?;
            Ok(PhysicalOnSubquery {
                plan: Box::new(task.plan),
                keys: on.keys.clone(),
                test: on_test(&on.kind),
                filters: serialize_join_post_filters(&on.filters)?,
            })
        })
        .collect()
}

/// The physical test of `kind`.
fn on_test(kind: &LateralOnKind) -> LateralOnTest {
    match kind {
        LateralOnKind::Semi => LateralOnTest::Semi,
        LateralOnKind::Anti => LateralOnTest::Anti,
        LateralOnKind::AntiNullAware => LateralOnTest::AntiNullAware,
        LateralOnKind::AntiNullAwareCorrelated => LateralOnTest::AntiNullAwareCorrelated,
        LateralOnKind::Scalar {
            value_field,
            row_field,
        } => LateralOnTest::Scalar {
            value_field: value_field.clone(),
            row_field: row_field.clone(),
        },
        LateralOnKind::ScalarKeyed {
            value_field,
            row_field,
            present_field,
            present_row_field,
        } => LateralOnTest::ScalarKeyed {
            value_field: value_field.clone(),
            row_field: row_field.clone(),
            present_field: present_field.clone(),
            present_row_field: present_row_field.clone(),
        },
    }
}
