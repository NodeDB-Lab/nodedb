// SPDX-License-Identifier: BUSL-1.1

//! The catalog objects that store SQL text or types outside a collection,
//! a trigger, a function or a procedure.
//!
//! | Object | What the scan reads |
//! |---|---|
//! | materialized view | the query |
//! | streaming materialized view | the WHERE filter and each aggregate input |
//! | schedule | the `BEGIN ... END` body |
//! | RLS policy | the USING predicate |
//! | alert | the WHERE filter |
//! | composite type | each field type |
//!
//! A continuous aggregate, a retention policy, a change stream and a
//! redaction policy hold names and settings, no SQL.

use nodedb_query::geo_functions::type_names_srid;

use super::block::body_srid_use;
use super::text::text_srid_use;
use super::usage::SridUse;
use crate::control::security::catalog::custom_types::CustomTypeDef;
use crate::control::security::catalog::types::SystemCatalog;

impl SystemCatalog {
    /// Adds one line to `referrers` for each part of these objects that
    /// names `code`.
    pub(super) fn stored_object_referrers(
        &self,
        code: u32,
        referrers: &mut Vec<String>,
    ) -> crate::Result<()> {
        let mut report = |object: &str, tenant: u64, database: u64, label: &str, found: SridUse| {
            if let Some(part) = found.describe(label) {
                referrers.push(format!(
                    "{object} (tenant {tenant}, database {database}): {part}"
                ));
            }
        };
        for view in self.load_all_materialized_views()? {
            let object = format!("materialized view '{}'", view.name);
            let found = text_srid_use(&view.query_sql, code);
            report(&object, view.tenant_id, view.database_id, "query", found);
        }
        for view in self.load_all_streaming_mvs()? {
            let object = format!("streaming materialized view '{}'", view.name);
            let database = view.database_id.as_u64();
            if let Some(filter) = &view.filter_expr {
                let found = text_srid_use(filter, code);
                report(&object, view.tenant_id, database, "WHERE", found);
            }
            for aggregate in &view.aggregates {
                let label = format!("aggregate '{}'", aggregate.output_name);
                let found = text_srid_use(&aggregate.input_expr, code);
                report(&object, view.tenant_id, database, &label, found);
            }
        }
        for schedule in self.load_all_schedules()? {
            let object = format!("schedule '{}'", schedule.name);
            let found = body_srid_use(&schedule.body_sql, code);
            report(
                &object,
                schedule.tenant_id,
                schedule.database_id,
                "body",
                found,
            );
        }
        for policy in self.load_all_rls_policies()? {
            let object = format!(
                "RLS policy '{}' on '{}'",
                policy.name, policy.display_collection
            );
            let found = text_srid_use(&policy.predicate_text, code);
            report(
                &object,
                policy.tenant_id,
                policy.database_id,
                "USING",
                found,
            );
        }
        for alert in self.load_all_alert_rules()? {
            let object = format!("alert '{}'", alert.name);
            if let Some(filter) = &alert.where_filter {
                let found = text_srid_use(filter, code);
                report(&object, alert.tenant_id, alert.database_id, "WHERE", found);
            }
        }
        for custom in self.load_all_custom_types()? {
            let CustomTypeDef::Composite { fields } = &custom.def else {
                continue;
            };
            let object = format!("type '{}'", custom.name);
            for field in fields {
                let label = format!("field '{}' type", field.name);
                let found = SridUse::from_names(type_names_srid(&field.type_name, code));
                report(&object, custom.tenant_id, custom.database_id, &label, found);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "objects_tests.rs"]
mod tests;
