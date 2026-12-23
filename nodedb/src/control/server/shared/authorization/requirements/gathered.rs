//! The sources a coordinator-gathered child hands its embedded rows.

use nodedb_physical::physical_plan::GatheredSource;
use nodedb_types::{DatabaseId, QualifiedCollection};

use crate::bridge::envelope::PhysicalPlan;
use crate::control::planner::redaction_refusal::renamed_columns;
use crate::control::security::identity::Permission;

use super::AuthorizationRequirement;
use super::collect::plan_requirements;

/// The requirements of `child`, as the sources of the `ProviderScan` that
/// replaces it with its gathered rows. The authorization of the plan that
/// embeds the rows then demands what `child` demanded.
///
/// A gathered child is a read, so every requirement it has is Read. A child
/// that requires any other permission is refused: its rows cannot carry
/// that requirement on.
///
/// Each collection is named qualified for `database_id`, the database the
/// read runs in, the form a plan's own collections take. A plan names a
/// provider relation bare; it is qualified here too, so the redaction rules
/// keyed on the qualified name match the gathered rows. A stored column the
/// child emits under another name is a source too, for the same rules.
pub fn gathered_sources(
    child: &PhysicalPlan,
    database_id: DatabaseId,
) -> crate::Result<Vec<GatheredSource>> {
    let mut sources: Vec<GatheredSource> = plan_requirements(child)
        .into_iter()
        .map(|requirement| match requirement {
            AuthorizationRequirement::Collection {
                collection,
                permission: Permission::Read,
            } => Ok(GatheredSource::Collection(
                QualifiedCollection::new(
                    database_id,
                    super::relation::relation_grant_name(database_id, &collection)?,
                )
                .as_str()
                .to_owned(),
            )),
            AuthorizationRequirement::Tenant {
                permission: Permission::Read,
            } => Ok(GatheredSource::Tenant),
            AuthorizationRequirement::Collection { permission, .. }
            | AuthorizationRequirement::Tenant { permission } => Err(crate::Error::Internal {
                detail: format!(
                    "a gathered child requires {permission:?}; only a read is gathered \
                     into embedded rows"
                ),
            }),
        })
        .collect::<crate::Result<_>>()?;
    let renames = renamed_columns(child, database_id)?;
    sources.extend(renames.into_iter().map(GatheredSource::Renamed));
    Ok(sources)
}

#[cfg(test)]
#[path = "gathered_tests.rs"]
mod tests;
