// SPDX-License-Identifier: BUSL-1.1

//! Restored spatial SRIDs as redo units. Each collection's SRIDs commit in
//! one Calvin transaction that locks the collection whole, before any row of
//! it re-issues.

use std::collections::BTreeMap;

use crate::Error;
use crate::control::state::SharedState;
use crate::types::{SpatialIndexSrid, TenantId};
use crate::wal::SpatialSridRedo;

use super::super::target::{DatabaseTarget, RestoredName};
use super::commit::commit_collection;
use super::timeseries::collection_unit;
use super::units::{CollectionUnits, RowUnit};

/// The unit that installs the backed-up SRID `image` of an index of `name`.
fn srid_unit(name: &RestoredName, image: SpatialIndexSrid) -> crate::Result<RowUnit> {
    let payload = SpatialSridRedo {
        collection: name.stored.as_str().to_string(),
        field: image.field,
        srid: image.srid,
    }
    .encode()?;
    Ok(collection_unit(name, payload))
}

/// Re-issue the SRIDs of one database's spatial indexes, the backed-up
/// section keyed `"{db}:{tid}:{collection}"`.
pub(in crate::control::backup::restore) async fn reissue_spatial_srids(
    state: &SharedState,
    tenant_id: u64,
    target: DatabaseTarget,
    section: Vec<(String, Vec<u8>)>,
) -> Result<(), Error> {
    let mut by_collection: BTreeMap<String, Vec<RowUnit>> = BTreeMap::new();
    for (key, bytes) in section {
        let name = target.resolve_scoped(&key, tenant_id)?;
        let image: SpatialIndexSrid =
            zerompk::from_msgpack(&bytes).map_err(|e| Error::Serialization {
                format: "msgpack".into(),
                detail: format!("restore reissue: decode the spatial SRID '{key}': {e}"),
            })?;
        let unit = srid_unit(&name, image)?;
        by_collection.entry(name.bare).or_default().push(unit);
    }
    let tenant = TenantId::new(tenant_id);
    for (bare, units) in by_collection {
        let collection = CollectionUnits::rows(target.dest, bare, units);
        commit_collection(state, tenant, target.mark(), collection).await?;
    }
    Ok(())
}
