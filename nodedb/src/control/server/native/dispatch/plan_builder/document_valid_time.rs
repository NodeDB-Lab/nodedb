// SPDX-License-Identifier: BUSL-1.1

//! The valid time a native `PointPut` carries.
//!
//! A native put reaches the Data Plane without the SQL planner. Its bounds
//! pass the rule an INSERT row passes:
//! - `_ts_valid_from` alone is open-ended.
//! - `_ts_valid_until` alone is refused.
//! - An empty interval is refused.
//!
//! Only a bitemporal, non-CRDT document collection takes bounds.

use nodedb_physical::physical_plan::{ValidTimeBounds, ValidTimeChange};
use nodedb_sql::types::ValidInterval;
use nodedb_sql::valid_time::{ValidTimeWriteError, row_interval};
use nodedb_types::columnar::schema::{TS_VALID_FROM, TS_VALID_UNTIL};
use nodedb_types::protocol::TextFields;

use super::super::DispatchCtx;
use super::generated_gate::body_has_field;
use crate::control::planner::sql_plan_convert::dml::valid_time::refuse_crdt_valid_time;

/// The write kind a put into a key-value collection names.
pub(super) const KV_PUT: &str = "a native put to a key-value collection";

/// The write kind a put into a timeseries collection names.
pub(super) const TIMESERIES_PUT: &str = "a native put to a timeseries collection";

/// The interval the bounds of `fields` name for a put into `collection`.
/// `None` when the put names no bound.
fn requested_interval(
    collection: &str,
    fields: &TextFields,
) -> crate::Result<Option<ValidInterval>> {
    Ok(row_interval(
        collection,
        fields.valid_from_ms,
        fields.valid_until_ms,
    )?)
}

/// Refuse a put through `write` into `collection` that names a bound. The
/// target stores no valid time.
pub(super) fn refuse_put_bounds(
    collection: &str,
    write: &'static str,
    fields: &TextFields,
) -> crate::Result<()> {
    let column = match (fields.valid_from_ms, fields.valid_until_ms) {
        (None, None) => return Ok(()),
        (Some(_), _) => TS_VALID_FROM,
        (None, Some(_)) => TS_VALID_UNTIL,
    };
    Err(ValidTimeWriteError::UnsupportedTarget {
        collection: collection.to_string(),
        column: column.to_string(),
        write,
    }
    .into())
}

/// The valid-time change a put of `body` into the document collection
/// `collection` makes.
///
/// A put replaces the whole document, its interval included. No bound
/// writes all time, the interval a fresh insert gets. Bounds replace both
/// ends of the stored interval. A CRDT collection and a collection without
/// valid time refuse bounds. So does a body that also names a valid-time
/// column.
pub(super) fn document_put_valid_time(
    ctx: &DispatchCtx<'_>,
    collection: &str,
    fields: &TextFields,
    body: &[u8],
) -> crate::Result<ValidTimeChange> {
    let Some(interval) = requested_interval(collection, fields)? else {
        return Ok(ValidTimeChange::replace_with(ValidTimeBounds::ALL_TIME));
    };
    let stored = ctx.state.credentials.catalog().get_collection(
        ctx.database_id(),
        ctx.identity.tenant_id.as_u64(),
        collection,
    )?;
    let (bitemporal, crdt) = stored.map_or((false, false), |c| (c.bitemporal, c.crdt));
    refuse_crdt_valid_time(collection, crdt)?;
    if !bitemporal {
        return Err(ValidTimeWriteError::NotBitemporal {
            collection: collection.to_string(),
            column: TS_VALID_FROM.to_string(),
        }
        .into());
    }
    if let Some(column) = [TS_VALID_FROM, TS_VALID_UNTIL]
        .into_iter()
        .find(|column| body_has_field(body, column))
    {
        return Err(crate::Error::BadRequest {
            detail: format!(
                "native put into '{collection}' passes valid-time bounds and its body \
                 names '{column}'. Remove the field from the body."
            ),
        });
    }
    let bounds = ValidTimeBounds::from_plan(interval.from_ms, interval.until_ms)?;
    Ok(ValidTimeChange::replace_with(bounds))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bounds(from: Option<i64>, until: Option<i64>) -> TextFields {
        TextFields {
            valid_from_ms: from,
            valid_until_ms: until,
            ..Default::default()
        }
    }

    #[test]
    fn the_interval_follows_the_insert_rule() {
        assert_eq!(
            requested_interval("c", &bounds(None, None)).ok(),
            Some(None)
        );
        assert!(matches!(
            requested_interval("c", &bounds(Some(100), Some(200))),
            Ok(Some(ValidInterval {
                from_ms: 100,
                until_ms: Some(200)
            }))
        ));
        assert!(matches!(
            requested_interval("c", &bounds(None, Some(200))),
            Err(crate::Error::BadRequest { .. })
        ));
        assert!(matches!(
            requested_interval("c", &bounds(Some(5), Some(5))),
            Err(crate::Error::DataException { .. })
        ));
    }

    #[test]
    fn a_target_without_valid_time_refuses_any_bound() {
        refuse_put_bounds("c", KV_PUT, &bounds(None, None)).expect("no bound passes");
        for fields in [bounds(Some(1), None), bounds(None, Some(1))] {
            assert!(matches!(
                refuse_put_bounds("c", KV_PUT, &fields),
                Err(crate::Error::FeatureNotSupported { .. })
            ));
        }
    }
}
