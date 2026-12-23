// SPDX-License-Identifier: Apache-2.0

//! ND sparse array plan payloads.

use super::super::valid_interval::ValidInterval;
use crate::temporal::TemporalScope;
use crate::types_array;

/// Payload of [`SqlPlan::CreateArray`](crate::types::SqlPlan::CreateArray).
#[derive(Debug, Clone)]
pub struct CreateArrayPlan {
    pub name: String,
    pub dims: Vec<types_array::ArrayDimAst>,
    pub attrs: Vec<types_array::ArrayAttrAst>,
    pub tile_extents: Vec<i64>,
    pub cell_order: types_array::ArrayCellOrderAst,
    pub tile_order: types_array::ArrayTileOrderAst,
    /// `GEOREF (...)` clause, checked against `dims`. `None` = no georef.
    pub georef: Option<types_array::ArrayGeorefAst>,
    /// Hilbert-prefix bits for vShard routing (1–16, default 8).
    pub prefix_bits: u8,
    /// Audit-retention horizon in milliseconds. `None` = non-bitemporal.
    pub audit_retain_ms: Option<u64>,
    /// Compliance floor for `audit_retain_ms`. `None` = no floor.
    pub minimum_audit_retain_ms: Option<u64>,
}

/// Payload of [`SqlPlan::AlterArray`](crate::types::SqlPlan::AlterArray).
#[derive(Debug, Clone)]
pub struct AlterArrayPlan {
    pub name: String,
    /// New value for `audit_retain_ms`. `Some(None)` unregisters
    /// the array from the bitemporal retention registry.
    pub audit_retain_ms: Option<Option<i64>>,
    /// New value for `minimum_audit_retain_ms`. Cannot be NULL.
    pub minimum_audit_retain_ms: Option<u64>,
    /// Georef change. `None` = georef unchanged.
    pub georef: Option<types_array::ArrayGeorefAlter>,
    /// Attr metadata change. `None` = every attr's metadata unchanged.
    pub attr_meta: Option<types_array::ArrayAttrMetaAlter>,
}

/// Payload of [`SqlPlan::InsertArray`](crate::types::SqlPlan::InsertArray).
#[derive(Debug, Clone)]
pub struct InsertArrayPlan {
    pub name: String,
    pub rows: Vec<types_array::ArrayInsertRow>,
    /// The valid time every inserted cell takes. `None` gives each cell
    /// all valid time, `[i64::MIN, i64::MAX)`.
    pub valid_time: Option<ValidInterval>,
}

/// Payload of [`SqlPlan::DeleteArray`](crate::types::SqlPlan::DeleteArray).
#[derive(Debug, Clone)]
pub struct DeleteArrayPlan {
    pub name: String,
    pub coords: Vec<Vec<types_array::ArrayCoordLiteral>>,
}

/// Payload of [`SqlPlan::ArraySlice`](crate::types::SqlPlan::ArraySlice).
#[derive(Debug, Clone)]
pub struct ArraySlicePlan {
    pub name: String,
    pub slice: types_array::ArraySliceAst,
    /// Attribute names. Empty = all attrs.
    pub attr_projection: Vec<String>,
    /// Maximum rows returned. `None` = unlimited.
    pub limit: Option<u32>,
    /// Polygon zone inside the box. `None` = the whole box.
    pub zone: Option<types_array::ArrayZoneAst>,
    /// Bitemporal qualifier. When both axes are `None` / `Any`, the Data
    /// Plane returns the live (current) state — the default fast path.
    /// Populated from `AS OF SYSTEM TIME` / `AS OF VALID TIME` clauses.
    pub temporal: TemporalScope,
    /// `physical => true`: a nodata cell reads as NULL, and a numeric cell
    /// of an attr with a scale or offset as `raw * scale + offset`.
    pub physical: bool,
}

/// Payload of [`SqlPlan::ArrayAgg`](crate::types::SqlPlan::ArrayAgg).
#[derive(Debug, Clone)]
pub struct ArrayAggPlan {
    pub name: String,
    pub attr: String,
    pub reducer: types_array::ArrayReducerAst,
    /// `None` = scalar fold; `Some(name)` = group by that dim.
    pub group_by_dim: Option<String>,
    /// Coordinate box the aggregate reads. No dim range = the whole array.
    pub slice: types_array::ArraySliceAst,
    /// Polygon zone inside the box. `None` = the whole box.
    pub zone: Option<types_array::ArrayZoneAst>,
    /// Bitemporal qualifier. When both axes are `None` / `Any`, the Data
    /// Plane aggregates against the live (current) state — the default
    /// fast path. Populated from `AS OF SYSTEM TIME` / `AS OF VALID TIME`.
    pub temporal: TemporalScope,
    /// `physical => true`: reduce `raw * scale + offset` for an attr with a
    /// scale or offset. A nodata cell never contributes, either way.
    pub physical: bool,
}

/// Payload of [`SqlPlan::ArrayElementwise`](crate::types::SqlPlan::ArrayElementwise).
#[derive(Debug, Clone)]
pub struct ArrayElementwisePlan {
    pub left: String,
    pub right: String,
    pub op: types_array::ArrayBinaryOpAst,
    pub attr: String,
    /// Bitemporal qualifier, applied to both operands. Populated from
    /// `AS OF SYSTEM TIME` / `AS OF VALID TIME`.
    pub temporal: TemporalScope,
}
