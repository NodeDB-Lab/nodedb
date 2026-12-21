// SPDX-License-Identifier: BUSL-1.1

//! The region an `ARRAY_AGG` or `ARRAY_SLICE` reads, lowered to the engine
//! [`ArrayRegion`] and [`PolygonZone`].
//!
//! The box comes from the slice argument. A zone also narrows the box on its
//! two dims, so tile pruning and the cluster fan-out see the zone's extent:
//!
//! - A zone in dim coordinates narrows to the bounding box of its polygons.
//! - A zone with an SRID narrows to its frame's dim box.
//!
//! An INT64 dim takes the ceiling of the low edge and the floor of the high
//! edge. A narrowed range can come out empty. The read then returns no cell.

use nodedb_array::query::region::{ArrayRegion, PolygonZone, ZonePolygon};
use nodedb_array::query::slice::{DimRange, Slice};
use nodedb_array::query::zone_frame::{ZoneFrameError, build_zone_frame};
use nodedb_array::schema::{ArraySchema, DimType};
use nodedb_array::types::domain::DomainBound;
use nodedb_sql::types_array::{ArraySliceAst, ArrayZoneAst};
use nodedb_types::NodeDbError;

use super::helpers::resolve_slice;

/// The region of an `ARRAY_AGG` over array `name`, or `None` when it reads
/// the whole array.
pub(super) fn resolve_region(
    name: &str,
    slice: &ArraySliceAst,
    zone: Option<&ArrayZoneAst>,
    schema: &ArraySchema,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Option<ArrayRegion>> {
    if slice.dim_ranges.is_empty() && zone.is_none() {
        return Ok(None);
    }
    let mut engine_slice = resolve_slice("ARRAY_AGG", name, slice, schema)?;
    let zone = zone
        .map(|z| lower_zone("ARRAY_AGG", name, z, schema, &mut engine_slice, crs))
        .transpose()?;
    Ok(Some(ArrayRegion::new(engine_slice, zone)))
}

/// Lower `zone` of `func` over array `name` and narrow `slice` to its extent.
pub(super) fn lower_zone(
    func: &str,
    name: &str,
    zone: &ArrayZoneAst,
    schema: &ArraySchema,
    slice: &mut Slice,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<PolygonZone> {
    let x = zone_axis(func, name, &zone.x_dim, schema)?;
    let y = zone_axis(func, name, &zone.y_dim, schema)?;
    let polygons = lower_polygons(func, zone)?;
    let frame = match zone.srid {
        None => None,
        Some(code) => {
            let zone_srid = crs
                .resolve_u32(code)
                .map_err(|e| crate::Error::DataException {
                    detail: format!("{func}: zone SRID: {e}"),
                })?;
            check_georef_axes(func, name, schema, x.dim, y.dim)?;
            Some(build_zone_frame(schema, zone_srid, &polygons, crs).map_err(frame_error)?)
        }
    };
    let extent = match &frame {
        Some(frame) => Some(frame.dim_bbox),
        None => zone_bbox(&polygons),
    };
    if let Some([x0, y0, x1, y1]) = extent {
        for (axis, lo, hi) in [(x, x0, x1), (y, y0, y1)] {
            let (lo, hi) = match axis.kind {
                AxisKind::Int64 => (
                    DomainBound::Int64(int_bound(func, lo.ceil())?),
                    DomainBound::Int64(int_bound(func, hi.floor())?),
                ),
                AxisKind::Float64 => (DomainBound::Float64(lo), DomainBound::Float64(hi)),
            };
            narrow(&mut slice.dim_ranges[axis.dim as usize], lo, hi);
        }
    }
    Ok(PolygonZone {
        x_dim: x.dim,
        y_dim: y.dim,
        polygons,
        frame,
    })
}

/// The numeric type of a zone dim.
#[derive(Clone, Copy)]
enum AxisKind {
    Int64,
    Float64,
}

/// One zone dim: its schema position and its numeric type.
#[derive(Clone, Copy)]
struct ZoneAxis {
    dim: u32,
    kind: AxisKind,
}

fn zone_axis(func: &str, name: &str, dim: &str, schema: &ArraySchema) -> crate::Result<ZoneAxis> {
    let idx = schema
        .dims
        .iter()
        .position(|d| d.name == dim)
        .ok_or_else(|| crate::Error::PlanError {
            detail: format!("{func}: array '{name}' has no dim '{dim}'"),
        })?;
    let kind = match schema.dims[idx].dtype {
        DimType::Int64 => AxisKind::Int64,
        DimType::Float64 => AxisKind::Float64,
        other @ (DimType::TimestampMs | DimType::String) => {
            return Err(crate::Error::PlanError {
                detail: format!(
                    "{func}: zone dim '{dim}' is {other:?}; a zone needs an INT64 or FLOAT64 dim"
                ),
            });
        }
    };
    let dim = u32::try_from(idx).map_err(|_| crate::Error::PlanError {
        detail: format!("{func}: zone dim '{dim}' is past the dim index range"),
    })?;
    Ok(ZoneAxis { dim, kind })
}

/// A zone with an SRID is drawn over the GEOREF axes, x then y.
fn check_georef_axes(
    func: &str,
    name: &str,
    schema: &ArraySchema,
    x_dim: u32,
    y_dim: u32,
) -> crate::Result<()> {
    let prerequisite = |detail: String| crate::Error::ObjectNotInPrerequisiteState {
        object: format!("array '{name}'"),
        detail,
    };
    let georef = schema.georef.as_ref().ok_or_else(|| {
        prerequisite(format!(
            "{func}: array '{name}' has no GEOREF; a zone with an SRID prefix needs one"
        ))
    })?;
    if (georef.x_dim, georef.y_dim) != (x_dim, y_dim) {
        return Err(prerequisite(format!(
            "{func}: a zone with an SRID prefix is drawn over the GEOREF axes of array \
             '{name}', x then y"
        )));
    }
    Ok(())
}

fn lower_polygons(func: &str, zone: &ArrayZoneAst) -> crate::Result<Vec<ZonePolygon>> {
    zone.polygons
        .iter()
        .map(|rings| {
            let (exterior, holes) = rings.split_first().ok_or_else(|| crate::Error::PlanError {
                detail: format!("{func}: a zone polygon has no exterior ring"),
            })?;
            Ok(ZonePolygon {
                exterior: exterior.clone(),
                holes: holes.to_vec(),
            })
        })
        .collect()
}

/// The SQLSTATE each frame refusal reports.
fn frame_error(e: ZoneFrameError) -> crate::Error {
    match e {
        ZoneFrameError::NoGeoref { ref array } => crate::Error::ObjectNotInPrerequisiteState {
            object: format!("array '{array}'"),
            detail: e.to_string(),
        },
        ZoneFrameError::VertexBudget { .. } => {
            crate::Error::from(NodeDbError::program_limit_exceeded(e.to_string()))
        }
        ZoneFrameError::OutOfDomain { .. }
        | ZoneFrameError::EmptyZone { .. }
        | ZoneFrameError::Crs { .. } => crate::Error::DataException {
            detail: e.to_string(),
        },
    }
}

/// A rounded zone edge as an INT64 bound. A bound past `i64` clamps to it.
fn int_bound(func: &str, v: f64) -> crate::Result<i64> {
    if !v.is_finite() {
        return Err(crate::Error::DataException {
            detail: format!("{func}: zone extent {v} is not finite"),
        });
    }
    // `as` saturates a finite value at the `i64` limits.
    Ok(v as i64)
}

/// `[min_x, min_y, max_x, max_y]` over every exterior ring, or `None` when
/// no ring holds a position.
fn zone_bbox(polygons: &[ZonePolygon]) -> Option<[f64; 4]> {
    let mut points = polygons.iter().flat_map(|p| p.exterior.iter());
    let first = points.next()?;
    let mut b = [first[0], first[1], first[0], first[1]];
    for p in points {
        b[0] = b[0].min(p[0]);
        b[1] = b[1].min(p[1]);
        b[2] = b[2].max(p[0]);
        b[3] = b[3].max(p[1]);
    }
    Some(b)
}

/// Intersect `range` with `[lo, hi]`. The bounds share the dim's type.
fn narrow(range: &mut Option<DimRange>, lo: DomainBound, hi: DomainBound) {
    *range = Some(match range.take() {
        None => DimRange::new(lo, hi),
        Some(r) => DimRange::new(
            if lo > r.lo { lo } else { r.lo },
            if hi < r.hi { hi } else { r.hi },
        ),
    });
}

#[cfg(test)]
#[path = "region_tests.rs"]
mod tests;
