// SPDX-License-Identifier: Apache-2.0

//! 3D distance between geometries in Cartesian metres.
//!
//! Every position maps to Cartesian metres first: a projected CRS scales x
//! and y by its unit and keeps Z, a geographic CRS goes to Earth-centred
//! (ECEF) coordinates on its ellipsoid with Z as ellipsoidal height. A
//! missing Z is 0. A polygon is a planar surface that fits its exterior ring,
//! as PostGIS `ST_3DDistance` treats it.

use nodedb_types::geometry::{Geometry, SridGeometry, point_in_polygon};

/// Twice the area of a ring relative to its squared extent, under which the
/// ring counts as a line.
const FLAT_EPS: f64 = 1e-12;

/// Maps one position (x, y, z) to Cartesian metres.
pub(crate) type ToCartesian<'a> = &'a dyn Fn([f64; 2], f64) -> [f64; 3];

/// One polygon with a plane. A degenerate polygon has none, and measures by
/// its boundary alone.
struct Surface {
    /// A point on the plane.
    origin: [f64; 3],
    /// The unit normal of the plane.
    normal: [f64; 3],
    /// The rings without the axis the normal is longest along. Containment
    /// runs in these two axes, so a vertical polygon keeps its area.
    rings: Vec<Vec<[f64; 2]>>,
    dropped_axis: usize,
}

impl Surface {
    /// The surface of a polygon with these 3D rings, exterior first.
    fn new(rings: &[Vec<[f64; 3]>]) -> Option<Self> {
        let (origin, normal) = plane_of(rings.first()?)?;
        let dropped_axis = (0..3).max_by(|a, b| normal[*a].abs().total_cmp(&normal[*b].abs()))?;
        Some(Self {
            origin,
            normal,
            rings: rings
                .iter()
                .map(|ring| ring.iter().map(|p| flatten(*p, dropped_axis)).collect())
                .collect(),
            dropped_axis,
        })
    }

    /// Signed distance from `p` to the plane.
    fn height(&self, p: [f64; 3]) -> f64 {
        dot(sub(p, self.origin), self.normal)
    }

    /// Whether `p`, a point on the plane, lies inside the polygon and outside
    /// its holes. The edges measure a point on a ring, so its side is open.
    fn covers(&self, p: [f64; 3]) -> bool {
        let [x, y] = flatten(p, self.dropped_axis);
        let Some((exterior, holes)) = self.rings.split_first() else {
            return false;
        };
        point_in_polygon(x, y, exterior) && !holes.iter().any(|hole| point_in_polygon(x, y, hole))
    }
}

/// `p` without its `dropped` axis.
fn flatten(p: [f64; 3], dropped: usize) -> [f64; 2] {
    match dropped {
        0 => [p[1], p[2]],
        1 => [p[0], p[2]],
        _ => [p[0], p[1]],
    }
}

/// A geometry as 3D edges, 3D vertices and surfaces.
#[derive(Default)]
struct Parts3 {
    segments: Vec<([f64; 3], [f64; 3])>,
    vertices: Vec<[f64; 3]>,
    surfaces: Vec<Surface>,
}

struct Builder<'a> {
    g: &'a SridGeometry,
    to_xyz: ToCartesian<'a>,
    index: usize,
    parts: Parts3,
}

impl Builder<'_> {
    fn next(&mut self, c: [f64; 2]) -> [f64; 3] {
        let (z, _) = self.g.ordinates().at(self.index);
        self.index += 1;
        let p = (self.to_xyz)(c, z.unwrap_or(0.0));
        self.parts.vertices.push(p);
        p
    }

    fn path(&mut self, coords: &[[f64; 2]], close: bool) -> Vec<[f64; 3]> {
        let points: Vec<[f64; 3]> = coords.iter().map(|c| self.next(*c)).collect();
        match points.as_slice() {
            [] => {}
            [only] => self.parts.segments.push((*only, *only)),
            _ => {
                self.parts
                    .segments
                    .extend(points.windows(2).map(|w| (w[0], w[1])));
                if close && let (Some(first), Some(last)) = (points.first(), points.last()) {
                    self.parts.segments.push((*last, *first));
                }
            }
        }
        points
    }

    fn polygon(&mut self, rings: &[Vec<[f64; 2]>]) {
        let rings: Vec<Vec<[f64; 3]>> = rings.iter().map(|ring| self.path(ring, true)).collect();
        self.parts.surfaces.extend(Surface::new(&rings));
    }

    fn geometry(&mut self, geom: &Geometry) {
        match geom {
            Geometry::Point { .. } if geom.is_empty() => {}
            Geometry::Point { coordinates } => {
                let p = self.next(*coordinates);
                self.parts.segments.push((p, p));
            }
            Geometry::MultiPoint { coordinates } => {
                for c in coordinates {
                    let p = self.next(*c);
                    self.parts.segments.push((p, p));
                }
            }
            Geometry::LineString { coordinates } => {
                self.path(coordinates, false);
            }
            Geometry::MultiLineString { coordinates } => {
                for line in coordinates {
                    self.path(line, false);
                }
            }
            Geometry::Polygon { coordinates } => self.polygon(coordinates),
            Geometry::MultiPolygon { coordinates } => {
                for rings in coordinates {
                    self.polygon(rings);
                }
            }
            Geometry::GeometryCollection { geometries } => {
                for member in geometries {
                    self.geometry(member);
                }
            }
        }
    }
}

fn parts_of(g: &SridGeometry, to_xyz: ToCartesian<'_>) -> Parts3 {
    let mut builder = Builder {
        g,
        to_xyz,
        index: 0,
        parts: Parts3::default(),
    };
    builder.geometry(g.geometry());
    builder.parts
}

/// Minimum 3D distance between two geometries, metres. Infinite when
/// either is EMPTY.
pub(crate) fn distance_3d(a: &SridGeometry, b: &SridGeometry, to_xyz: ToCartesian<'_>) -> f64 {
    let pa = parts_of(a, to_xyz);
    let pb = parts_of(b, to_xyz);
    if pa.segments.is_empty() || pb.segments.is_empty() {
        return f64::INFINITY;
    }
    let mut best = f64::INFINITY;
    for &(a1, a2) in &pa.segments {
        for &(b1, b2) in &pb.segments {
            best = best.min(segment_segment(a1, a2, b1, b2));
        }
    }
    if pierces(&pa, &pb) || pierces(&pb, &pa) {
        return 0.0;
    }
    best.min(surface_distance(&pa, &pb))
        .min(surface_distance(&pb, &pa))
}

/// Whether an edge of `edges` passes through the inside of a surface of
/// `surfaces`.
fn pierces(surfaces: &Parts3, edges: &Parts3) -> bool {
    surfaces.surfaces.iter().any(|surface| {
        edges.segments.iter().any(|(a, b)| {
            let (da, db) = (surface.height(*a), surface.height(*b));
            // An edge that ends on the plane measures by its vertex.
            da * db < 0.0 && surface.covers(add(*a, scale(sub(*b, *a), da / (da - db))))
        })
    })
}

/// Least distance from a vertex of `points` to a surface of `surfaces` that
/// holds the vertex's foot on its plane.
fn surface_distance(surfaces: &Parts3, points: &Parts3) -> f64 {
    let mut best = f64::INFINITY;
    for surface in &surfaces.surfaces {
        for p in &points.vertices {
            let height = surface.height(*p);
            if surface.covers(sub(*p, scale(surface.normal, height))) {
                best = best.min(height.abs());
            }
        }
    }
    best
}

/// The plane that fits `ring`, as its centre and unit normal. `None` for a
/// ring with no area, or with coordinates too large to square.
///
/// The normal is the sum of the cross products of every edge. Its length is
/// twice the area. Vertices on one line add nothing to it, so they do not turn
/// the plane by the rounding of their coordinates.
fn plane_of(ring: &[[f64; 3]]) -> Option<([f64; 3], [f64; 3])> {
    let first = *ring.first()?;
    let at: Vec<[f64; 3]> = ring.iter().map(|p| sub(*p, first)).collect();
    let normal = at
        .windows(2)
        .fold([0.0; 3], |sum, w| add(sum, cross(w[0], w[1])));
    let len = norm(normal);
    let extent = at.iter().map(|p| norm(*p)).fold(0.0, f64::max);
    // Each coordinate is off by its rounding, over the length of the ring.
    let rounding = 8.0 * f64::EPSILON * ring.iter().map(|p| norm(*p)).fold(0.0, f64::max);
    if !len.is_finite() || len <= FLAT_EPS * extent * extent + rounding * extent {
        return None;
    }
    let open = match at.split_last() {
        Some((last, rest)) if !rest.is_empty() && *last == [0.0; 3] => rest,
        _ => at.as_slice(),
    };
    let sum = open.iter().fold([0.0; 3], |sum, p| add(sum, *p));
    let centre = add(first, scale(sum, 1.0 / open.len() as f64));
    Some((centre, scale(normal, 1.0 / len)))
}

/// Total 3D length of every linear component, metres.
pub(crate) fn length_3d(g: &SridGeometry, to_xyz: ToCartesian<'_>) -> f64 {
    let mut index = 0usize;
    let mut point = |c: [f64; 2]| {
        let (z, _) = g.ordinates().at(index);
        index += 1;
        to_xyz(c, z.unwrap_or(0.0))
    };
    let mut total = 0.0;
    walk_lines(g.geometry(), &mut |coords, linear| {
        let points: Vec<[f64; 3]> = coords.iter().map(|c| point(*c)).collect();
        if linear {
            total += points
                .windows(2)
                .map(|w| norm(sub(w[1], w[0])))
                .sum::<f64>();
        }
    });
    total
}

/// Visit every coordinate path in traversal order, flagging the linear
/// ones. Points and rings are visited so the Z index stays aligned.
fn walk_lines(geom: &Geometry, f: &mut dyn FnMut(&[[f64; 2]], bool)) {
    match geom {
        Geometry::Point { .. } if geom.is_empty() => {}
        Geometry::Point { coordinates } => f(std::slice::from_ref(coordinates), false),
        Geometry::MultiPoint { coordinates } => f(coordinates, false),
        Geometry::LineString { coordinates } => f(coordinates, true),
        Geometry::MultiLineString { coordinates } => {
            coordinates.iter().for_each(|line| f(line, true));
        }
        Geometry::Polygon { coordinates } => coordinates.iter().for_each(|ring| f(ring, false)),
        Geometry::MultiPolygon { coordinates } => {
            coordinates.iter().flatten().for_each(|ring| f(ring, false))
        }
        Geometry::GeometryCollection { geometries } => {
            geometries.iter().for_each(|member| walk_lines(member, f));
        }
    }
}

/// Distance between segments p1–q1 and p2–q2 (Ericson, Real-Time Collision
/// Detection, 5.1.9).
fn segment_segment(p1: [f64; 3], q1: [f64; 3], p2: [f64; 3], q2: [f64; 3]) -> f64 {
    let d1 = sub(q1, p1);
    let d2 = sub(q2, p2);
    let r = sub(p1, p2);
    let a = dot(d1, d1);
    let e = dot(d2, d2);
    let f = dot(d2, r);
    let tiny = f64::EPSILON;
    let (s, t) = if a <= tiny && e <= tiny {
        (0.0, 0.0)
    } else if a <= tiny {
        (0.0, (f / e).clamp(0.0, 1.0))
    } else {
        let c = dot(d1, r);
        if e <= tiny {
            ((-c / a).clamp(0.0, 1.0), 0.0)
        } else {
            let b = dot(d1, d2);
            let denom = a * e - b * b;
            let mut s = if denom > tiny {
                ((b * f - c * e) / denom).clamp(0.0, 1.0)
            } else {
                0.0
            };
            let mut t = (b * s + f) / e;
            if t < 0.0 {
                t = 0.0;
                s = (-c / a).clamp(0.0, 1.0);
            } else if t > 1.0 {
                t = 1.0;
                s = ((b - c) / a).clamp(0.0, 1.0);
            }
            (s, t)
        }
    };
    let c1 = add(p1, scale(d1, s));
    let c2 = add(p2, scale(d2, t));
    norm(sub(c1, c2))
}

fn sub(a: [f64; 3], b: [f64; 3]) -> [f64; 3] {
    [a[0] - b[0], a[1] - b[1], a[2] - b[2]]
}

fn add(a: [f64; 3], b: [f64; 3]) -> [f64; 3] {
    [a[0] + b[0], a[1] + b[1], a[2] + b[2]]
}

fn scale(a: [f64; 3], k: f64) -> [f64; 3] {
    [a[0] * k, a[1] * k, a[2] * k]
}

fn dot(a: [f64; 3], b: [f64; 3]) -> f64 {
    a[0] * b[0] + a[1] * b[1] + a[2] * b[2]
}

fn cross(a: [f64; 3], b: [f64; 3]) -> [f64; 3] {
    [
        a[1] * b[2] - a[2] * b[1],
        a[2] * b[0] - a[0] * b[2],
        a[0] * b[1] - a[1] * b[0],
    ]
}

fn norm(a: [f64; 3]) -> f64 {
    dot(a, a).sqrt()
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_types::geometry::{Ordinates, Srid};

    fn planar(c: [f64; 2], z: f64) -> [f64; 3] {
        [c[0], c[1], z]
    }

    fn with_z(g: Geometry, z: Vec<f64>) -> SridGeometry {
        SridGeometry::with_ordinates(Srid::WGS84, g, Ordinates::new(Some(z), None)).unwrap()
    }

    #[test]
    fn points_measure_the_3d_chord() {
        let a = with_z(Geometry::point(0.0, 0.0), vec![0.0]);
        let b = with_z(Geometry::point(3.0, 0.0), vec![4.0]);
        assert!((distance_3d(&a, &b, &planar) - 5.0).abs() < 1e-12);
    }

    #[test]
    fn point_above_a_polygon_measures_to_its_plane() {
        let square = with_z(
            Geometry::polygon(vec![vec![
                [0.0, 0.0],
                [10.0, 0.0],
                [10.0, 10.0],
                [0.0, 10.0],
                [0.0, 0.0],
            ]]),
            vec![2.0; 5],
        );
        let above = with_z(Geometry::point(5.0, 5.0), vec![9.0]);
        assert!((distance_3d(&square, &above, &planar) - 7.0).abs() < 1e-12);
    }

    /// A closed ring of 3D positions.
    fn ring(points: &[[f64; 3]]) -> SridGeometry {
        let closed: Vec<[f64; 3]> = points.iter().chain(points.first()).copied().collect();
        with_z(
            Geometry::polygon(vec![closed.iter().map(|p| [p[0], p[1]]).collect()]),
            closed.iter().map(|p| p[2]).collect(),
        )
    }

    fn line(a: [f64; 3], b: [f64; 3]) -> SridGeometry {
        with_z(
            Geometry::line_string(vec![[a[0], a[1]], [b[0], b[1]]]),
            vec![a[2], b[2]],
        )
    }

    fn assert_distance(a: &SridGeometry, b: &SridGeometry, expected: f64) {
        for (a, b) in [(a, b), (b, a)] {
            let d = distance_3d(a, b, &planar);
            assert!((d - expected).abs() < 1e-9, "{d} is not {expected}");
        }
    }

    #[test]
    fn an_edge_through_a_surface_measures_zero() {
        let floor = ring(&[
            [0.0, 0.0, 0.0],
            [10.0, 0.0, 0.0],
            [10.0, 10.0, 0.0],
            [0.0, 10.0, 0.0],
        ]);
        assert_distance(&floor, &line([5.0, 5.0, -3.0], [5.0, 5.0, 4.0]), 0.0);
        assert_distance(&floor, &line([5.0, 5.0, 1.0], [5.0, 5.0, 4.0]), 1.0);
        assert_distance(&floor, &line([12.0, 5.0, -3.0], [12.0, 5.0, 4.0]), 2.0);
    }

    #[test]
    fn a_vertical_surface_keeps_its_height() {
        let wall = ring(&[
            [0.0, 0.0, 0.0],
            [10.0, 0.0, 0.0],
            [10.0, 0.0, 10.0],
            [0.0, 0.0, 10.0],
        ]);
        assert_distance(&wall, &line([5.0, -1.0, 5.0], [5.0, 1.0, 5.0]), 0.0);
        assert_distance(&wall, &line([5.0, -1.0, 20.0], [5.0, 1.0, 20.0]), 10.0);
        let point = |p: [f64; 3]| with_z(Geometry::point(p[0], p[1]), vec![p[2]]);
        assert_distance(&wall, &point([5.0, 0.0, 20.0]), 10.0);
        assert_distance(&wall, &point([5.0, 4.0, 5.0]), 4.0);
    }

    /// The first three vertices of the wall lie on one line, up to the
    /// rounding of coordinates of this size.
    #[test]
    fn a_wall_that_starts_with_collinear_vertices_keeps_its_plane() {
        let wall = ring(&[
            [500_010.1, 4_000_020.3, 0.0],
            [500_020.2, 4_000_040.6, 0.0],
            [500_030.3, 4_000_060.9, 0.0],
            [500_030.3, 4_000_060.9, 10.0],
            [500_010.1, 4_000_020.3, 10.0],
        ]);
        let through = line([500_000.2, 4_000_050.6, 5.0], [500_040.2, 4_000_030.6, 5.0]);
        assert_distance(&wall, &through, 0.0);
    }

    #[test]
    fn a_ring_with_no_area_measures_by_its_boundary() {
        let flat = ring(&[
            [500_010.1, 4_000_020.3, 0.0],
            [500_020.2, 4_000_040.6, 0.0],
            [500_030.3, 4_000_060.9, 0.0],
        ]);
        let above = with_z(Geometry::point(500_020.2, 4_000_040.6), vec![3.0]);
        assert_distance(&flat, &above, 3.0);
        assert!(plane_of(&[[1.0, 2.0, 3.0]; 4]).is_none());
        assert!(plane_of(&[]).is_none());
        let huge = [[0.0; 3], [1e80, 0.0, 0.0], [1e80, 1e80, 0.0], [0.0; 3]];
        assert!(plane_of(&huge).is_none());
    }

    #[test]
    fn an_edge_through_a_hole_measures_to_its_rim() {
        let square = |lo: f64, hi: f64| vec![[lo, lo], [hi, lo], [hi, hi], [lo, hi], [lo, lo]];
        let frame = with_z(
            Geometry::polygon(vec![square(0.0, 10.0), square(3.0, 7.0)]),
            vec![0.0; 10],
        );
        assert_distance(&frame, &line([5.0, 5.0, -3.0], [5.0, 5.0, 4.0]), 2.0);
        assert_distance(&frame, &line([1.0, 5.0, -3.0], [1.0, 5.0, 4.0]), 0.0);
    }

    #[test]
    fn crossing_segments_at_different_heights() {
        let a = with_z(
            Geometry::line_string(vec![[-1.0, 0.0], [1.0, 0.0]]),
            vec![0.0, 0.0],
        );
        let b = with_z(
            Geometry::line_string(vec![[0.0, -1.0], [0.0, 1.0]]),
            vec![3.0, 3.0],
        );
        assert!((distance_3d(&a, &b, &planar) - 3.0).abs() < 1e-12);
    }

    #[test]
    fn length_counts_z() {
        let line = with_z(
            Geometry::line_string(vec![[0.0, 0.0], [3.0, 0.0], [3.0, 0.0]]),
            vec![0.0, 4.0, 10.0],
        );
        assert!((length_3d(&line, &planar) - 11.0).abs() < 1e-12);
    }
}
