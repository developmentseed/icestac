//! Validity of stored Item geometry, shared by write admission and search.
//!
//! Writes and searches must apply the same rule. Otherwise write could accept a
//! geometry that a later search cannot evaluate.

use geo::{Geometry, Validation};
use geo_traits::to_geo::{ToGeoGeometry, ToGeoPoint};
use geo_traits::{
    CoordTrait, GeometryCollectionTrait, GeometryTrait, GeometryType as Shape, LineStringTrait,
    MultiPointTrait, MultiPolygonTrait, PolygonTrait,
};
use wkb::error::WkbError;
use wkb::reader::{Wkb, read_wkb};

/// Why stored geometry WKB cannot be evaluated.
#[derive(Debug, thiserror::Error)]
pub(crate) enum InvalidWkb {
    #[error("malformed geometry WKB: {0}")]
    Malformed(WkbError),
    #[error("trailing geometry WKB bytes")]
    Trailing,
    #[error("invalid geometry ring")]
    Ring,
    #[error("{0}")]
    Invalid(String),
}

impl InvalidWkb {
    /// A fixed reason for rejecting the value at admission.
    pub(crate) fn reason(&self) -> &'static str {
        match self {
            Self::Malformed(_) => "malformed WKB geometry",
            Self::Trailing => "trailing bytes after the WKB geometry",
            Self::Ring => "polygon ring is not closed or has fewer than 4 coordinates",
            Self::Invalid(_) => {
                "invalid geometry, such as a self-intersecting ring or a non-finite coordinate"
            }
        }
    }
}

/// Parse and validate one geometry, returning its nonempty parts.
///
/// Every part is validated, including empty points inside collections, which
/// are skipped rather than failing their whole collection.
pub(crate) fn valid_parts(bytes: &[u8]) -> Result<Vec<Geometry>, InvalidWkb> {
    let wkb = read_wkb(bytes).map_err(InvalidWkb::Malformed)?;
    if wkb.buf().len() != bytes.len() {
        return Err(InvalidWkb::Trailing);
    }
    let mut parts = Vec::new();
    collect(&wkb, &mut parts)?;
    Ok(parts)
}

fn collect(wkb: &Wkb<'_>, parts: &mut Vec<Geometry>) -> Result<(), InvalidWkb> {
    // A single empty point makes try_to_geometry return None for the
    // entire collection, so recurse into collections and multipoints.
    match wkb.as_type() {
        Shape::GeometryCollection(collection) => {
            for child in collection.geometries() {
                collect(child, parts)?;
            }
            return Ok(());
        }
        Shape::MultiPoint(points) => {
            for point in points.points().filter_map(|p| p.try_to_point()) {
                let point = Geometry::Point(point);
                point
                    .check_validation()
                    .map_err(|error| InvalidWkb::Invalid(error.to_string()))?;
                parts.push(point);
            }
            return Ok(());
        }
        Shape::Polygon(polygon) => check_rings(polygon)?,
        Shape::MultiPolygon(multi) => {
            for polygon in multi.polygons() {
                check_rings(polygon)?;
            }
        }
        _ => (),
    }
    if let Some(shape) = wkb.try_to_geometry() {
        shape
            .check_validation()
            .map_err(|error| InvalidWkb::Invalid(error.to_string()))?;
        parts.push(shape);
    }
    Ok(())
}

// geo-types closes a ring on construction. Don't silently repair stored WKB.
fn check_rings(polygon: impl PolygonTrait<T = f64>) -> Result<(), InvalidWkb> {
    for ring in polygon.exterior().into_iter().chain(polygon.interiors()) {
        let mut coords = ring.coords();
        if ring.num_coords() < 4
            || coords.next().map(|p| p.x_y()) != coords.next_back().map(|p| p.x_y())
        {
            return Err(InvalidWkb::Ring);
        }
    }
    Ok(())
}
