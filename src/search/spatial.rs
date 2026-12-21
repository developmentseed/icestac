use arrow_array::{BooleanArray, LargeBinaryArray, RecordBatch};
use arrow_select::filter::filter_record_batch;
use geo::{BoundingRect, Coord, Geometry, Intersects, Line, Point, Rect, Validation};
use geo_traits::to_geo::{ToGeoGeometry, ToGeoPoint};
use geo_traits::{
    CoordTrait, GeometryCollectionTrait, GeometryTrait, GeometryType as Shape, LineStringTrait,
    MultiPointTrait, MultiPolygonTrait, PolygonTrait,
};
use geojson::{GeometryValue, Position};
use iceberg::scan::FileScanTask;
use iceberg::spec::{Datum, GeometryType, PrimitiveLiteral, PrimitiveType, Schema, Type};
use stac::Bbox;
use wkb::reader::{Wkb, read_wkb};

use super::{SearchSpatial, execution_error};
use crate::{Error, Result};

pub(super) struct SpatialQuery {
    field_id: i32,
    // A wrapped bbox has two parts. Keep their envelopes separate for pruning.
    parts: Vec<(Geometry, Rect)>,
}

impl SpatialQuery {
    pub(super) fn new(input: SearchSpatial, schema: &Schema) -> Result<Self> {
        let field = schema
            .field_by_name("geometry")
            .ok_or_else(|| Error::UnknownSearchField("geometry".into()))?;
        if *field.field_type != Type::Primitive(PrimitiveType::Geometry(GeometryType::default())) {
            return Err(Error::UnsupportedSearch(
                "expected planar CRS84 geometry".into(),
            ));
        }
        let invalid = Error::InvalidSearchInput {
            field: "spatial",
            reason: "expected a valid, nonempty 2D CRS84 geometry or bbox",
        };
        let shapes = match input {
            SearchSpatial::Bbox(Bbox::TwoDimensional([west, south, east, north])) => {
                if !valid_xy(west, south) || !valid_xy(east, north) || south > north {
                    return Err(invalid);
                }
                let window = |left, right| {
                    let a = Coord { x: left, y: south };
                    let b = Coord { x: right, y: north };
                    if a == b {
                        Geometry::Point(Point(a))
                    } else if left == right || south == north {
                        Geometry::Line(Line::new(a, b))
                    } else {
                        Geometry::Rect(Rect::new(a, b))
                    }
                };
                if west > east {
                    vec![window(west, 180.), window(-180., east)]
                } else {
                    vec![window(west, east)]
                }
            }
            SearchSpatial::Bbox(_) => return Err(invalid),
            SearchSpatial::Intersects(input) => {
                if !valid_coordinates(&input.value) {
                    return Err(invalid);
                }
                let Ok(shape) = Geometry::<f64>::try_from(&input.value) else {
                    return Err(invalid);
                };
                if !shape.is_valid() {
                    return Err(invalid);
                }
                vec![shape]
            }
        };
        let mut parts = Vec::new();
        for shape in shapes {
            let Some(envelope) = shape.bounding_rect() else {
                return Err(invalid);
            };
            parts.push((shape, envelope));
        }
        Ok(Self {
            field_id: field.id,
            parts,
        })
    }

    pub(super) fn candidate(&self, task: &FileScanTask) -> bool {
        let Some(stats) = task.column_stats() else {
            return true;
        };
        let Some(lo) = stats.lower_bounds().get(&self.field_id).and_then(bound) else {
            return true;
        };
        let Some(hi) = stats.upper_bounds().get(&self.field_id).and_then(bound) else {
            return true;
        };
        if lo.x > hi.x || lo.y > hi.y {
            return true;
        }
        let extent = Rect::new(lo, hi);
        self.parts
            .iter()
            .any(|(_, envelope)| envelope.intersects(&extent))
    }

    pub(super) fn filter(&self, batch: RecordBatch) -> Result<RecordBatch> {
        let values = batch
            .column_by_name("geometry")
            .and_then(|array| array.as_any().downcast_ref::<LargeBinaryArray>())
            .ok_or_else(|| Error::UnsupportedSearch("expected native geometry WKB".into()))?;
        let mut mask = BooleanArray::builder(batch.num_rows());
        for bytes in values {
            let Some(bytes) = bytes else {
                mask.append_value(false);
                continue;
            };
            let wkb = read_wkb(bytes).map_err(execution_error)?;
            if wkb.buf().len() != bytes.len() {
                return Err(Error::SearchExecution("trailing geometry WKB bytes".into()));
            }
            mask.append_value(self.intersects(&wkb)?);
        }
        filter_record_batch(&batch, &mask.finish()).map_err(execution_error)
    }

    fn intersects(&self, wkb: &Wkb<'_>) -> Result<bool> {
        // A single empty point makes try_to_geometry return None for the
        // entire collection. Keep its siblings, and validate even after a hit.
        match wkb.as_type() {
            Shape::GeometryCollection(collection) => {
                let mut hit = false;
                for child in collection.geometries() {
                    hit |= self.intersects(child)?;
                }
                return Ok(hit);
            }
            Shape::MultiPoint(points) => {
                let mut hit = false;
                for point in points.points().filter_map(|p| p.try_to_point()) {
                    point.check_validation().map_err(execution_error)?;
                    hit |= self.parts.iter().any(|(query, _)| point.intersects(query));
                }
                return Ok(hit);
            }
            Shape::Polygon(polygon) => check_rings(polygon)?,
            Shape::MultiPolygon(multi) => {
                for polygon in multi.polygons() {
                    check_rings(polygon)?;
                }
            }
            _ => (),
        }
        let Some(shape) = wkb.try_to_geometry() else {
            return Ok(false);
        };
        shape.check_validation().map_err(execution_error)?;
        Ok(self.parts.iter().any(|(query, _)| shape.intersects(query)))
    }
}

// geo-types closes a ring on construction. Don't silently repair stored WKB.
fn check_rings(polygon: impl PolygonTrait<T = f64>) -> Result<()> {
    for ring in polygon.exterior().into_iter().chain(polygon.interiors()) {
        let mut coords = ring.coords();
        if ring.num_coords() < 4
            || coords.next().map(|p| p.x_y()) != coords.next_back().map(|p| p.x_y())
        {
            return Err(Error::SearchExecution("invalid geometry ring".into()));
        }
    }
    Ok(())
}

// The pinned Iceberg writer stores each XY bound as two little-endian doubles, not WKB.
fn bound(value: &Datum) -> Option<Coord> {
    if value.data_type() != &PrimitiveType::Geometry(GeometryType::default()) {
        return None;
    }
    let PrimitiveLiteral::Binary(bytes) = value.literal() else {
        return None;
    };
    let (x, y) = bytes.split_at_checked(8)?;
    let x = f64::from_le_bytes(x.try_into().ok()?);
    let y = f64::from_le_bytes(y.try_into().ok()?);
    (x.is_finite() && y.is_finite()).then_some(Coord { x, y })
}

fn valid_xy(x: f64, y: f64) -> bool {
    (-180.0..=180.0).contains(&x) && (-90.0..=90.0).contains(&y)
}

// Check before conversion: geo-types drops Z and closes open polygon rings.
fn valid_coordinates(value: &GeometryValue) -> bool {
    use GeometryValue::*;
    let point = |p: &Position| matches!(p.as_slice(), [x, y] if valid_xy(*x, *y));
    let line = |l: &Vec<Position>| l.len() >= 2 && l.iter().all(point);
    let polygon = |p: &Vec<Vec<Position>>| {
        !p.is_empty()
            && p.iter()
                .all(|r| r.len() >= 4 && r.first() == r.last() && line(r))
    };
    match value {
        Point { coordinates } => point(coordinates),
        MultiPoint { coordinates } => !coordinates.is_empty() && coordinates.iter().all(point),
        LineString { coordinates } => line(coordinates),
        MultiLineString { coordinates } => !coordinates.is_empty() && coordinates.iter().all(line),
        Polygon { coordinates } => polygon(coordinates),
        MultiPolygon { coordinates } => !coordinates.is_empty() && coordinates.iter().all(polygon),
        GeometryCollection { geometries } => {
            !geometries.is_empty() && geometries.iter().all(|g| valid_coordinates(&g.value))
        }
    }
}
