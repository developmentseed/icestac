//! Convert STAC JSON objects to and from rows of the committed table schema.
//!
//! Each row starts as the JSON object that `stac` serializes. A column takes
//! the member with its name when that member has the column's shape. Whatever
//! is left goes into the `content` VARIANT of the same object, so decoding can
//! merge it back at its original level.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, Float64Array, LargeBinaryArray, ListArray, RecordBatch, StringArray,
    StructArray, TimestampMicrosecondArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_cast::cast;
use arrow_schema::{ArrowError, DataType, Field, Fields, SchemaRef, TimeUnit};
use chrono::DateTime;
use parquet_variant_compute::{json_to_variant, variant_to_json};
use serde_json::{Map, Value};

use crate::{Error, Result};

/// One STAC object, or one link or provider inside it.
pub(super) type Object = Map<String, Value>;

/// The name of the VARIANT member that holds fields without their own column.
const CONTENT: &str = "content";

/// Columns derived from a Collection's extent. They are query aids, so
/// decoding ignores them and reads the original extent from `content`.
const DERIVED: [&str; 4] = ["geometry", "bbox", "start_datetime", "end_datetime"];

/// Build one batch in the committed Arrow `schema` from STAC objects.
pub(super) fn encode(schema: &SchemaRef, mut rows: Vec<Object>) -> Result<RecordBatch> {
    // Read extents first: the loop below moves members out of each row.
    let extents: Vec<Extent> = rows.iter().map(Extent::derive).collect();
    let mut columns = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let name = field.name().as_str();
        let failed = arrow_failure(name);
        let column: ArrayRef = match (name, field.data_type()) {
            ("geometry", ty) => {
                let wkb = extents.iter().map(|extent| extent.polygon());
                let wkb: ArrayRef = Arc::new(LargeBinaryArray::from_iter(wkb));
                cast(&wkb, ty).map_err(failed)?
            }
            ("bbox", DataType::Struct(fields)) => {
                let side = |i: usize| -> ArrayRef {
                    Arc::new(Float64Array::from_iter(
                        extents.iter().map(|extent| extent.bbox.and_then(|b| b[i])),
                    ))
                };
                let valid: Vec<bool> = extents.iter().map(|e| e.bbox.is_some()).collect();
                Arc::new(
                    StructArray::try_new(
                        fields.clone(),
                        (0..6).map(side).collect(),
                        Some(NullBuffer::from(valid)),
                    )
                    .map_err(failed)?,
                )
            }
            ("start_datetime" | "end_datetime", DataType::Timestamp(TimeUnit::Microsecond, tz)) => {
                let end = usize::from(name == "end_datetime");
                Arc::new(
                    TimestampMicrosecondArray::from_iter(extents.iter().map(|e| e.interval[end]))
                        .with_timezone_opt(tz.clone()),
                )
            }
            ("summaries" | "assets" | "item_assets", ty) => {
                let objects = rows.iter_mut().map(|row| take(row, name, Value::is_object));
                variant(name, ty, objects)?
            }
            // `content` is the last column, so every typed member is gone by now.
            _ => column(field, &mut rows)?,
        };
        columns.push(column);
    }
    RecordBatch::try_new(schema.clone(), columns).map_err(arrow_failure("batch"))
}

/// Rebuild the STAC objects of one scanned batch.
pub(super) fn decode(schema: &SchemaRef, batch: &RecordBatch) -> Result<Vec<Object>> {
    let mut members = Vec::new();
    for field in schema.fields() {
        let name = field.name().as_str();
        if DERIVED.contains(&name) {
            continue;
        }
        let column = batch
            .column_by_name(name)
            .ok_or_else(|| Error::MissingField(name.to_owned()))?;
        members.push((name, values(name, column)?));
    }
    Ok(assemble(batch.num_rows(), members))
}

/// Remove and return a member, but only if it has the shape of its column.
/// A member with another shape stays behind and ends up in `content`.
fn take(object: &mut Object, key: &str, fits: impl Fn(&Value) -> bool) -> Option<Value> {
    if object.get(key).is_some_and(fits) {
        object.remove(key)
    } else {
        None
    }
}

fn is_strings(value: &Value) -> bool {
    value
        .as_array()
        .is_some_and(|items| items.iter().all(Value::is_string))
}

/// Build a string, string list, struct list or `content` column by moving the
/// matching member out of every object.
fn column(field: &Field, objects: &mut [Object]) -> Result<ArrayRef> {
    let name = field.name().as_str();
    let failed = arrow_failure(name);
    match field.data_type() {
        DataType::Utf8 => {
            let strings =
                objects
                    .iter_mut()
                    .map(|object| match take(object, name, Value::is_string) {
                        Some(Value::String(string)) => Some(string),
                        _ => None,
                    });
            Ok(Arc::new(StringArray::from_iter(strings)))
        }
        DataType::List(element) => {
            let fits = |value: &Value| match element.data_type() {
                DataType::Struct(fields) => is_structs(fields, value),
                _ => is_strings(value),
            };
            // Flatten every list into one child column, as Arrow stores lists.
            let mut lengths = Vec::with_capacity(objects.len());
            let mut valid = Vec::with_capacity(objects.len());
            let mut items = Vec::new();
            for object in objects {
                let start = items.len();
                let list = take(object, name, fits);
                valid.push(list.is_some());
                if let Some(Value::Array(list)) = list {
                    items.extend(list);
                }
                lengths.push(items.len() - start);
            }
            let child: ArrayRef = match element.data_type() {
                DataType::Utf8 => Arc::new(StringArray::from_iter(
                    items.iter().map(|item| item.as_str()),
                )),
                DataType::Struct(fields) => {
                    let mut members: Vec<Object> = items
                        .into_iter()
                        .filter_map(|item| match item {
                            Value::Object(object) => Some(object),
                            _ => None,
                        })
                        .collect();
                    let children = fields
                        .iter()
                        .map(|field| column(field, &mut members))
                        .collect::<Result<_>>()?;
                    Arc::new(StructArray::try_new(fields.clone(), children, None).map_err(failed)?)
                }
                other => return Err(unsupported(name, other)),
            };
            let list = ListArray::try_new(
                element.clone(),
                OffsetBuffer::from_lengths(lengths),
                child,
                Some(NullBuffer::from(valid)),
            );
            Ok(Arc::new(list.map_err(failed)?))
        }
        ty if name == CONTENT => {
            let rest = objects.iter_mut().map(std::mem::take);
            // A row always has `content`. A link or provider has it only for extras.
            let rest = rest.map(|rest| (!field.is_nullable() || !rest.is_empty()).then_some(rest));
            variant(name, ty, rest.map(|rest| rest.map(Value::Object)))
        }
        other => Err(unsupported(name, other)),
    }
}

/// Whether `value` is a list of objects that carry every required string member.
fn is_structs(fields: &Fields, value: &Value) -> bool {
    let complete = |object: &Object| {
        fields
            .iter()
            .filter(|field| !field.is_nullable())
            .all(|field| object.get(field.name()).is_some_and(Value::is_string))
    };
    value.as_array().is_some_and(|items| {
        items
            .iter()
            .all(|item| item.as_object().is_some_and(complete))
    })
}

/// Encode JSON values as unshredded VARIANT in the committed storage type.
fn variant(
    name: &str,
    ty: &DataType,
    values: impl Iterator<Item = Option<Value>>,
) -> Result<ArrayRef> {
    let json = values
        .map(|value| value.as_ref().map(serde_json::to_string).transpose())
        .collect::<serde_json::Result<StringArray>>()
        .map_err(json_failure(name))?;
    let json: ArrayRef = Arc::new(json);
    let variant: ArrayRef = json_to_variant(&json).map_err(arrow_failure(name))?.into();
    cast(&variant, ty).map_err(arrow_failure(name))
}

/// Decode one column into a JSON value per row, with `None` for nulls.
fn values(name: &str, column: &ArrayRef) -> Result<Vec<Option<Value>>> {
    match column.data_type() {
        DataType::Utf8 => Ok(column
            .as_string::<i32>()
            .iter()
            .map(|string| string.map(Value::from))
            .collect()),
        DataType::List(_) => {
            let list = column.as_list::<i32>();
            // A single edited row may share its child buffers with the entire batch.
            let offsets = list.value_offsets();
            let start = offsets[0] as usize;
            let child = list
                .values()
                .slice(start, offsets[list.len()] as usize - start);
            // Decode only this slice, then split the flattened values by row.
            let mut items: Vec<Value> = match child.data_type() {
                DataType::Struct(fields) => {
                    let children = child.as_struct();
                    let members = fields
                        .iter()
                        .zip(children.columns())
                        .map(|(field, column)| {
                            let name = field.name().as_str();
                            Ok((name, values(name, column)?))
                        })
                        .collect::<Result<_>>()?;
                    let objects = assemble(child.len(), members);
                    objects.into_iter().map(Value::Object).collect()
                }
                _ => values(name, &child)?
                    .into_iter()
                    .map(Option::unwrap_or_default)
                    .collect(),
            };
            // Walk rows backwards so each `split_off` takes that row's tail.
            let mut rows: Vec<Option<Value>> = (0..list.len())
                .rev()
                .map(|row| {
                    let row_items = items.split_off(offsets[row] as usize - start);
                    list.is_valid(row).then_some(Value::Array(row_items))
                })
                .collect();
            rows.reverse();
            Ok(rows)
        }
        _ => variant_to_json(column)
            .map_err(arrow_failure(name))?
            .iter()
            .map(|json| json.map(serde_json::from_str).transpose())
            .collect::<serde_json::Result<_>>()
            .map_err(json_failure(name)),
    }
}

/// Combine decoded columns into objects, merging `content` back at its level.
/// A member of `content` never replaces one that came from a typed column.
fn assemble(rows: usize, members: Vec<(&str, Vec<Option<Value>>)>) -> Vec<Object> {
    let mut objects = vec![Object::new(); rows];
    let mut extras = Vec::new();
    for (name, column) in members {
        if name == CONTENT {
            extras = column;
            continue;
        }
        for (object, value) in objects.iter_mut().zip(column) {
            if let Some(value) = value {
                object.insert(name.to_owned(), value);
            }
        }
    }
    for (object, extra) in objects.iter_mut().zip(extras) {
        if let Some(Value::Object(extra)) = extra {
            for (key, value) in extra {
                object.entry(key).or_insert(value);
            }
        }
    }
    objects
}

/// Query columns derived from the first bounding box and interval of a
/// Collection. Catalogs and unreadable extents leave every column null.
#[derive(Default)]
struct Extent {
    /// `xmin`, `ymin`, `xmax`, `ymax`, then the optional `zmin` and `zmax`.
    bbox: Option<[Option<f64>; 6]>,
    /// Start and end in microseconds since the epoch. Null means open.
    interval: [Option<i64>; 2],
}

impl Extent {
    fn derive(row: &Object) -> Self {
        if row.get("type").and_then(Value::as_str) != Some("Collection") {
            return Self::default();
        }
        let Some(extent) = row.get("extent") else {
            return Self::default();
        };
        let numbers: Option<Vec<f64>> = extent
            .pointer("/spatial/bbox/0")
            .and_then(Value::as_array)
            .and_then(|numbers| numbers.iter().map(Value::as_f64).collect());
        let bbox = match numbers.as_deref() {
            Some(&[xmin, ymin, xmax, ymax]) => {
                Some([Some(xmin), Some(ymin), Some(xmax), Some(ymax), None, None])
            }
            Some(&[xmin, ymin, zmin, xmax, ymax, zmax]) => Some([
                Some(xmin),
                Some(ymin),
                Some(xmax),
                Some(ymax),
                Some(zmin),
                Some(zmax),
            ]),
            _ => None,
        };
        let instant = |path: &str| {
            let text = extent.pointer(path)?.as_str()?;
            Some(DateTime::parse_from_rfc3339(text).ok()?.timestamp_micros())
        };
        Self {
            bbox,
            interval: [
                instant("/temporal/interval/0/0"),
                instant("/temporal/interval/0/1"),
            ],
        }
    }

    /// The box footprint as a little-endian WKB Polygon.
    ///
    /// Null when the box crosses the antimeridian (`xmin > xmax`), has no
    /// area or is not finite: none of those is a simple polygon.
    fn polygon(&self) -> Option<Vec<u8>> {
        let [Some(xmin), Some(ymin), Some(xmax), Some(ymax), ..] = self.bbox? else {
            return None;
        };
        let finite = [xmin, ymin, xmax, ymax].iter().all(|n| n.is_finite());
        if !finite || xmin >= xmax || ymin >= ymax {
            return None;
        }
        // Byte order 1 (little endian), type 3 (Polygon), 1 ring, 5 points.
        let mut wkb = vec![1, 3, 0, 0, 0, 1, 0, 0, 0, 5, 0, 0, 0];
        let ring = [xmin, ymin, xmax, ymin, xmax, ymax, xmin, ymax, xmin, ymin];
        for ordinate in ring {
            wkb.extend(ordinate.to_le_bytes());
        }
        Some(wkb)
    }
}

fn unsupported(name: &str, ty: &DataType) -> Error {
    Error::SchemaMismatch {
        field: name.to_owned(),
        expected: "a string, list, struct list or content column".into(),
        actual: ty.to_string(),
    }
}

fn arrow_failure(field: &str) -> impl Fn(ArrowError) -> Error + Copy + '_ {
    move |source| Error::BatchArrow {
        field: field.to_owned(),
        source,
    }
}

fn json_failure(field: &str) -> impl Fn(serde_json::Error) -> Error + '_ {
    move |source| Error::CatalogJson {
        field: field.to_owned(),
        source,
    }
}
