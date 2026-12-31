//! Bind an Item reader's declaration once, then admit independent Arrow batches.

use std::cmp::Ordering;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, ArrayRef, BooleanArray, ListArray, MapArray, OffsetSizeTrait, RecordBatch, StringArray,
    StructArray, UInt64Array, new_null_array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_cast::{CastOptions, can_cast_types, cast_with_options};
use arrow_schema::extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY};
use arrow_schema::{ArrowError, DataType, Field, FieldRef, Fields, Schema, SchemaRef, TimeUnit};
use arrow_select::{interleave::interleave, nullif::nullif, take::take};
use iceberg::arrow::{arrow_schema_to_schema, arrow_type_to_type, schema_to_arrow_schema};
use iceberg::spec::{PrimitiveType, Schema as IcebergSchema, Type};

use crate::geometry::valid_parts;
use crate::schema::{
    item_field_nullable, logical_type, validate_arrow_names, validate_item_name,
    validate_item_shape,
};
use crate::{Error, Result};

pub(crate) struct Binding {
    declared: SchemaRef,
    storage: SchemaRef,
    columns: Vec<Column>,
    id: usize,
    collection: usize,
    geometry: usize,
    collection_id: String,
}

impl Binding {
    /// Check the stored Item schema without requiring incoming rows or a reader.
    pub(crate) fn validate_committed(committed: &IcebergSchema) -> Result<()> {
        for field in committed.as_struct().fields() {
            validate_item_name(&field.name)?;
            if let Some(nullable) = item_field_nullable(&field.name)
                && field.required == nullable
            {
                return Err(mismatch(
                    &field.name,
                    if nullable { "nullable" } else { "required" },
                    if nullable { "required" } else { "nullable" },
                ));
            }
        }

        // The pin represents oversized Iceberg fixed fields as LargeBinary,
        // which would otherwise erase their fixed-length constraint here.
        for (id, field) in committed.field_id_to_fields() {
            if let Type::Primitive(PrimitiveType::Fixed(size)) = field.field_type.as_ref()
                && i32::try_from(*size).is_err()
            {
                return Err(mismatch(
                    &committed.field_id_to_name_map()[id],
                    "fixed width representable in Arrow",
                    field.field_type.to_string(),
                ));
            }
        }
        let id = validate_item_shape(committed.as_struct())?;
        if !committed.identifier_field_ids().eq([id]) {
            return Err(mismatch(
                "id",
                "the sole Iceberg identifier",
                "different identifier fields",
            ));
        }
        Ok(())
    }

    /// Bind `declared` input to the `committed` table schema. Every row must
    /// carry `collection_id`, which need not match the table name.
    pub(crate) fn new(
        committed: &IcebergSchema,
        declared: SchemaRef,
        collection_id: &str,
    ) -> Result<Self> {
        Self::validate_committed(committed)?;
        for field in declared.fields() {
            validate_item_name(field.name())?;
        }
        validate_arrow_names(&declared)?;
        let storage = Arc::new(schema_to_arrow_schema(committed)?);
        let mut columns = bind_columns(declared.fields(), storage.fields(), "")?;
        // Link semantics follow the bound structure, not diagnostic path text:
        // publisher fields can themselves contain punctuation such as `[]`.
        let links = storage.index_of("links").map_err(arrow_failure("links"))?;
        let Kind::List(element) = &mut columns[links].value.kind else {
            unreachable!("validated links schema is a list")
        };
        element.required = true;
        let Kind::Struct(children) = &mut element.kind else {
            unreachable!("validated links element is a struct")
        };
        for child in children {
            if matches!(child.value.target.name().as_str(), "href" | "rel") {
                child.value.required = true;
            }
        }
        Ok(Self {
            id: storage.index_of("id").map_err(arrow_failure("id"))?,
            collection: storage
                .index_of("collection")
                .map_err(arrow_failure("collection"))?,
            geometry: storage
                .index_of("geometry")
                .map_err(arrow_failure("geometry"))?,
            declared,
            storage,
            columns,
            collection_id: collection_id.to_owned(),
        })
    }

    /// Return the committed Arrow layout, including Iceberg field metadata.
    pub(crate) fn storage_schema(&self) -> SchemaRef {
        Arc::clone(&self.storage)
    }

    pub(crate) fn normalize(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        if batch.schema_ref() != &self.declared {
            return Err(mismatch(
                "<batch>",
                format!("declared schema {:?}", self.declared),
                format!("emitted schema {:?}", batch.schema_ref()),
            ));
        }
        // Arrow also permits batches built with relaxed nested-name checks.
        // Validate array types before using the positions compiled from the schema.
        for (field, array) in self.declared.fields().iter().zip(batch.columns()) {
            if field.data_type() != array.data_type() {
                return Err(mismatch(
                    field.name(),
                    format!("declared array type {:?}", field.data_type()),
                    format!("emitted array type {:?}", array.data_type()),
                ));
            }
        }
        let columns = self
            .columns
            .iter()
            .map(|column| {
                column
                    .value
                    .normalize(batch.column(column.source).as_ref(), None, &|row| row)
            })
            .collect::<Result<Vec<_>>>()?;
        let ids = columns[self.id].as_string::<i32>();
        let collections = columns[self.collection].as_string::<i32>();
        for (row, (id, collection)) in ids.iter().zip(collections.iter()).enumerate() {
            // Required values have already been checked by the column bindings.
            if id == Some("") {
                return Err(invalid("id", row, "empty Item ID"));
            }
            if collection != Some(self.collection_id.as_str()) {
                return Err(invalid(
                    "collection",
                    row,
                    "does not match the expected Collection ID",
                ));
            }
        }
        // Search must be able to evaluate every stored geometry.
        let geometries = columns[self.geometry]
            .as_binary_opt::<i64>()
            .ok_or_else(|| mismatch("geometry", "LargeBinary storage", "other storage"))?;
        for (row, bytes) in geometries.iter().enumerate() {
            if let Some(Err(error)) = bytes.map(valid_parts) {
                return Err(invalid("geometry", row, error.reason()));
            }
        }
        RecordBatch::try_new(Arc::clone(&self.storage), columns).map_err(arrow_failure("<batch>"))
    }
}

struct Column {
    source: usize,
    value: Value,
}

/// Keep unrelated links in order and ensure one backlink per normalized Item.
pub(crate) fn collection_links(batch: RecordBatch, href: &str) -> Result<(RecordBatch, u64)> {
    let fail = arrow_failure("links");
    let schema = batch.schema();
    let index = schema.index_of("links").map_err(fail)?;
    let lists = batch.column(index).as_list::<i32>();
    let DataType::List(element) = lists.data_type() else {
        unreachable!()
    };
    let links = lists.values().as_struct();
    let rels = links.column_by_name("rel").unwrap().as_string::<i32>();
    let hrefs = links.column_by_name("href").unwrap().as_string::<i32>();
    let media = crate::catalog::ICEBERG_ITEMS;
    let types = links
        .column_by_name("type")
        .map(|col| {
            col.as_string_opt::<i32>()
                .ok_or_else(|| mismatch("links.type", "string", col.data_type().to_string()))
        })
        .transpose()?;
    // Interleave existing structs (0) with a single managed struct (1). This
    // preserves extension fields and nulls without rebuilding them as JSON.
    let mut indices = Vec::with_capacity(links.len() + lists.len());
    let mut offsets = Vec::with_capacity(lists.len() + 1);
    offsets.push(0);
    let mut replaced = 0;
    let mut changed = false;
    for pair in lists.value_offsets().windows(2) {
        let mut found = false;
        let mut replace = false;
        for i in pair[0] as usize..pair[1] as usize {
            if links.is_null(i) || rels.is_null(i) || rels.value(i) != "collection" {
                indices.push((0, i));
            } else if found {
                replace = true;
            } else {
                found = true;
                if hrefs.is_valid(i)
                    && hrefs.value(i) == href
                    && types.is_none_or(|t| t.is_valid(i) && t.value(i) == media)
                {
                    indices.push((0, i));
                } else {
                    replace = true;
                    indices.push((1, 0));
                }
            }
        }
        if !found {
            indices.push((1, 0));
        }
        changed |= !found || replace;
        replaced += u64::from(replace);
        offsets.push(
            i32::try_from(indices.len())
                .map_err(|_| fail(ArrowError::ComputeError("too many Item links".into())))?,
        );
    }
    if !changed {
        return Ok((batch, 0));
    }
    let children = links
        .fields()
        .iter()
        .map(|field| {
            let value = match field.name().as_str() {
                "href" => href,
                "rel" => "collection",
                "type" => media,
                _ if field.is_nullable() => return Ok(new_null_array(field.data_type(), 1)),
                name => {
                    return Err(mismatch(
                        &format!("links.{name}"),
                        "nullable for managed links",
                        "required",
                    ));
                }
            };
            Ok(Arc::new(StringArray::from(vec![value])) as ArrayRef)
        })
        .collect::<Result<Vec<_>>>()?;
    let managed = StructArray::try_new(links.fields().clone(), children, None).map_err(fail)?;
    let values = interleave(&[links, &managed], &indices).map_err(fail)?;
    let output = ListArray::try_new(
        element.clone(),
        OffsetBuffer::new(offsets.into()),
        values,
        None,
    )
    .map_err(fail)?;
    let mut columns = batch.columns().to_vec();
    columns[index] = Arc::new(output);
    Ok((
        RecordBatch::try_new(schema, columns).map_err(fail)?,
        replaced,
    ))
}

fn bind_columns(source: &Fields, target: &Fields, prefix: &str) -> Result<Vec<Column>> {
    let columns = target
        .iter()
        .map(|field| {
            let path = format!("{prefix}{}", field.name());
            let (index, actual) = source
                .find(field.name())
                .ok_or_else(|| Error::MissingField(path.clone()))?;
            Ok(Column {
                source: index,
                value: Value::bind(actual, field, path)?,
            })
        })
        .collect::<Result<_>>()?;
    if let Some(field) = source
        .iter()
        .find(|field| target.find(field.name()).is_none())
    {
        return Err(mismatch(
            &format!("{prefix}{}", field.name()),
            "no extra field",
            field.data_type().to_string(),
        ));
    }
    Ok(columns)
}

struct Value {
    path: String,
    target: FieldRef,
    required: bool,
    kind: Kind,
}

enum Kind {
    Struct(Vec<Column>),
    List(Box<Value>),
    Map(Box<Value>),
    Scalar(Option<TimeScale>),
}

impl Value {
    fn bind(source: &Field, target: &FieldRef, path: String) -> Result<Self> {
        let source_type = logical_type(source.data_type());
        let target_type = target.data_type();
        let incompatible = || mismatch(&path, target_type.to_string(), source_type.to_string());
        if source.extension_type_name() != target.extension_type_name() {
            return Err(mismatch(
                &path,
                format!("extension {:?}", target.extension_type_name()),
                format!("extension {:?}", source.extension_type_name()),
            ));
        }
        let kind = match (source_type, target_type) {
            (DataType::Struct(from), DataType::Struct(to)) => {
                Kind::Struct(bind_columns(from, to, &format!("{path}."))?)
            }
            (DataType::List(from) | DataType::LargeList(from), DataType::List(to)) => {
                Kind::List(Box::new(Self::bind(from, to, format!("{path}[]"))?))
            }
            (DataType::Map(from, _), DataType::Map(to, _)) => {
                let (DataType::Struct(from), DataType::Struct(to_fields)) =
                    (from.data_type(), to.data_type())
                else {
                    return Err(incompatible());
                };
                if from.len() != 2 || to_fields.len() != 2 {
                    return Err(incompatible());
                }
                // Arrow Maps define the first child as keys and the second as
                // values. Those wrapper labels are not publisher struct names.
                let columns = from
                    .iter()
                    .zip(to_fields)
                    .enumerate()
                    .map(|(index, (from, to))| {
                        Ok(Column {
                            source: index,
                            value: Self::bind(from, to, format!("{path}.{}", to.name()))?,
                        })
                    })
                    .collect::<Result<_>>()?;
                Kind::Map(Box::new(Self {
                    path: format!("{path}[]"),
                    target: Arc::clone(to),
                    required: !to.is_nullable(),
                    kind: Kind::Struct(columns),
                }))
            }
            // No implicit scalar-to-list, representation-changing composite cast,
            // or list-view/fixed-size-list materialization in this binding.
            (_, DataType::Struct(_) | DataType::List(_) | DataType::Map(_, _)) => {
                return Err(incompatible());
            }
            (DataType::Timestamp(from, from_zone), DataType::Timestamp(to, to_zone)) => {
                match (from_zone, to_zone) {
                    (Some(zone), Some(_)) if !zone.is_empty() => {}
                    (None, None) if from == to => {}
                    _ => return Err(incompatible()),
                }
                Kind::Scalar(TimeScale::between(*from, *to))
            }
            _ => {
                // The Iceberg logical mapping permits e.g. UInt16 -> Int32 and
                // Utf8View -> Utf8, but not Int32 -> Float64 or Date32 -> Int32.
                let schema_error = |source| Error::FieldSchema {
                    field: path.clone(),
                    source: Box::new(source),
                };
                let from = arrow_type_to_type(source_type).map_err(schema_error)?;
                let to = arrow_type_to_type(target_type).map_err(schema_error)?;
                if from != to || !can_cast_types(source_type, target_type) {
                    return Err(incompatible());
                }
                if target.extension_type_name() == Some("geoarrow.wkb") {
                    validate_wkb(source, target, &path)?;
                }
                Kind::Scalar(None)
            }
        };
        Ok(Self {
            path,
            target: Arc::clone(target),
            required: !target.is_nullable(),
            kind,
        })
    }

    fn normalize(
        &self,
        array: &dyn Array,
        parent_nulls: Option<&NullBuffer>,
        row_at: &dyn Fn(usize) -> usize,
    ) -> Result<ArrayRef> {
        let arrow_err = arrow_failure(&self.path);
        // Gather dictionary values at visible keys *before* casts and checks.
        // Unused entries need not fit the target storage type, including entries
        // referenced only from under a null parent.
        let mut decoded = None;
        while let Some(dictionary) = decoded.as_deref().unwrap_or(array).as_any_dictionary_opt() {
            let keys = dictionary.keys();
            let masked;
            let keys = if let Some(parent) = parent_nulls.filter(|parent| parent.null_count() != 0)
            {
                masked =
                    nullif(keys, &BooleanArray::new(!parent.inner(), None)).map_err(arrow_err)?;
                masked.as_ref()
            } else {
                keys
            };
            decoded = Some(take(dictionary.values().as_ref(), keys, None).map_err(arrow_err)?);
        }
        let array = decoded.as_deref().unwrap_or(array);
        let own_nulls = array.logical_nulls();
        if self.required
            && let Some(index) = own_nulls.as_ref().and_then(|nulls| {
                nulls.iter().enumerate().find_map(|(index, valid)| {
                    (!valid && parent_nulls.is_none_or(|parent| parent.is_valid(index)))
                        .then_some(index)
                })
            })
        {
            return Err(invalid(&self.path, row_at(index), "required field is null"));
        }
        let nulls = NullBuffer::union(own_nulls.as_ref(), parent_nulls);

        match (&self.kind, self.target.data_type()) {
            (Kind::Struct(columns), DataType::Struct(fields)) => {
                let input = array.as_struct();
                let children = columns
                    .iter()
                    .map(|column| {
                        column.value.normalize(
                            input.column(column.source).as_ref(),
                            nulls.as_ref(),
                            row_at,
                        )
                    })
                    .collect::<Result<_>>()?;
                let output =
                    StructArray::try_new_with_length(fields.clone(), children, nulls, input.len())
                        .map_err(arrow_err)?;
                Ok(Arc::new(output))
            }
            (Kind::List(element), DataType::List(field)) => {
                let (offsets, values) = if let Some(list) = array.as_list_opt::<i32>() {
                    visible_elements(list.value_offsets(), list.values().as_ref(), nulls.as_ref())
                } else {
                    let list = array.as_list::<i64>();
                    visible_elements(list.value_offsets(), list.values().as_ref(), nulls.as_ref())
                }
                .map_err(arrow_err)?;
                let element_row =
                    |index| row_at(offsets.partition_point(|offset| *offset as usize <= index) - 1);
                let values = element.normalize(values.as_ref(), None, &element_row)?;
                let output = ListArray::try_new(Arc::clone(field), offsets, values, nulls)
                    .map_err(arrow_err)?;
                Ok(Arc::new(output))
            }
            (Kind::Map(entries), DataType::Map(field, sorted)) => {
                let input = array.as_map();
                let (offsets, values) =
                    visible_elements(input.value_offsets(), input.entries(), nulls.as_ref())
                        .map_err(arrow_err)?;
                let entry_row =
                    |index| row_at(offsets.partition_point(|offset| *offset as usize <= index) - 1);
                let values = entries.normalize(values.as_ref(), None, &entry_row)?;
                let output = MapArray::try_new(
                    Arc::clone(field),
                    offsets,
                    values.as_struct().clone(),
                    nulls,
                    *sorted,
                )
                .map_err(arrow_err)?;
                Ok(Arc::new(output))
            }
            (Kind::Scalar(scale), target) => {
                // Mask inactive payload before a checked cast. A value hidden
                // under a null ancestor must not cause an overflow or cast error.
                let masked;
                let array = if let Some(parent) = parent_nulls.filter(|parent| {
                    parent.null_count() != 0
                        && !own_nulls.as_ref().is_some_and(|own| own.contains(parent))
                }) {
                    masked = nullif(array, &BooleanArray::new(!parent.inner(), None))
                        .map_err(arrow_err)?;
                    masked.as_ref()
                } else {
                    array
                };
                let options = CastOptions {
                    safe: false,
                    ..Default::default()
                };
                if let Some(scale) = scale {
                    let integers =
                        cast_with_options(array, &DataType::Int64, &options).map_err(arrow_err)?;
                    for (index, value) in integers.as_primitive::<Int64Type>().iter().enumerate() {
                        if let Some(value) = value {
                            let reason = match scale {
                                TimeScale::Multiply(factor)
                                    if value.checked_mul(*factor).is_none() =>
                                {
                                    "timestamp overflows committed unit"
                                }
                                TimeScale::Divide(factor) if value % factor != 0 => {
                                    "timestamp would lose precision"
                                }
                                _ => continue,
                            };
                            return Err(invalid(&self.path, row_at(index), reason));
                        }
                    }
                }
                cast_with_options(array, target, &options).map_err(arrow_err)
            }
            _ => unreachable!("the binding kind and its target are constructed together"),
        }
    }
}

// Preserve a zero-copy slice when the visible elements are contiguous. Null
// lists/maps may have nonempty backing spans: those are not publisher values.
fn visible_elements<O: OffsetSizeTrait>(
    offsets: &[O],
    values: &dyn Array,
    nulls: Option<&NullBuffer>,
) -> std::result::Result<(OffsetBuffer<i32>, ArrayRef), ArrowError> {
    let spans = || {
        offsets
            .windows(2)
            .enumerate()
            .filter(|(index, _)| nulls.is_none_or(|nulls| nulls.is_valid(*index)))
    };
    let lengths = offsets.windows(2).enumerate().map(|(index, pair)| {
        if nulls.is_none_or(|nulls| nulls.is_valid(index)) {
            pair[1].as_usize() - pair[0].as_usize()
        } else {
            0
        }
    });
    let len = lengths.clone().sum::<usize>();
    if len > i32::MAX as usize {
        return Err(ArrowError::ComputeError(
            "visible list or map elements exceed Iceberg's Arrow offset range".into(),
        ));
    }
    let start = offsets[0].as_usize();
    let end = offsets[offsets.len() - 1].as_usize();
    let visible = if len == end - start {
        values.slice(start, len)
    } else {
        let indices = spans()
            .flat_map(|(_, pair)| pair[0].as_usize()..pair[1].as_usize())
            .map(|index| index as u64);
        take(values, &UInt64Array::from_iter_values(indices), None)?
    };
    Ok((OffsetBuffer::from_lengths(lengths), visible))
}

fn validate_wkb(source: &Field, target: &Field, path: &str) -> Result<()> {
    // Reuse Iceberg's handling of both CRS strings and PROJJSON. The synthetic
    // single-field input keeps the committed ID, never the producer's metadata ID.
    let mut metadata = target.metadata().clone();
    for key in [EXTENSION_TYPE_NAME_KEY, EXTENSION_TYPE_METADATA_KEY] {
        if let Some(value) = source.metadata().get(key) {
            metadata.insert(key, value);
        } else {
            metadata.remove(key);
        }
    }
    let input = Field::new(
        target.name(),
        logical_type(source.data_type()).clone(),
        true,
    )
    .with_metadata(metadata);
    let convert = |field: Field| {
        arrow_schema_to_schema(&Schema::new(vec![field])).map_err(|source| Error::FieldSchema {
            field: path.into(),
            source: Box::new(source),
        })
    };
    let actual = convert(input)?;
    let expected = convert(target.clone())?;
    let actual = &actual.as_struct().fields()[0].field_type;
    let expected = &expected.as_struct().fields()[0].field_type;
    if actual != expected {
        return Err(mismatch(path, expected.to_string(), actual.to_string()));
    }
    Ok(())
}

enum TimeScale {
    Multiply(i64),
    Divide(i64),
}

impl TimeScale {
    fn between(from: TimeUnit, to: TimeUnit) -> Option<Self> {
        let units_per_second = |unit| match unit {
            TimeUnit::Second => 1,
            TimeUnit::Millisecond => 1_000,
            TimeUnit::Microsecond => 1_000_000,
            TimeUnit::Nanosecond => 1_000_000_000,
        };
        let (from, to) = (units_per_second(from), units_per_second(to));
        match from.cmp(&to) {
            Ordering::Less => Some(Self::Multiply(to / from)),
            Ordering::Greater => Some(Self::Divide(from / to)),
            Ordering::Equal => None,
        }
    }
}

fn mismatch(field: &str, expected: impl Into<String>, actual: impl Into<String>) -> Error {
    Error::SchemaMismatch {
        field: field.into(),
        expected: expected.into(),
        actual: actual.into(),
    }
}

fn invalid(field: &str, row: usize, reason: &'static str) -> Error {
    Error::InvalidValue {
        input_row: row as u64,
        item_id: None,
        field: field.into(),
        row,
        reason,
    }
}

fn arrow_failure(field: &str) -> impl Fn(ArrowError) -> Error + Copy + '_ {
    move |source| Error::BatchArrow {
        field: field.into(),
        source,
    }
}

#[cfg(test)]
mod tests;
