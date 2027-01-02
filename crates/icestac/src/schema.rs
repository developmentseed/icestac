use std::collections::HashSet;
use std::iter;
use std::sync::Arc;

use arrow_schema::{DataType, Schema as ArrowSchema, TimeUnit};
use iceberg::arrow::arrow_schema_to_schema_auto_assign_ids;
use iceberg::metadata_columns::is_metadata_column_name;
use iceberg::spec::{GeometryType, NestedFieldRef, PrimitiveType, Schema, StructType, Type};

use crate::{Error, Result};

/// Convert a flattened STAC Item schema to an Iceberg v3 table schema.
///
/// This reads no rows and accesses no catalog.
///
/// `type`, `id`, `collection`, `links` and `assets` become required fields.
/// `type`, `id` and `collection` must be strings, and dictionary encoding is
/// fine. `assets` must be a struct.
/// `links` must be a list of structs with string `href` and `rel` members.
/// Optional `type` and `title` members must be strings. Other link members,
/// including `title`, must be nullable so a backlink can be synthesized.
/// `id` becomes the Iceberg identifier field, which doesn't enforce
/// uniqueness.
/// `geometry` and `datetime` must exist but may contain nulls. Geometry must
/// be GeoArrow WKB with planar OGC:CRS84 metadata. `datetime` must have a
/// nonempty timezone and use seconds, milliseconds or microseconds. Top-level
/// timestamps with those units and a nonempty timezone map to UTC microseconds,
/// including dictionary-encoded timestamps.
///
/// Other columns may use any type Iceberg supports and keep their declared
/// nullability. Iceberg assigns fresh field IDs, including nested IDs. Use
/// the committed schema for subsequent writes, not a fresh conversion of each
/// batch.
///
/// Field names must be unique. Top-level Iceberg metadata column names and
/// top-level names starting with `_icestac_` are reserved.
///
/// # Example
///
/// The caller selects the Iceberg format version when preparing table creation.
/// Given a producer's flattened Arrow Item schema, build the request without
/// creating the table yet:
///
/// ```no_run
/// use arrow_schema::Schema as ArrowSchema;
/// use iceberg::{TableCreation, spec::FormatVersion};
/// use icestac::item_schema;
///
/// fn item_table_creation(input: &ArrowSchema) -> icestac::Result<TableCreation> {
///     Ok(TableCreation::builder()
///         .name("items".into())
///         .schema(item_schema(input)?)
///         .format_version(FormatVersion::V3)
///         .build())
/// }
/// ```
///
/// # Errors
///
/// Returns an error for missing, reserved, duplicate or incompatible fields.
/// This checks the schema only, not STAC document semantics or row values.
pub fn item_schema(input: &ArrowSchema) -> Result<Schema> {
    let mut fields = input.fields().to_vec();
    for field in &mut fields {
        let name = field.name().as_str();
        validate_item_name(name)?;
        let nullable = item_field_nullable(name).unwrap_or(field.is_nullable());
        if nullable != field.is_nullable() {
            Arc::make_mut(field).set_nullable(nullable);
        }

        // Iceberg accepts only UTC microseconds for the timestamptz target. Apply
        // the same mapping to dictionary values and to bare top-level timestamps.
        if let DataType::Timestamp(
            TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Microsecond,
            Some(zone),
        ) = logical_type(field.data_type())
            && !zone.is_empty()
        {
            let storage_type = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
            if field.data_type() != &storage_type {
                Arc::make_mut(field).set_data_type(storage_type);
            }
        }
    }

    validate_arrow_names(input)?;
    // Iceberg resolves dictionary strings, WKB metadata and nested field IDs.
    let schema = arrow_schema_to_schema_auto_assign_ids(&ArrowSchema::new(fields))?;
    let id = validate_item_shape(schema.as_struct())?;
    Ok(schema
        .into_builder()
        .with_identifier_field_ids([id])
        .build()?)
}

pub(crate) fn item_field_nullable(name: &str) -> Option<bool> {
    match name {
        "type" | "id" | "collection" | "links" | "assets" => Some(false),
        "geometry" | "datetime" => Some(true),
        _ => None,
    }
}

pub(crate) fn validate_item_name(name: &str) -> Result<()> {
    if is_metadata_column_name(name) || name.starts_with("_icestac_") {
        return Err(Error::ReservedField(name.into()));
    }
    Ok(())
}

pub(crate) fn validate_item_shape(item_schema: &StructType) -> Result<i32> {
    let is_string = |ty: &Type| matches!(ty, Type::Primitive(PrimitiveType::String));
    let id = require(item_schema.field_by_name("id"), "id", "string", is_string)?.id;
    require(
        item_schema.field_by_name("type"),
        "type",
        "string",
        is_string,
    )?;
    require(
        item_schema.field_by_name("collection"),
        "collection",
        "string",
        is_string,
    )?;
    require(
        item_schema.field_by_name("geometry"),
        "geometry",
        "geometry(OGC:CRS84)",
        |ty| ty == &Type::Primitive(PrimitiveType::Geometry(GeometryType::default())),
    )?;
    require(
        item_schema.field_by_name("datetime"),
        "datetime",
        "timestamptz",
        |ty| matches!(ty, Type::Primitive(PrimitiveType::Timestamptz)),
    )?;
    require(
        item_schema.field_by_name("assets"),
        "assets",
        "struct",
        Type::is_struct,
    )?;
    let links = item_schema
        .field_by_name("links")
        .ok_or_else(|| Error::MissingField("links".into()))?;
    if let Type::List(list) = links.field_type.as_ref()
        && let Type::Struct(link) = list.element_field.field_type.as_ref()
    {
        require(
            link.field_by_name("href"),
            "links.href",
            "string",
            is_string,
        )?;
        require(link.field_by_name("rel"), "links.rel", "string", is_string)?;
        for field in link.fields() {
            let path = format!("links.{}", field.name);
            if matches!(field.name.as_str(), "type" | "title") && !is_string(&field.field_type) {
                return Err(Error::InvalidType {
                    field: path,
                    expected: "string",
                    actual: field.field_type.to_string(),
                });
            }
            if !matches!(field.name.as_str(), "href" | "rel" | "type") && field.required {
                return Err(Error::SchemaMismatch {
                    field: path,
                    expected: "nullable for managed links".into(),
                    actual: "required".into(),
                });
            }
        }
    } else {
        return Err(Error::InvalidType {
            field: "links".into(),
            expected: "list of link structs",
            actual: links.field_type.to_string(),
        });
    }
    Ok(id)
}

// Iceberg checks names in the converted schema. Check Arrow sibling names
// first because conversion can replace names (e.g. map entries become key/value).
pub(crate) fn validate_arrow_names(input: &ArrowSchema) -> Result<()> {
    let structs = input.flattened_fields().into_iter().filter_map(|field| {
        match logical_type(field.data_type()) {
            DataType::Struct(children) => Some((Some(field.name()), children)),
            _ => None,
        }
    });
    let mut names = HashSet::new();
    for (parent, fields) in iter::once((None, input.fields())).chain(structs) {
        names.clear();
        for field in fields {
            if !names.insert(field.name()) {
                return Err(Error::DuplicateField {
                    name: field.name().clone(),
                    scope: parent
                        .map_or_else(|| "the schema".into(), |name| format!("struct `{name}`")),
                });
            }
        }
    }
    Ok(())
}

pub(crate) fn logical_type(mut ty: &DataType) -> &DataType {
    while let DataType::Dictionary(_, values) = ty {
        ty = values;
    }
    ty
}

fn require<'a>(
    field: Option<&'a NestedFieldRef>,
    path: &str,
    expected: &'static str,
    accepts: fn(&Type) -> bool,
) -> Result<&'a NestedFieldRef> {
    let field = field.ok_or_else(|| Error::MissingField(path.into()))?;
    if !accepts(&field.field_type) {
        return Err(Error::InvalidType {
            field: path.into(),
            expected,
            actual: field.field_type.to_string(),
        });
    }
    Ok(field)
}
