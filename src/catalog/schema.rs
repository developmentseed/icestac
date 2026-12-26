//! The Iceberg schema of the mixed Catalog and Collection table.

use std::sync::Arc;

use iceberg::spec::{
    GeometryType, ListType, NestedField, PrimitiveType, Schema, StructType, Type, VariantType,
};

use crate::{Error, Result};

/// Build the 18-column schema requested at table creation.
///
/// The field IDs here are only a request. Table creation reassigns nested IDs,
/// so writers must bind to the schema that the catalog returns.
pub(super) fn requested() -> Result<Schema> {
    let string = || Type::Primitive(PrimitiveType::String);
    let variant = || Type::Variant(VariantType);
    let field =
        |id, name: &str, ty: Type, required| Arc::new(NestedField::new(id, name, ty, required));
    let list = |id, element: Type| {
        Type::List(ListType::new(Arc::new(NestedField::list_element(
            id, element, true,
        ))))
    };
    let link = Type::Struct(StructType::new(vec![
        field(19, "href", string(), true),
        field(20, "rel", string(), true),
        field(21, "type", string(), false),
        field(22, "title", string(), false),
        field(23, "content", variant(), false),
    ]));
    let provider = Type::Struct(StructType::new(vec![
        field(24, "name", string(), true),
        field(25, "description", string(), false),
        field(26, "roles", list(27, string()), false),
        field(28, "url", string(), false),
        field(29, "content", variant(), false),
    ]));
    let bbox = Type::Struct(StructType::new(
        ["xmin", "ymin", "xmax", "ymax", "zmin", "zmax"]
            .into_iter()
            .zip(30..)
            .map(|(name, id)| field(id, name, Type::Primitive(PrimitiveType::Double), id < 34))
            .collect(),
    ));
    let timestamp = || Type::Primitive(PrimitiveType::Timestamptz);
    let fields = vec![
        field(1, "type", string(), true),
        field(2, "stac_version", string(), true),
        field(3, "stac_extensions", list(36, string()), false),
        field(4, "id", string(), true),
        field(5, "title", string(), false),
        field(6, "description", string(), true),
        field(7, "links", list(37, link), true),
        field(8, "keywords", list(38, string()), false),
        field(9, "license", string(), false),
        field(10, "providers", list(39, provider), false),
        field(
            11,
            "geometry",
            Type::Primitive(PrimitiveType::Geometry(GeometryType::default())),
            false,
        ),
        field(12, "bbox", bbox, false),
        field(13, "start_datetime", timestamp(), false),
        field(14, "end_datetime", timestamp(), false),
        field(15, "summaries", variant(), false),
        field(16, "assets", variant(), false),
        field(17, "item_assets", variant(), false),
        field(18, "content", variant(), true),
    ];
    Ok(Schema::builder()
        .with_fields(fields)
        .with_identifier_field_ids([4])
        .build()?)
}

/// Check that a committed schema has the expected columns, ignoring field IDs.
///
/// This is a schema check only. It says nothing about whether the rows are
/// valid STAC records or form a valid hierarchy.
pub(super) fn check(committed: &Schema) -> Result<()> {
    let expected = requested()?;
    let actual = committed.as_struct().fields();
    for (position, want) in expected.as_struct().fields().iter().enumerate() {
        let mismatch = |actual: String| Error::SchemaMismatch {
            field: want.name.clone(),
            expected: describe(want),
            actual,
        };
        let got = actual
            .get(position)
            .ok_or_else(|| mismatch("no column at this position".into()))?;
        if !same_field(want, got) {
            return Err(mismatch(describe(got)));
        }
    }
    if let Some(extra) = actual.get(expected.as_struct().fields().len()) {
        return Err(Error::SchemaMismatch {
            field: extra.name.clone(),
            expected: "no further columns".into(),
            actual: describe(extra),
        });
    }
    let id = committed.field_by_name("id").map(|field| field.id);
    if !committed.identifier_field_ids().eq(id) {
        return Err(Error::SchemaMismatch {
            field: "id".into(),
            expected: "the only identifier field".into(),
            actual: "different identifier fields".into(),
        });
    }
    Ok(())
}

fn describe(field: &NestedField) -> String {
    let required = if field.required {
        "required"
    } else {
        "optional"
    };
    format!("{} {required} {}", field.name, field.field_type)
}

fn same_field(expected: &NestedField, actual: &NestedField) -> bool {
    expected.name == actual.name
        && expected.required == actual.required
        && same_type(&expected.field_type, &actual.field_type)
}

fn same_type(expected: &Type, actual: &Type) -> bool {
    match (expected, actual) {
        (Type::Struct(expected), Type::Struct(actual)) => {
            expected.fields().len() == actual.fields().len()
                && expected
                    .fields()
                    .iter()
                    .zip(actual.fields())
                    .all(|(expected, actual)| same_field(expected, actual))
        }
        (Type::List(expected), Type::List(actual)) => {
            same_field(&expected.element_field, &actual.element_field)
        }
        // Primitives and VARIANT carry no field IDs, so plain equality works.
        _ => expected == actual,
    }
}
