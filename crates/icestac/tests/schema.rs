use std::collections::HashMap;

use arrow_schema::{DataType, Field, Schema, TimeUnit};
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::spec::{FormatVersion, GeometryType, PrimitiveType, Type};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation};
use icestac::{Error, item_schema};
use parquet_geospatial::{WkbEdges, WkbMetadata, WkbType};

fn geometry(crs: Option<&str>, edges: Option<WkbEdges>) -> Field {
    Field::new("geometry", DataType::Binary, false)
        .with_extension_type(WkbType::new(Some(WkbMetadata::new(crs, edges))))
}

fn fields() -> Vec<Field> {
    let text = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    vec![
        Field::new("type", text.clone(), true),
        Field::new("id", text.clone(), true)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "999".into())])),
        Field::new("collection", text, true),
        geometry(Some("OGC:CRS84"), None),
        Field::new(
            "datetime",
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            false,
        ),
        Field::new_list(
            "links",
            Field::new_struct(
                "item",
                vec![
                    Field::new("href", DataType::Utf8, false)
                        .with_metadata(HashMap::from([("PARQUET:field_id".into(), "999".into())])),
                    Field::new("rel", DataType::Utf8, false),
                    Field::new("title", DataType::Utf8, true),
                ],
                false,
            ),
            true,
        ),
        Field::new_struct(
            "assets",
            vec![Field::new_struct(
                "data",
                vec![Field::new("href", DataType::Utf8, false)],
                true,
            )],
            true,
        ),
        Field::new("eo:cloud_cover", DataType::Float64, true),
        Field::new_struct(
            "properties_extension",
            vec![Field::new("_file", DataType::Utf8, false)],
            false,
        ),
    ]
}

#[test]
fn core_columns_have_distinct_presence_and_nullability_rules() {
    let schema = item_schema(&Schema::new(fields())).unwrap();
    for name in [
        "type",
        "id",
        "collection",
        "assets",
        "links",
        "links.element",
        "properties_extension",
        "properties_extension._file",
    ] {
        assert!(schema.field_by_name(name).unwrap().required, "{name}");
    }
    for name in [
        "geometry",
        "datetime",
        "eo:cloud_cover",
        "assets.data",
        "links.element.title",
    ] {
        assert!(!schema.field_by_name(name).unwrap().required, "{name}");
    }
    for (name, ty) in [
        ("type", PrimitiveType::String),
        ("id", PrimitiveType::String),
        ("collection", PrimitiveType::String),
        ("geometry", PrimitiveType::Geometry(GeometryType::default())),
        ("datetime", PrimitiveType::Timestamptz),
        ("eo:cloud_cover", PrimitiveType::Double),
        ("properties_extension._file", PrimitiveType::String),
    ] {
        assert_eq!(
            schema.field_by_name(name).unwrap().field_type.as_ref(),
            &Type::Primitive(ty)
        );
    }
}

#[test]
fn each_core_column_must_exist_and_have_the_right_type() {
    for name in [
        "id",
        "type",
        "collection",
        "geometry",
        "datetime",
        "assets",
        "links",
    ] {
        let mut input = fields();
        input.retain(|field| field.name() != name);
        assert!(
            matches!(item_schema(&Schema::new(input.clone())), Err(Error::MissingField(path)) if path == name)
        );
        input.push(Field::new(name, DataType::Int64, true));
        assert!(
            matches!(item_schema(&Schema::new(input)), Err(Error::InvalidType { field, .. }) if field == name)
        );
    }
}

#[test]
fn ambiguous_or_incompatible_geometry_is_not_relabelled() {
    for replacement in [
        Field::new("geometry", DataType::Binary, true),
        geometry(None, None),
        geometry(Some("EPSG:3857"), None),
        geometry(Some("OGC:CRS84"), Some(WkbEdges::Spherical)),
    ] {
        let mut input = fields();
        input.retain(|field| field.name() != "geometry");
        input.push(replacement);
        assert!(
            matches!(item_schema(&Schema::new(input)), Err(Error::InvalidType { field, .. }) if field == "geometry")
        );
    }
}

#[test]
fn optional_interval_bounds_keep_their_declared_nullability() {
    let mut input = fields();
    let timestamp = DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()));
    input.push(Field::new("start_datetime", timestamp.clone(), false));
    input.push(Field::new("end_datetime", timestamp, true));
    let schema = item_schema(&Schema::new(input)).unwrap();
    for (name, required) in [("start_datetime", true), ("end_datetime", false)] {
        let field = schema.field_by_name(name).unwrap();
        assert_eq!(field.required, required);
        assert_eq!(
            field.field_type.as_ref(),
            &Type::Primitive(PrimitiveType::Timestamptz)
        );
    }
}

#[test]
fn datetime_maps_timezone_aware_units_through_microseconds_to_timestamptz() {
    for unit in [
        TimeUnit::Second,
        TimeUnit::Millisecond,
        TimeUnit::Microsecond,
    ] {
        let timestamp = DataType::Timestamp(unit, Some("America/Denver".into()));
        for ty in [
            timestamp.clone(),
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(timestamp)),
        ] {
            let mut input = fields();
            input.retain(|field| field.name() != "datetime");
            input.push(Field::new("datetime", ty.clone(), false));
            let input = Schema::new(input);
            let schema = item_schema(&input).unwrap();
            let datetime = schema.field_by_name("datetime").unwrap();
            assert!(!datetime.required);
            assert_eq!(
                datetime.field_type.as_ref(),
                &Type::Primitive(PrimitiveType::Timestamptz)
            );
            let original = input.field_with_name("datetime").unwrap();
            assert_eq!(original.data_type(), &ty);
            assert!(!original.is_nullable());
        }
    }
}

#[test]
fn datetime_requires_a_timezone_and_no_loss_of_precision() {
    for ty in [
        DataType::Timestamp(TimeUnit::Microsecond, None),
        DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
    ] {
        let mut input = fields();
        input.retain(|field| field.name() != "datetime");
        input.push(Field::new("datetime", ty, true));
        assert!(
            matches!(item_schema(&Schema::new(input)), Err(Error::InvalidType { field, .. }) if field == "datetime")
        );
    }
}

#[test]
fn links_must_declare_string_href_and_rel() {
    let mut input = fields();
    input.retain(|field| field.name() != "links");
    for (children, path) in [
        (vec![Field::new("href", DataType::Utf8, false)], "links.rel"),
        (
            vec![
                Field::new("href", DataType::Boolean, false),
                Field::new("rel", DataType::Utf8, false),
            ],
            "links.href",
        ),
    ] {
        let mut invalid = input.clone();
        invalid.push(Field::new_list(
            "links",
            Field::new_struct("item", children, false),
            false,
        ));
        let error = item_schema(&Schema::new(invalid)).unwrap_err();
        match error {
            Error::MissingField(field) if path == "links.rel" => assert_eq!(field, path),
            Error::InvalidType { field, .. } if path == "links.href" => assert_eq!(field, path),
            other => panic!("unexpected error for {path}: {other:?}"),
        }
    }
    input.push(Field::new_list(
        "links",
        Field::new_list_field(DataType::Null, true),
        false,
    ));
    assert!(matches!(
        item_schema(&Schema::new(input)),
        Err(Error::InvalidType { field, .. }) if field == "links"
    ));
}

#[test]
fn link_optional_members_and_backlink_constraints_fail_fast() {
    for (name, ty, nullable, valid) in [
        ("type", DataType::Int32, true, false),
        ("title", DataType::Int32, true, false),
        ("title", DataType::Utf8, false, false),
        ("extension", DataType::Int32, false, false),
        ("type", DataType::Utf8, false, true),
        ("title", DataType::Utf8, true, true),
        ("extension", DataType::Int32, true, true),
    ] {
        let mut input = fields();
        input.retain(|field| field.name() != "links");
        input.push(Field::new_list(
            "links",
            Field::new_struct(
                "item",
                vec![
                    Field::new("href", DataType::Utf8, true),
                    Field::new("rel", DataType::Utf8, true),
                    Field::new(name, ty, nullable),
                ],
                true,
            ),
            true,
        ));
        let result = item_schema(&Schema::new(input));
        if valid {
            assert!(result.is_ok(), "{name}: {result:?}");
        } else {
            assert!(
                matches!(result, Err(Error::InvalidType { ref field, .. } | Error::SchemaMismatch { ref field, .. }) if field == &format!("links.{name}")),
                "{result:?}"
            );
        }
    }
}

#[test]
fn rejects_reserved_and_duplicate_names() {
    for name in [
        "_file",
        "_row_id",
        "_pos",
        "_icestac_uploaded_at",
        "_icestac_future",
    ] {
        let mut input = fields();
        input.push(Field::new(name, DataType::Utf8, true));
        assert!(
            matches!(item_schema(&Schema::new(input)), Err(Error::ReservedField(field)) if field == name)
        );
    }
    for duplicate in [
        Field::new("id", DataType::Utf8, true),
        Field::new_struct(
            "extra",
            vec![Field::new("a", DataType::Utf8, true); 2],
            true,
        ),
    ] {
        let mut input = fields();
        input.push(duplicate);
        assert!(item_schema(&Schema::new(input)).is_err());
    }
}

#[test]
fn rejects_duplicate_names_in_arrow_map_entries() {
    let mut input = fields();
    input.push(Field::new_map(
        "extra",
        "entries",
        Field::new("member", DataType::Utf8, false),
        Field::new("member", DataType::Utf8, true),
        false,
        true,
    ));
    assert!(matches!(
        item_schema(&Schema::new(input)),
        Err(Error::DuplicateField { name, scope }) if name == "member" && scope == "struct `entries`"
    ));
}

#[test]
fn unsupported_extension_type_retains_the_iceberg_error() {
    let mut input = fields();
    input.push(Field::new("extra", DataType::UInt64, true));
    let error = item_schema(&Schema::new(input)).unwrap_err();
    assert!(matches!(error, Error::Iceberg(_)));
}

#[tokio::test]
async fn empty_v3_table_preserves_the_identifier_and_nested_ids() -> iceberg::Result<()> {
    let schema = item_schema(&Schema::new(fields())).unwrap();
    let catalog = MemoryCatalogBuilder::default()
        .load(
            "demo",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.into(),
                "memory:///warehouse".into(),
            )]),
        )
        .await?;
    let namespace = NamespaceIdent::new("stac".into());
    catalog.create_namespace(&namespace, HashMap::new()).await?;
    let creation = TableCreation::builder()
        .name("example.v1".into())
        .schema(schema.clone())
        .format_version(FormatVersion::V3)
        .build();
    let created = catalog.create_table(&namespace, creation).await?;
    let table = catalog.load_table(created.identifier()).await?;
    let metadata = table.metadata();
    assert_eq!(metadata.format_version(), FormatVersion::V3);
    assert!(metadata.current_snapshot().is_none());
    let committed = metadata.current_schema();
    assert_eq!(committed.as_struct(), schema.as_struct());
    let id = committed.field_by_name("id").unwrap().id;
    assert!(committed.identifier_field_ids().eq([id]));
    assert!(committed.field_by_id(999).is_none());
    // Nine top-level fields, four descendants under links, two under assets,
    // and one under properties_extension. A duplicate ID would lose an entry.
    let fields_by_id = committed.field_id_to_fields();
    assert_eq!(fields_by_id.len(), 16);
    assert!(fields_by_id.keys().all(|id| *id > 0));
    Ok(())
}
