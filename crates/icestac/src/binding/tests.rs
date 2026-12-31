use arrow_array::types::{Int32Type, TimestampMicrosecondType};
use arrow_array::{
    BinaryArray, DictionaryArray, Int32Array, Int64Array, LargeListArray, RecordBatchOptions,
    StringArray, TimestampMillisecondArray, TimestampNanosecondArray,
};
use iceberg::spec::{GeometryType, ListType, NestedField, StructType};
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use parquet_geospatial::{WkbEdges, WkbMetadata, WkbType};

use super::*;
use crate::item_schema;

const COLLECTION: &str = "foo.bar";
const POINT: &[u8] = &[
    1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
];

fn geometry(ty: DataType, crs: Option<&str>, edges: Option<WkbEdges>) -> Field {
    Field::new("geometry", ty, true)
        .with_extension_type(WkbType::new(Some(WkbMetadata::new(crs, edges))))
}

fn committed() -> IcebergSchema {
    use PrimitiveType::{Geometry, Long, String, Timestamptz};

    let link = StructType::new(vec![
        Arc::new(NestedField::required(201, "href", String)),
        Arc::new(NestedField::required(104, "rel", String)),
    ]);
    let visual = StructType::new(vec![
        Arc::new(NestedField::required(105, "href", String)),
        Arc::new(NestedField::required(209, "byte_count", Long)),
    ]);
    let assets = StructType::new(vec![Arc::new(NestedField::optional(110, "visual", visual))]);
    let links = ListType::new(Arc::new(NestedField::list_element(125, link, true)));
    IcebergSchema::builder()
        .with_fields(
            [
                NestedField::required(73, "id", String).with_doc("committed ID"),
                NestedField::required(79, "type", String),
                NestedField::required(80, "collection", String),
                NestedField::optional(81, "geometry", Geometry(GeometryType::default())),
                NestedField::optional(87, "datetime", Timestamptz),
                NestedField::required(93, "links", links),
                NestedField::required(97, "assets", assets),
                NestedField::optional(98, "title", String),
            ]
            .map(Arc::new),
        )
        .with_identifier_field_ids([73])
        .build()
        .unwrap()
}

fn arrays_schema(columns: Vec<(Field, ArrayRef)>) -> RecordBatch {
    let (fields, arrays): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

fn dict(keys: Vec<Option<i32>>, values: Vec<Option<&str>>) -> ArrayRef {
    Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(keys),
            Arc::new(StringArray::from(values)),
        )
        .unwrap(),
    )
}

fn producer() -> RecordBatch {
    let mislabeled = |name, ty, nullable| {
        Field::new(name, ty, nullable).with_metadata([
            (PARQUET_FIELD_ID_META_KEY.to_owned(), "999".to_owned()),
            ("doc".to_owned(), "producer doc".to_owned()),
        ])
    };
    let ids = dict(vec![Some(1), Some(0)], vec![Some("e"), Some("d")]);
    let collections = dict(vec![Some(0), Some(0)], vec![Some(COLLECTION)]);
    let titles = dict(vec![Some(0), Some(1)], vec![Some("publisher title"), None]);
    let datetime = TimestampMillisecondArray::from(vec![Some(-1234), None]).with_timezone("+05:30");
    let members: Fields = vec![
        mislabeled("rel", DataType::Utf8, false),
        mislabeled("href", DataType::Utf8, true),
    ]
    .into();
    let elements = StructArray::new(
        members.clone(),
        vec![
            Arc::new(StringArray::from(vec!["before", "alternate", "after"])),
            Arc::new(StringArray::from(vec![None, Some("link"), None])),
        ],
        None,
    );
    let links = LargeListArray::new(
        Arc::new(mislabeled("item", DataType::Struct(members), true)),
        OffsetBuffer::from_lengths([1, 1, 0, 1]),
        Arc::new(elements),
        None,
    )
    .slice(1, 2);
    let asset = StructArray::from(vec![
        (
            Arc::new(Field::new("byte_count", DataType::Int64, false)),
            Arc::new(Int64Array::from(vec![17, 29])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("href", DataType::Utf8, false)),
            Arc::new(StringArray::from(vec!["a.tif", "b.tif"])) as ArrayRef,
        ),
    ]);
    let assets = StructArray::from(vec![(
        Arc::new(Field::new("visual", asset.data_type().clone(), true)),
        Arc::new(asset) as ArrayRef,
    )]);
    arrays_schema(vec![
        (
            Field::new("title", titles.data_type().clone(), true),
            titles,
        ),
        (
            Field::new("links", links.data_type().clone(), true),
            Arc::new(links),
        ),
        (
            Field::new("datetime", datetime.data_type().clone(), true),
            Arc::new(datetime),
        ),
        (
            Field::new("collection", collections.data_type().clone(), true),
            collections,
        ),
        (
            Field::new("assets", assets.data_type().clone(), true),
            Arc::new(assets),
        ),
        (
            geometry(DataType::Binary, Some("OGC:CRS84"), None),
            Arc::new(BinaryArray::from(vec![Some(POINT), None])),
        ),
        (mislabeled("id", ids.data_type().clone(), true), ids),
        (
            Field::new("type", DataType::Utf8, false),
            Arc::new(StringArray::from(vec!["Feature"; 2])),
        ),
    ])
}

fn replace(batch: &RecordBatch, field: Field, array: ArrayRef) -> RecordBatch {
    let index = batch.schema_ref().index_of(field.name()).unwrap();
    let mut fields = batch.schema_ref().fields().to_vec();
    let mut arrays = batch.columns().to_vec();
    fields[index] = Arc::new(field);
    arrays[index] = array;
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

fn column<'a>(batch: &'a RecordBatch, name: &str) -> &'a ArrayRef {
    batch.column_by_name(name).unwrap()
}

fn bind(batch: &RecordBatch) -> Binding {
    Binding::new(&committed(), batch.schema(), COLLECTION).unwrap()
}

fn add_column(batch: &RecordBatch, name: &str, array: ArrayRef) -> RecordBatch {
    let mut fields = batch.schema_ref().fields().to_vec();
    fields.push(Arc::new(Field::new(name, array.data_type().clone(), true)));
    let mut values = batch.columns().to_vec();
    values.push(array);
    RecordBatch::try_new(Arc::new(Schema::new(fields)), values).unwrap()
}

#[test]
fn storage_order_values_metadata_and_physical_ids_come_from_committed_schema() {
    let batch = producer();
    let committed = committed();
    let bound = Binding::new(&committed, batch.schema(), COLLECTION).unwrap();
    let normalized = bound.normalize(&batch).unwrap();
    assert_eq!(
        normalized.schema_ref().as_ref(),
        &schema_to_arrow_schema(&committed).unwrap()
    );
    assert_eq!(
        column(&normalized, "id")
            .as_string::<i32>()
            .iter()
            .collect::<Vec<_>>(),
        [Some("d"), Some("e")]
    );
    assert_eq!(
        column(&normalized, "collection")
            .as_string::<i32>()
            .value(0),
        COLLECTION
    );
    assert_eq!(
        column(&normalized, "title")
            .as_string::<i32>()
            .iter()
            .collect::<Vec<_>>(),
        [Some("publisher title"), None]
    );
    assert_eq!(
        column(&normalized, "datetime")
            .as_primitive::<TimestampMicrosecondType>()
            .iter()
            .collect::<Vec<_>>(),
        [Some(-1_234_000), None]
    );
    assert_eq!(
        column(&normalized, "geometry")
            .as_binary::<i64>()
            .iter()
            .collect::<Vec<_>>(),
        [Some(POINT), None]
    );
    let links = column(&normalized, "links").as_list::<i32>();
    assert_eq!(links.value_offsets(), &[0, 1, 1]);
    assert!(links.is_valid(1));
    let members = links.values().as_struct();
    assert_eq!(members.column(0).as_string::<i32>().value(0), "link");
    assert_eq!(members.column(1).as_string::<i32>().value(0), "alternate");
    let visual = column(&normalized, "assets")
        .as_struct()
        .column(0)
        .as_struct();
    assert_eq!(visual.column(0).as_string::<i32>().value(1), "b.tif");
    assert_eq!(visual.column(1).as_primitive::<Int64Type>().value(0), 17);

    let mut writer = ArrowWriter::try_new(Vec::new(), normalized.schema(), None).unwrap();
    writer.write(&normalized).unwrap();
    let footer = writer.close().unwrap();
    let root = footer.file_metadata().schema_descr().root_schema();
    for field in root.get_fields() {
        assert_eq!(
            Some(field.get_basic_info().id()),
            committed.field_id_by_name(field.name())
        );
    }
    for (physical, logical) in [
        (&["links", "list", "element"][..], "links.element"),
        (
            &["links", "list", "element", "href"][..],
            "links.element.href",
        ),
        (
            &["links", "list", "element", "rel"][..],
            "links.element.rel",
        ),
        (&["assets", "visual"][..], "assets.visual"),
        (&["assets", "visual", "href"][..], "assets.visual.href"),
    ] {
        let field = physical.iter().fold(root, |field, name| {
            field
                .get_fields()
                .iter()
                .find(|field| field.name() == *name)
                .unwrap()
                .as_ref()
        });
        assert_eq!(
            Some(field.get_basic_info().id()),
            committed.field_id_by_name(logical)
        );
    }
}

#[test]
fn missing_extra_duplicate_and_reserved_columns_are_rejected_at_binding() {
    let batch = producer();
    let clean = batch.schema();
    let committed = committed();
    let bind_schema =
        |fields: Vec<FieldRef>| Binding::new(&committed, Arc::new(Schema::new(fields)), COLLECTION);
    let mut fields = clean.fields().to_vec();
    fields.remove(clean.index_of("title").unwrap());
    assert!(matches!(bind_schema(fields), Err(Error::MissingField(field)) if field == "title"));
    for (name, reserved) in [
        ("extra", false),
        ("_file", true),
        ("_icestac_publisher", true),
    ] {
        let mut fields = clean.fields().to_vec();
        fields.push(Arc::new(Field::new(name, DataType::Utf8, true)));
        if reserved {
            assert!(
                matches!(bind_schema(fields), Err(Error::ReservedField(field)) if field == name)
            );
        } else {
            assert!(
                matches!(bind_schema(fields), Err(Error::SchemaMismatch { field, .. }) if field == name)
            );
        }
    }
    let mut fields = clean.fields().to_vec();
    fields.push(Arc::clone(&fields[0]));
    assert!(
        matches!(bind_schema(fields), Err(Error::DuplicateField { name, .. }) if name == "title")
    );

    for name in ["_file", "_icestac_publisher"] {
        let committed = committed
            .clone()
            .into_builder()
            .with_fields([Arc::new(NestedField::optional(
                777,
                name,
                Type::Primitive(iceberg::spec::PrimitiveType::String),
            ))])
            .build()
            .unwrap();
        assert!(
            matches!(Binding::new(&committed, clean.clone(), COLLECTION), Err(Error::ReservedField(field)) if field == name)
        );
    }
}

#[test]
fn renamed_child_does_not_take_arrows_positional_fallback() {
    let batch = producer();
    let visual = StructArray::from(vec![
        (
            Arc::new(Field::new("url", DataType::Utf8, false)),
            Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("byte_count", DataType::Int64, false)),
            Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
        ),
    ]);
    let assets = StructArray::from(vec![(
        Arc::new(Field::new("visual", visual.data_type().clone(), true)),
        Arc::new(visual) as ArrayRef,
    )]);
    let committed = committed();
    let storage = schema_to_arrow_schema(&committed).unwrap();
    let relabeled = arrow_cast::cast(
        &assets,
        storage.field_with_name("assets").unwrap().data_type(),
    )
    .unwrap(); // Arrow's default cast does accept this rename.
    let renamed = replace(
        &batch,
        Field::new("assets", assets.data_type().clone(), false),
        Arc::new(assets),
    );
    assert!(
        matches!(Binding::new(&committed, renamed.schema(), COLLECTION), Err(Error::MissingField(path)) if path == "assets.visual.href")
    );
    let declared = replace(
        &batch,
        Field::new("assets", relabeled.data_type().clone(), false),
        relabeled,
    )
    .schema();
    let binding = Binding::new(&committed, declared.clone(), COLLECTION).unwrap();
    let mislabeled = RecordBatch::try_new_with_options(
        declared,
        renamed.columns().to_vec(),
        &RecordBatchOptions::new().with_match_field_names(false),
    )
    .unwrap();
    assert!(
        matches!(binding.normalize(&mislabeled), Err(Error::SchemaMismatch { field, .. }) if field == "assets")
    );
}

#[test]
fn batches_cannot_drift_from_the_declaration() {
    let batch = producer();
    let bound = bind(&batch);
    assert!(bound.normalize(&batch).is_ok());
    let order: Vec<_> = (0..batch.num_columns()).rev().collect();
    assert!(
        matches!(bound.normalize(&batch.project(&order).unwrap()), Err(Error::SchemaMismatch { field, .. }) if field == "<batch>")
    );
    let geometry = geometry(DataType::Binary, Some("EPSG:3857"), None);
    let drifted = replace(&batch, geometry, column(&batch, "geometry").clone());
    assert!(
        matches!(bound.normalize(&drifted), Err(Error::SchemaMismatch { field, .. }) if field == "<batch>")
    );
}

#[test]
fn dictionary_nulls_empty_ids_and_dotted_collection_identity_use_values() {
    let batch = producer();
    let bound = bind(&batch);
    for (name, values, reason) in [
        (
            "id",
            dict(vec![None, Some(0)], vec![Some("ok")]),
            "required field is null",
        ),
        (
            "id",
            dict(vec![Some(1), Some(0)], vec![Some("ok"), None]),
            "required field is null",
        ),
        (
            "id",
            dict(vec![Some(1), Some(0)], vec![Some("ok"), Some("")]),
            "empty Item ID",
        ),
        (
            "collection",
            dict(vec![Some(0), Some(1)], vec![Some("bar"), Some(COLLECTION)]),
            "does not match the expected Collection ID",
        ),
    ] {
        let invalid = replace(
            &batch,
            batch.schema_ref().field_with_name(name).unwrap().clone(),
            values,
        );
        assert!(
            matches!(bound.normalize(&invalid), Err(Error::InvalidValue { field, row: 0, reason: why, .. }) if field == name && why == reason)
        );
    }
}

#[test]
fn geometry_is_admitted_only_if_search_can_evaluate_it() {
    use geo::{Geometry, GeometryCollection, Point, polygon};
    use wkb::writer::{WriteOptions, write_geometry};

    let wkb = |shape: Geometry| {
        let mut bytes = Vec::new();
        write_geometry(&mut bytes, &shape, &WriteOptions::default()).unwrap();
        bytes
    };
    // Little-endian WKB polygon with one ring of four XY coordinates.
    let raw_ring = |coords: [(f64, f64); 4]| {
        let mut bytes = vec![1_u8, 3, 0, 0, 0, 1, 0, 0, 0, 4, 0, 0, 0];
        for (x, y) in coords {
            bytes.extend(x.to_le_bytes());
            bytes.extend(y.to_le_bytes());
        }
        bytes
    };
    let holed = polygon!(
        exterior: [(x: 0., y: 0.), (x: 6., y: 0.), (x: 6., y: 6.), (x: 0., y: 6.), (x: 0., y: 0.)],
        interiors: [[(x: 1., y: 1.), (x: 1., y: 5.), (x: 5., y: 5.), (x: 5., y: 1.), (x: 1., y: 1.)]],
    );
    let bowtie =
        polygon![(x: 0., y: 0.), (x: 2., y: 2.), (x: 2., y: 0.), (x: 0., y: 2.), (x: 0., y: 0.)];
    // Neighbouring segments overlap. geo 0.34 reports this as a self-intersection.
    let spike = polygon![(x: 0., y: 0.), (x: 2., y: 0.), (x: 1., y: 0.), (x: 0., y: 0.)];
    let empty_point = Point::new(f64::NAN, f64::NAN);
    let collection =
        GeometryCollection::new_from(vec![empty_point.into(), Point::new(1., 1.).into()]);
    let mut trailing = POINT.to_vec();
    trailing.push(0);

    let invalid_shape =
        "invalid geometry, such as a self-intersecting ring or a non-finite coordinate";
    let open_ring = "polygon ring is not closed or has fewer than 4 coordinates";
    for (name, bytes, expected) in [
        ("holed polygon", wkb(holed.into()), None),
        (
            "collection with an empty point",
            wkb(Geometry::GeometryCollection(collection)),
            None,
        ),
        ("bowtie", wkb(bowtie.into()), Some(invalid_shape)),
        ("spike", wkb(spike.into()), Some(invalid_shape)),
        (
            "non-finite",
            wkb(Point::new(f64::INFINITY, 0.).into()),
            Some(invalid_shape),
        ),
        (
            "open ring",
            raw_ring([(0., 0.), (1., 0.), (1., 1.), (0., 1.)]),
            Some(open_ring),
        ),
        (
            "trailing bytes",
            trailing,
            Some("trailing bytes after the WKB geometry"),
        ),
        (
            "truncated",
            POINT[..10].to_vec(),
            Some("malformed WKB geometry"),
        ),
    ] {
        let batch = producer();
        let field = batch
            .schema_ref()
            .field_with_name("geometry")
            .unwrap()
            .clone();
        let values = Arc::new(BinaryArray::from(vec![Some(POINT), Some(bytes.as_slice())]));
        let normalized = bind(&batch).normalize(&replace(&batch, field, values));
        match expected {
            None => assert!(normalized.is_ok(), "{name}: {normalized:?}"),
            Some(reason) => assert!(
                matches!(&normalized, Err(Error::InvalidValue { field, row: 1, reason: why, .. }) if field == "geometry" && *why == reason),
                "{name}: {normalized:?}"
            ),
        }
    }
}

#[test]
fn required_child_is_checked_only_under_a_present_parent() {
    let batch = producer();
    let make = |valid: Vec<bool>| {
        let inner = StructArray::new(
            vec![
                Field::new("href", DataType::Utf8, true),
                Field::new("byte_count", DataType::Int64, false),
            ]
            .into(),
            vec![
                Arc::new(StringArray::from(vec![None, Some("visible")])),
                Arc::new(Int64Array::from(vec![10, 20])),
            ],
            Some(NullBuffer::from(valid)),
        );
        let assets = StructArray::from(vec![(
            Arc::new(Field::new("visual", inner.data_type().clone(), true)),
            Arc::new(inner) as ArrayRef,
        )]);
        replace(
            &batch,
            Field::new("assets", assets.data_type().clone(), true),
            Arc::new(assets),
        )
    };
    let hidden = make(vec![false, true]);
    let binding = bind(&hidden);
    let out = binding.normalize(&hidden).unwrap();
    let visual = column(&out, "assets").as_struct().column(0).as_struct();
    assert!(visual.is_null(0));
    assert_eq!(visual.column(0).as_string::<i32>().value(1), "visible");
    assert!(
        matches!(binding.normalize(&make(vec![true, true])), Err(Error::InvalidValue { field, row: 0, .. }) if field == "assets.visual.href")
    );
}

#[test]
fn unsupported_link_layouts_fail_before_reading_rows() {
    let batch = producer();
    let DataType::LargeList(element) = column(&batch, "links").data_type() else {
        unreachable!()
    };
    for layout in [
        DataType::FixedSizeList(element.clone(), 1),
        DataType::ListView(element.clone()),
        DataType::LargeListView(element.clone()),
    ] {
        let mut fields = batch.schema_ref().fields().to_vec();
        fields[batch.schema_ref().index_of("links").unwrap()] =
            Arc::new(Field::new("links", layout, true));
        let declared = Arc::new(Schema::new(fields));
        assert!(
            matches!(Binding::new(&committed(), declared, COLLECTION), Err(Error::SchemaMismatch { field, .. }) if field == "links")
        );
    }
}

#[test]
fn invalid_link_after_an_empty_list_reports_the_batch_row() {
    let batch = producer();
    let list = column(&batch, "links").as_list::<i64>();
    // The sliced fixture has a null href in its first backing element. Expose
    // it as element zero of row one, after two identical offsets.
    let (field, _, values, _) = list.clone().into_parts();
    let links = LargeListArray::new(field, OffsetBuffer::from_lengths([0, 1]), values, None);
    let invalid = replace(
        &batch,
        batch.schema_ref().field_with_name("links").unwrap().clone(),
        Arc::new(links),
    );
    assert!(
        matches!(bind(&batch).normalize(&invalid), Err(Error::InvalidValue { field, row: 1, .. }) if field == "links[].href")
    );
}

#[test]
fn null_links_fail_but_empty_links_survive() {
    let batch = producer();
    let bound = bind(&batch);
    let out = bound.normalize(&batch).unwrap();
    assert_eq!(column(&out, "links").as_list::<i32>().value_length(1), 0);
    assert!(column(&out, "links").is_valid(1));
    let list = column(&batch, "links").as_list::<i64>();
    let (field, offsets, values, _) = list.clone().into_parts();
    let null = LargeListArray::new(
        field,
        offsets,
        values,
        Some(NullBuffer::from(vec![true, false])),
    );
    let invalid = replace(
        &batch,
        batch.schema_ref().field_with_name("links").unwrap().clone(),
        Arc::new(null),
    );
    assert!(
        matches!(bound.normalize(&invalid), Err(Error::InvalidValue { field, row: 1, .. }) if field == "links")
    );
}

#[test]
fn nullable_committed_link_members_still_require_visible_values() {
    let batch = producer();
    let make = |entry_valid: bool, href: Option<&str>, rel: Option<&str>| {
        let fields: Fields = vec![
            Field::new("href", DataType::Utf8, true),
            Field::new("rel", DataType::Utf8, true),
        ]
        .into();
        let values = StructArray::new(
            fields.clone(),
            vec![
                Arc::new(StringArray::from(vec![href])),
                Arc::new(StringArray::from(vec![rel])),
            ],
            Some(NullBuffer::from(vec![entry_valid])),
        );
        let list = ListArray::new(
            Arc::new(Field::new("item", DataType::Struct(fields), true)),
            OffsetBuffer::from_lengths([0, 1]),
            Arc::new(values),
            None,
        );
        replace(
            &batch,
            Field::new("links", list.data_type().clone(), true),
            Arc::new(list),
        )
    };
    let valid = make(true, Some("a"), Some("alternate"));
    let mut fields = schema_to_arrow_schema(&committed())
        .unwrap()
        .fields()
        .to_vec();
    let index = fields
        .iter()
        .position(|field| field.name() == "links")
        .unwrap();
    fields[index] = valid
        .schema_ref()
        .field_with_name("links")
        .unwrap()
        .clone()
        .into();
    let committed = item_schema(&Schema::new(fields)).unwrap();
    assert!(!committed.field_by_name("links.element").unwrap().required);
    assert!(
        !committed
            .field_by_name("links.element.href")
            .unwrap()
            .required
    );
    let binding = Binding::new(&committed, valid.schema(), COLLECTION).unwrap();
    let normalized = binding.normalize(&valid).unwrap();
    assert!(collection_links(normalized, "table").is_ok());
    for (entry, href, rel, expected) in [
        (false, Some("a"), Some("alternate"), "links[]"),
        (true, None, Some("alternate"), "links[].href"),
        (true, Some("a"), None, "links[].rel"),
    ] {
        let invalid = make(entry, href, rel);
        assert!(
            matches!(binding.normalize(&invalid), Err(Error::InvalidValue { field, row: 1, .. }) if field == expected)
        );
    }
}

#[test]
fn nullable_publisher_field_named_like_link_element_is_not_required() {
    let batch = add_column(
        &producer(),
        "links[]",
        Arc::new(StringArray::from(vec![None::<&str>, Some("value")])),
    );
    let mut fields = schema_to_arrow_schema(&committed())
        .unwrap()
        .fields()
        .to_vec();
    fields.push(Arc::new(Field::new("links[]", DataType::Utf8, true)));
    let committed = item_schema(&Schema::new(fields)).unwrap();
    let binding = Binding::new(&committed, batch.schema(), COLLECTION).unwrap();
    let normalized = binding.normalize(&batch).unwrap();
    assert!(column(&normalized, "links[]").is_null(0));
    assert_eq!(
        column(&normalized, "links[]").as_string::<i32>().value(1),
        "value"
    );
}

#[test]
fn committed_link_shape_is_checked_before_binding() {
    for (name, ty, required) in [
        ("title", PrimitiveType::String, true),
        ("type", PrimitiveType::Long, false),
        ("extra", PrimitiveType::Long, true),
    ] {
        let link = StructType::new(vec![
            Arc::new(NestedField::required(201, "href", PrimitiveType::String)),
            Arc::new(NestedField::required(104, "rel", PrimitiveType::String)),
            Arc::new(if required {
                NestedField::required(300, name, ty)
            } else {
                NestedField::optional(300, name, ty)
            }),
        ]);
        let links = ListType::new(Arc::new(NestedField::list_element(125, link, false)));
        let base = committed();
        let fields = base
            .as_struct()
            .fields()
            .iter()
            .map(|field| {
                if field.name == "links" {
                    Arc::new(NestedField::required(93, "links", links.clone()))
                } else {
                    Arc::clone(field)
                }
            })
            .collect::<Vec<_>>();
        let invalid = IcebergSchema::builder()
            .with_fields(fields)
            .with_identifier_field_ids([73])
            .build()
            .unwrap();
        let result = Binding::validate_committed(&invalid);
        assert!(
            matches!(result, Err(Error::InvalidType { ref field, .. } | Error::SchemaMismatch { ref field, .. }) if field == &format!("links.{name}")),
            "{result:?}"
        );
    }
}

#[test]
fn timezone_conversion_rejects_overflow_and_precision_loss() {
    let batch = producer();
    let millis_field = batch
        .schema_ref()
        .field_with_name("datetime")
        .unwrap()
        .clone();
    let bound = bind(&batch);
    let target = bound
        .storage
        .field_with_name("datetime")
        .unwrap()
        .data_type();
    for bad in [i64::MAX / 1000 + 1, i64::MIN / 1000 - 1] {
        let overflow =
            TimestampMillisecondArray::from(vec![Some(0), Some(bad)]).with_timezone("+05:30");
        assert!(arrow_cast::cast(&overflow, target).unwrap().is_null(1));
        let invalid = replace(&batch, millis_field.clone(), Arc::new(overflow));
        assert!(
            matches!(bound.normalize(&invalid), Err(Error::InvalidValue { field, row: 1, reason: "timestamp overflows committed unit", .. }) if field == "datetime")
        );
    }
    for value in [-1001, -1000] {
        let nanos =
            TimestampNanosecondArray::from(vec![Some(value), None]).with_timezone("America/Denver");
        let default = arrow_cast::cast(&nanos, target).unwrap();
        assert_eq!(
            default.as_primitive::<TimestampMicrosecondType>().value(0),
            -1
        );
        let batch = replace(
            &batch,
            Field::new("datetime", nanos.data_type().clone(), true),
            Arc::new(nanos),
        );
        let normalized = bind(&batch).normalize(&batch);
        if value == -1000 {
            assert_eq!(
                column(&normalized.unwrap(), "datetime")
                    .as_primitive::<TimestampMicrosecondType>()
                    .value(0),
                -1
            );
        } else {
            assert!(
                matches!(normalized, Err(Error::InvalidValue { field, row: 0, reason: "timestamp would lose precision", .. }) if field == "datetime")
            );
        }
    }
}

#[test]
fn incompatible_geometry_semantics_fail_without_relabeling_values() {
    let batch = producer();
    for field in [
        Field::new("geometry", DataType::Binary, true),
        geometry(DataType::Binary, None, None),
        geometry(DataType::Binary, Some("EPSG:3857"), None),
        geometry(
            DataType::Binary,
            Some("OGC:CRS84"),
            Some(WkbEdges::Spherical),
        ),
    ] {
        let batch = replace(&batch, field, column(&batch, "geometry").clone());
        assert!(
            matches!(Binding::new(&committed(), batch.schema(), COLLECTION), Err(Error::SchemaMismatch { field, .. }) if field == "geometry")
        );
    }
}

#[test]
fn map_binding_skips_hidden_entries_and_keeps_visible_keys_and_values() {
    let batch = producer();
    let with_map = |times: [i64; 2]| {
        let values = TimestampMillisecondArray::from(times.to_vec()).with_timezone("UTC");
        let entries = StructArray::from(vec![
            (
                Arc::new(Field::new("keys", DataType::Utf8, false)),
                Arc::new(StringArray::from(vec!["hidden", "visible"])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("values", values.data_type().clone(), false)),
                Arc::new(values) as ArrayRef,
            ),
        ]);
        let field = Field::new("entries", entries.data_type().clone(), false);
        let map = MapArray::new(
            Arc::new(field),
            OffsetBuffer::from_lengths([1, 1]),
            entries,
            Some(NullBuffer::from(vec![false, true])),
            false,
        );
        add_column(&batch, "observations", Arc::new(map))
    };
    let valid = with_map([i64::MAX, 123]);
    let micros = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let target_field = Field::new_map(
        "observations",
        "entries",
        Field::new("key", DataType::Utf8, false),
        Field::new("value", micros, false),
        false,
        true,
    );
    let mut fields = schema_to_arrow_schema(&committed())
        .unwrap()
        .fields()
        .to_vec();
    fields.push(Arc::new(target_field));
    let committed = item_schema(&Schema::new(fields)).unwrap();
    let binding = Binding::new(&committed, valid.schema(), COLLECTION).unwrap();
    let normalized = binding.normalize(&valid).unwrap();
    let map = column(&normalized, "observations").as_map();
    assert!(map.is_null(0));
    assert_eq!(map.value_offsets(), &[0, 0, 1]);
    assert_eq!(map.keys().as_string::<i32>().value(0), "visible");
    assert_eq!(
        map.values()
            .as_primitive::<TimestampMicrosecondType>()
            .value(0),
        123_000
    );
    let invalid = with_map([0, i64::MAX]);
    assert!(
        matches!(binding.normalize(&invalid), Err(Error::InvalidValue { field, row: 1, .. }) if field == "observations.value")
    );
}

#[test]
fn timestamp_dictionaries_only_cast_visible_values_under_nested_structs() {
    let batch = producer();
    let input = |keys: Vec<Option<i32>>| {
        let times = TimestampMillisecondArray::from(vec![i64::MAX, -25]).with_timezone("UTC");
        let encoded =
            DictionaryArray::<Int32Type>::try_new(Int32Array::from(keys), Arc::new(times)).unwrap();
        let clock = StructArray::from(vec![(
            Arc::new(Field::new("time", encoded.data_type().clone(), true)),
            Arc::new(encoded) as ArrayRef,
        )]);
        let publisher = StructArray::new(
            vec![Field::new("clock", clock.data_type().clone(), false)].into(),
            vec![Arc::new(clock)],
            Some(NullBuffer::from(vec![false, true])),
        );
        add_column(&batch, "publisher", Arc::new(publisher))
    };
    let valid = input(vec![Some(0), Some(1)]);
    let mut fields = schema_to_arrow_schema(&committed())
        .unwrap()
        .fields()
        .to_vec();
    let time = Field::new(
        "time",
        DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        false,
    );
    fields.push(Arc::new(Field::new_struct(
        "publisher",
        vec![Field::new_struct("clock", vec![time], false)],
        true,
    )));
    let committed = item_schema(&Schema::new(fields)).unwrap();
    let binding = Binding::new(&committed, valid.schema(), COLLECTION).unwrap();
    let normalized = binding.normalize(&valid).unwrap();
    let publisher = column(&normalized, "publisher").as_struct();
    assert!(publisher.is_null(0));
    assert_eq!(
        publisher
            .column(0)
            .as_struct()
            .column(0)
            .as_primitive::<TimestampMicrosecondType>()
            .value(1),
        -25_000
    );
    assert!(
        matches!(binding.normalize(&input(vec![Some(1), Some(0)])), Err(Error::InvalidValue { field, row: 1, .. }) if field == "publisher.clock.time")
    );
}

#[test]
fn schema_binding_rejects_numeric_coercion_to_string() {
    let batch = producer();
    let numbers = Int32Array::from(vec![1, 2]);
    assert!(arrow_cast::cast(&numbers, &DataType::Utf8).is_ok());
    let batch = replace(
        &batch,
        Field::new("title", DataType::Int32, true),
        Arc::new(numbers),
    );
    assert!(
        matches!(Binding::new(&committed(), batch.schema(), COLLECTION), Err(Error::SchemaMismatch { field, .. }) if field == "title")
    );
}

#[test]
fn dictionary_keys_and_batch_boundaries_do_not_change_normalized_values() {
    let batch = producer();
    let bound = bind(&batch);
    assert_eq!(bound.normalize(&batch.slice(0, 0)).unwrap().num_rows(), 0);
    let all = bound.normalize(&batch).unwrap();
    for (index, id) in ["d", "e"].into_iter().enumerate() {
        let part = replace(
            &batch.slice(index, 1),
            batch.schema_ref().field_with_name("id").unwrap().clone(),
            dict(vec![Some(0)], vec![Some(id)]),
        );
        assert_eq!(bound.normalize(&part).unwrap(), all.slice(index, 1));
    }
}
