//! Snapshots the Item writer cannot publish: equality deletes and no live files.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{RecordBatch, StringArray};
use futures::TryStreamExt;
use iceberg::Runtime;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::{
    DataContentType, DataFileBuilder, DataFileFormat, ManifestListWriter, ManifestWriterBuilder,
    Operation, Snapshot, Struct, Summary,
};
use iceberg::table::Table;
use icestac::{SearchRequest, WriteMode, search};
use parquet::arrow::ArrowWriter;
use stac::Bbox;
use stac::api::Fields;

use crate::common::{Fixture, item_id, items, reader};

#[tokio::test]
async fn native_deletes_apply_even_with_a_hidden_key_and_spatial_selection() {
    let fixture = Fixture::new().await;
    fixture
        .writer()
        .await
        .write(reader(&items([1, 2], 1), 2), WriteMode::Upsert)
        .await
        .unwrap();
    let table = fixture.table().await;
    let meta = table.metadata();
    let parent = meta.current_snapshot().unwrap();
    let seq = meta.last_sequence_number() + 1;
    let schema = meta.current_schema();
    let io = table.file_io();
    let path = |name: &str| format!("{}/metadata/{name}", meta.location());

    // Use the table's actual Parquet field ID for the equality key.
    let arrow = schema_to_arrow_schema(schema).unwrap();
    let key = arrow.project(&[arrow.index_of("id").unwrap()]).unwrap();
    let ids = RecordBatch::try_new(
        Arc::new(key),
        vec![Arc::new(StringArray::from(vec![item_id(1)]))],
    )
    .unwrap();
    let mut parquet = ArrowWriter::try_new(Vec::new(), ids.schema(), None).unwrap();
    parquet.write(&ids).unwrap();
    let bytes = parquet.into_inner().unwrap();
    let file = DataFileBuilder::default()
        .content(DataContentType::EqualityDeletes)
        .file_path(path("delete.parquet"))
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::empty())
        .partition_spec_id(meta.default_partition_spec_id())
        .record_count(1)
        .file_size_in_bytes(bytes.len() as u64)
        .equality_ids(Some(vec![schema.field_by_name("id").unwrap().id]))
        .build()
        .unwrap();
    io.new_output(file.file_path())
        .unwrap()
        .write(bytes.into())
        .await
        .unwrap();
    let mut deletes = ManifestWriterBuilder::new(
        io.new_output(path("delete.avro")).unwrap(),
        Some(42),
        schema.clone(),
        meta.default_partition_spec().as_ref().clone(),
    )
    .build_v3_deletes();
    deletes.add_file(file, seq).unwrap();
    let manifest = deletes.write_manifest_file().await.unwrap();

    for empty in [false, true] {
        let location = path(if empty {
            "empty.avro"
        } else {
            "with-deletes.avro"
        });
        let output = io.new_output(&location).unwrap().writer().await.unwrap();
        let mut list = ManifestListWriter::v3(
            output,
            42,
            Some(parent.snapshot_id()),
            seq,
            Some(meta.next_row_id()),
        );
        if !empty {
            let data = table.manifest_list_reader(parent).load().await.unwrap();
            list.add_manifests(data.entries().iter().cloned()).unwrap();
            list.add_manifests(std::iter::once(manifest.clone()))
                .unwrap();
        }
        list.close().await.unwrap();
        let snapshot = Snapshot::builder()
            .with_snapshot_id(42)
            .with_parent_snapshot_id(Some(parent.snapshot_id()))
            .with_sequence_number(seq)
            .with_timestamp_ms(meta.last_updated_ms())
            .with_manifest_list(location)
            .with_row_range(meta.next_row_id(), 0)
            .with_summary(Summary {
                operation: Operation::Delete,
                additional_properties: Default::default(),
            })
            .build();
        let metadata = meta
            .clone()
            .into_builder(None)
            .set_branch_snapshot(snapshot, "main")
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let current = Table::builder()
            .runtime(Runtime::current())
            .identifier(fixture.ident.clone())
            .file_io(io.clone())
            .metadata(metadata)
            .build()
            .unwrap();
        let request = SearchRequest::new()
            .bbox(Bbox::TwoDimensional([0., 0., 4., 4.]))
            .fields(Fields {
                include: vec!["title".into()],
                exclude: vec![],
            });
        let mut result = search(&current, request).await.unwrap();
        assert_eq!(result.snapshot_id, Some(42));
        assert_eq!(result.schema.fields.len(), 1);
        let mut titles = Vec::new();
        while let Some(batch) = result.batches.try_next().await.unwrap() {
            titles.extend(
                batch
                    .column(0)
                    .as_string::<i32>()
                    .iter()
                    .map(|v| v.unwrap().to_owned()),
            );
        }
        if empty {
            assert!(titles.is_empty());
        } else {
            assert_eq!(titles, ["Item 2 revision 1"]);
        }
    }
}
