//! Shared fixture for integration tests that drive the public Item API.
//!
//! Everything here uses only the public `icestac` API plus the native Iceberg
//! catalog and scan, so a test file sees the same surface as a downstream crate.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{
    BinaryArray, Int32Array, ListArray, RecordBatch, RecordBatchIterator, RecordBatchReader,
    StringArray, StructArray, TimestampMillisecondArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_cast::cast;
use arrow_schema::{DataType, Field, Fields, Schema};
use futures::TryStreamExt;
use iceberg::arrow::ArrowReaderOptions;
use iceberg::io::LocalFsStorageFactory;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalog, MemoryCatalogBuilder};
use iceberg::metadata_columns::{
    RESERVED_COL_NAME_FILE, RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER,
    RESERVED_COL_NAME_ROW_ID,
};
use iceberg::spec::FormatVersion;
use iceberg::table::Table;
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use icestac::{ItemWriter, StacCatalog, item_schema};
use parquet_geospatial::{WkbMetadata, WkbType};
use stac::{Catalog as Root, Collection};
use tempfile::{TempDir, tempdir, tempdir_in};

/// The Collection ID every Item must carry.
pub const COLLECTION: &str = "items.v1";

/// The Item table name, deliberately different from [`COLLECTION`].
const TABLE: &str = "items_table";

/// A temporary warehouse and scratch root with one empty v3 Item table.
pub struct Fixture {
    _warehouse: TempDir,
    pub scratch: TempDir,
    pub catalog: Arc<MemoryCatalog>,
    pub ident: TableIdent,
}

impl Fixture {
    /// Create a local catalog and an unpartitioned v3 table for [`COLLECTION`].
    pub async fn new() -> Self {
        Self::with_options(None, HashMap::new()).await
    }

    /// Like [`Fixture::new`], with the warehouse and scratch root created under
    /// `root` (the system temporary directory if `None`) and `properties` set
    /// on the new table.
    #[allow(dead_code)]
    pub async fn with_options(root: Option<&Path>, properties: HashMap<String, String>) -> Self {
        Self::with_schema(items([], 0).schema_ref(), root, properties).await
    }

    /// Create a v3 table for a custom flattened Item schema.
    pub async fn with_schema(
        schema: &Schema,
        root: Option<&Path>,
        properties: HashMap<String, String>,
    ) -> Self {
        let temp = || match root {
            Some(root) => tempdir_in(root).unwrap(),
            None => tempdir().unwrap(),
        };
        let warehouse = temp();
        let scratch = temp();
        let catalog = MemoryCatalogBuilder::default()
            .with_storage_factory(Arc::new(LocalFsStorageFactory))
            .load(
                "integration-test",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.into(),
                    warehouse.path().to_str().unwrap().into(),
                )]),
            )
            .await
            .unwrap();
        let namespace = NamespaceIdent::new("stac".into());
        catalog
            .create_namespace(&namespace, HashMap::new())
            .await
            .unwrap();
        let creation = TableCreation::builder()
            .name(TABLE.into())
            .schema(item_schema(schema).unwrap())
            .format_version(FormatVersion::V3)
            .properties(properties)
            .build();
        catalog.create_table(&namespace, creation).await.unwrap();
        Self {
            _warehouse: warehouse,
            scratch,
            catalog: Arc::new(catalog),
            ident: TableIdent::new(namespace, TABLE.into()),
        }
    }

    /// A new owner of this table. Drop it before creating another.
    pub async fn writer(&self) -> ItemWriter {
        let ident = TableIdent::new(self.ident.namespace().clone(), "catalog".into());
        let stac = StacCatalog::new(self.catalog.clone(), ident.clone());
        if !self.catalog.table_exists(&ident).await.unwrap() {
            stac.init(Root::new("root", "Root")).await.unwrap();
            stac.create_collection(Collection::new(COLLECTION, "Items"), &[])
                .await
                .unwrap();
            stac.link_item_table(COLLECTION, TABLE).await.unwrap();
        }
        stac.item_writer(COLLECTION, self.scratch.path().into())
            .await
            .unwrap()
    }

    /// The table as the catalog currently serves it.
    pub async fn table(&self) -> Table {
        self.catalog.load_table(&self.ident).await.unwrap()
    }
}

/// The deterministic Item ID for number `n`.
pub fn item_id(n: usize) -> String {
    format!("item-{n:05}")
}

/// The title that `revision` of Item `n` carries.
pub fn item_title(n: usize, revision: i32) -> String {
    format!("Item {n} revision {revision}")
}

/// One Arrow batch holding the Items numbered `numbers`, in that order.
///
/// Every Item has two links, a nested asset, a WKB point and a UTC `datetime`
/// (null for every seventh number). `title` and `revision` change with
/// `revision`, so a replacement is visible in the published values.
pub fn items(numbers: impl IntoIterator<Item = usize>, revision: i32) -> RecordBatch {
    items_with(numbers, revision, item_id, item_title)
}

/// Like [`items`], with the ID and `title` of Item `n` chosen by the caller.
///
/// The ID also appears in the link and asset URLs. The schema is the same for
/// every choice, so batches built with different shapes fit one table.
pub fn items_with(
    numbers: impl IntoIterator<Item = usize>,
    revision: i32,
    id: impl Fn(usize) -> String,
    title: impl Fn(usize, i32) -> String,
) -> RecordBatch {
    let numbers: Vec<usize> = numbers.into_iter().collect();
    let rows = numbers.len();
    let ids: Vec<String> = numbers.iter().map(|n| id(*n)).collect();
    let strings = |values: Vec<String>| Arc::new(StringArray::from(values)) as _;

    let geometry = BinaryArray::from_iter_values(numbers.iter().map(|n| {
        // Little-endian WKB point: byte order, type 1, then x and y.
        let mut wkb = vec![1_u8, 1, 0, 0, 0];
        wkb.extend((*n as f64 % 180.0).to_le_bytes());
        wkb.extend((*n as f64 % 90.0).to_le_bytes());
        wkb
    }));
    let datetime = TimestampMillisecondArray::from_iter(
        numbers
            .iter()
            .map(|n| (n % 7 != 0).then(|| 1_700_000_000_000 + *n as i64 * 60_000)),
    )
    .with_timezone("UTC");

    let link_fields = Fields::from(vec![
        Field::new("href", DataType::Utf8, false),
        Field::new("rel", DataType::Utf8, false),
    ]);
    let link = Arc::new(Field::new_struct("item", link_fields.clone(), false));
    let hrefs = ids
        .iter()
        .flat_map(|id| {
            [
                format!("https://example.test/items/{id}"),
                format!("https://example.test/{COLLECTION}"),
            ]
        })
        .collect();
    let rels = std::iter::repeat_n(["self", "collection"], rows)
        .flatten()
        .map(String::from)
        .collect();
    let links = ListArray::new(
        link,
        OffsetBuffer::from_lengths(vec![2; rows]),
        Arc::new(StructArray::new(
            link_fields,
            vec![strings(hrefs), strings(rels)],
            None,
        )),
        None,
    );

    let data_fields = Fields::from(vec![
        Field::new("href", DataType::Utf8, false),
        Field::new("type", DataType::Utf8, false),
    ]);
    let data = StructArray::new(
        data_fields.clone(),
        vec![
            strings(
                ids.iter()
                    .map(|id| format!("s3://bucket/{id}.tif"))
                    .collect(),
            ),
            strings(vec!["image/tiff".into(); rows]),
        ],
        None,
    );
    let assets = StructArray::from(vec![(
        Arc::new(Field::new_struct("data", data_fields, false)),
        Arc::new(data) as _,
    )]);

    let schema = Schema::new(vec![
        Field::new("type", DataType::Utf8, false),
        Field::new("id", DataType::Utf8, false),
        Field::new("collection", DataType::Utf8, false),
        Field::new("geometry", DataType::Binary, true).with_extension_type(WkbType::new(Some(
            WkbMetadata::new(Some("OGC:CRS84"), None),
        ))),
        Field::new("datetime", datetime.data_type().clone(), true),
        Field::new("links", links.data_type().clone(), false),
        Field::new("assets", assets.data_type().clone(), false),
        Field::new("title", DataType::Utf8, true),
        Field::new("revision", DataType::Int32, true),
    ]);
    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            strings(vec!["Feature".into(); rows]),
            strings(ids),
            strings(vec![COLLECTION.into(); rows]),
            Arc::new(geometry),
            Arc::new(datetime),
            Arc::new(links),
            Arc::new(assets),
            strings(numbers.iter().map(|n| title(*n, revision)).collect()),
            Arc::new(Int32Array::from(vec![revision; rows])),
        ],
    )
    .unwrap()
}

/// One logical submission delivered as consecutive batches of `size` rows
/// (the last may be shorter). Use `batch.num_rows()` for a single batch.
pub fn reader(batch: &RecordBatch, size: usize) -> impl RecordBatchReader + Send + 'static {
    chunks(batch, size, false)
}

/// Like [`reader`], with an empty batch before, between and after the data.
#[allow(dead_code)]
pub fn reader_with_empty_batches(
    batch: &RecordBatch,
    size: usize,
) -> impl RecordBatchReader + Send + 'static {
    chunks(batch, size, true)
}

fn chunks(
    batch: &RecordBatch,
    size: usize,
    interleave_empty: bool,
) -> RecordBatchIterator<std::vec::IntoIter<Result<RecordBatch, arrow_schema::ArrowError>>> {
    let empty = RecordBatch::new_empty(batch.schema());
    let mut batches = Vec::new();
    for start in (0..batch.num_rows()).step_by(size) {
        if interleave_empty {
            batches.push(Ok(empty.clone()));
        }
        batches.push(Ok(batch.slice(start, size.min(batch.num_rows() - start))));
    }
    if interleave_empty {
        batches.push(Ok(empty));
    }
    RecordBatchIterator::new(batches.into_iter(), batch.schema())
}

/// One live Item as a snapshot scan returns it.
pub struct Row {
    /// The published columns of this row only, as one single-row batch.
    pub values: RecordBatch,
    /// Path of the data file this row is read from.
    pub file: String,
    /// The row's `_row_id` lineage value.
    pub row_id: i64,
    /// The row's `_last_updated_sequence_number` lineage value.
    pub sequence: i64,
}

#[allow(dead_code)]
impl Row {
    /// The `title` property.
    pub fn title(&self) -> &str {
        self.values
            .column_by_name("title")
            .unwrap()
            .as_string::<i32>()
            .value(0)
    }

    /// The `revision` property.
    pub fn revision(&self) -> i32 {
        self.values
            .column_by_name("revision")
            .unwrap()
            .as_primitive::<Int32Type>()
            .value(0)
    }
}

/// Scan `snapshot` natively in 512-row batches and key every row by Item ID.
pub async fn scan_snapshot(table: &Table, snapshot: i64) -> BTreeMap<String, Row> {
    let schema = table.metadata().current_schema();
    let published = schema.as_struct().fields().len();
    let names = schema
        .as_struct()
        .fields()
        .iter()
        .map(|field| field.name.as_str())
        .chain([
            RESERVED_COL_NAME_FILE,
            RESERVED_COL_NAME_ROW_ID,
            RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER,
        ]);
    let scan = table
        .scan()
        .snapshot_id(snapshot)
        .select(names)
        .build()
        .unwrap();
    let mut stream = scan
        .to_arrow(
            ArrowReaderOptions::builder()
                .with_batch_size(512)
                .with_data_file_concurrency_limit(1)
                .build(),
        )
        .await
        .unwrap();
    let columns: Vec<usize> = (0..published).collect();
    let mut rows = BTreeMap::new();
    while let Some(batch) = stream.try_next().await.unwrap() {
        let values = batch.project(&columns).unwrap();
        let files = batch
            .column_by_name(RESERVED_COL_NAME_FILE)
            .unwrap()
            .as_run::<Int32Type>();
        let file_names = files.values().as_string::<i32>();
        let row_ids = batch
            .column_by_name(RESERVED_COL_NAME_ROW_ID)
            .unwrap()
            .as_primitive::<Int64Type>();
        let sequences = cast(
            batch
                .column_by_name(RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER)
                .unwrap(),
            &DataType::Int64,
        )
        .unwrap();
        let sequences = sequences.as_primitive::<Int64Type>();
        let ids = batch.column_by_name("id").unwrap().as_string::<i32>();
        for i in 0..batch.num_rows() {
            assert!(row_ids.is_valid(i) && sequences.is_valid(i), "lineage null");
            let row = Row {
                values: values.slice(i, 1),
                file: file_names.value(files.get_physical_index(i)).to_owned(),
                row_id: row_ids.value(i),
                sequence: sequences.value(i),
            };
            assert!(rows.insert(ids.value(i).to_owned(), row).is_none());
        }
    }
    rows
}

/// The snapshot IDs from `snapshot` back to the root, newest first.
#[allow(dead_code)]
pub fn snapshot_chain(table: &Table, snapshot: i64) -> Vec<i64> {
    let mut chain = vec![snapshot];
    let mut current = table.metadata().snapshot_by_id(snapshot).unwrap();
    while let Some(parent) = current.parent_snapshot_id() {
        chain.push(parent);
        current = table.metadata().snapshot_by_id(parent).unwrap();
    }
    chain
}
