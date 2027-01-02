//! STAC Catalogs and Collections stored as rows of one Iceberg table.

use arrow_array::RecordBatch;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use futures::TryStreamExt;
use iceberg::arrow::{ArrowReaderOptions, schema_to_arrow_schema};
use iceberg::spec::{
    DataContentType, DataFile, DataFileFormat, FormatVersion, ManifestContentType, Schema,
    SortOrder, TableProperties, UnboundPartitionSpec,
};
use iceberg::table::Table;
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog as IcebergCatalog, ErrorKind, TableCreation, TableIdent};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use serde_json::Value as Json;
use stac::{Catalog, Collection, Link, Value};
use uuid::Uuid;

use crate::binding::Binding;
use crate::writer::check_item_table;
use crate::writer::guard::publish;
use crate::{Error, ItemWriter, Result};

use self::graph::validate;

mod graph;
mod reader;
mod rows;
mod schema;
mod stored;

/// Media type that marks an `items` link to a Collection's Iceberg table.
pub(crate) const ICEBERG_ITEMS: &str = "application/x-apache-iceberg";

/// Bytes written literally in a `#id=` fragment: the RFC 3986 unreserved set.
const FRAGMENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// Physical layout for a new Item table. Defaults to unpartitioned, unsorted
/// data and the Iceberg writer's default row group target.
///
/// Partition by identity, year, month, day or hour where Iceberg supports the
/// transform. Sort by one or more stored columns with identity transforms and
/// independent direction and null placement. Partition sources and sort keys
/// must be top-level booleans, ints, longs, strings, dates or microsecond
/// timestamps. The producer supplies derived keys such as a Hilbert index,
/// including on corrections. icestac doesn't compute them from geometry.
///
/// Append and upsert both follow the table's layout. Upsert sorts surviving
/// rows from affected files together with submitted rows, and a corrected
/// timestamp can move an Item to another partition. Files a write doesn't
/// touch stay in place, so sort ranges can overlap across writes.
///
/// The writer rejects unsupported transforms and mixed active layouts.
/// Changing the partition spec or sort order of a table that holds data isn't
/// supported.
#[derive(Debug, Default)]
pub struct ItemTableOptions {
    /// Partition transforms applied to incoming rows.
    pub partition_spec: Option<UnboundPartitionSpec>,
    /// Ordering within each partition.
    pub sort_order: Option<SortOrder>,
    /// Estimated Parquet row group size in bytes, not a row limit.
    pub row_group_size_bytes: Option<NonZeroUsize>,
}

/// A STAC hierarchy stored in one Iceberg table.
///
/// The table holds one row per STAC Catalog or Collection. Both types share
/// one ID space. The hierarchy lives only in each record's `links`: every
/// record has a `self` and a `root` link, and each parent/child relationship
/// is a `parent` link on the child plus a `child` link on the parent. These
/// managed links use `#id=<percent-encoded id>` fragments that refer to rows
/// of the same table snapshot.
///
/// A Collection can link one Iceberg table that holds its Items. The table
/// lives in the same namespace, its name need not match the Collection ID, and
/// no two Collections may share it. The link is an `items` link with the type
/// `application/x-apache-iceberg` and the href `./<table name>`.
///
/// Lookups filter by ID without checking unrelated records, and reject
/// duplicate matches. Mutations validate the
/// hierarchy and rewrite the records in one commit against that snapshot.
/// A stale base gives [`Error::CommitConflict`]. After [`Error::CommitUnknown`],
/// reload before deciding whether to retry. For example, retrying
/// [`StacCatalog::unlink_item_table`] could remove a link that another caller
/// added after your first attempt.
///
/// Records round trip through the `stac` models, so a value read back equals
/// the submitted one after `stac` normalization plus the managed links, not
/// the original bytes. For example, an empty `stac_extensions`, `assets` or
/// `item_assets` comes back absent, and extent timestamps come back in UTC.
///
/// A Collection's `extent` is stored unchanged. The `bbox`, `geometry`,
/// `start_datetime` and `end_datetime` columns are query aids derived from
/// the first bounding box and first interval only. `geometry` is null when
/// that box crosses the antimeridian or has no area.
#[derive(Clone, Debug)]
pub struct StacCatalog {
    catalog: Arc<dyn IcebergCatalog>,
    table: TableIdent,
}

impl StacCatalog {
    /// Refer to the Catalog and Collection table `table` in `catalog`.
    ///
    /// This does no I/O. Call [`StacCatalog::init`] once to create the table.
    pub fn new(catalog: Arc<dyn IcebergCatalog>, table: TableIdent) -> Self {
        Self { catalog, table }
    }

    /// Create the table, and its namespace if needed, with `root` as the root Catalog.
    ///
    /// Fails with [`Error::CatalogInitialized`] if the table already has
    /// records. An existing empty table with the expected schema is reused, so
    /// a call that failed after creating the table can be repeated.
    pub async fn init(&self, root: Catalog) -> Result<()> {
        let mut root = Record::Catalog(root);
        root.check()?;
        let own = fragment(root.id());
        root.links_mut()?
            .splice(0..0, [Link::new(&own, "self"), Link::new(&own, "root")]);

        let namespace = self.table.namespace();
        if !self.catalog.namespace_exists(namespace).await? {
            self.catalog
                .create_namespace(namespace, HashMap::new())
                .await?;
        }
        let table = if self.catalog.table_exists(&self.table).await? {
            self.load().await?
        } else {
            let creation = TableCreation::builder()
                .name(self.table.name().to_owned())
                .schema(schema::requested()?)
                .format_version(FormatVersion::V3)
                .build();
            self.catalog.create_table(namespace, creation).await?
        };
        if !reader::list(&table, None).await?.is_empty() {
            return Err(Error::CatalogInitialized(self.table.clone()));
        }
        self.commit(&table, &[root]).await
    }

    /// Add a Catalog under `parents`, or under the root if `parents` is empty.
    ///
    /// The submitted record must not carry `self`, `root`, `parent` or `child`
    /// links. icestac adds them, and the matching `child` link on each parent,
    /// in the same commit. Other links are stored as submitted.
    pub async fn create_catalog(&self, catalog: Catalog, parents: &[&str]) -> Result<()> {
        self.create(Record::Catalog(catalog), parents).await
    }

    /// Add a Collection under `parents`, or under the root if `parents` is empty.
    ///
    /// Link handling matches [`StacCatalog::create_catalog`]. The Collection
    /// starts without an Item table; add one with
    /// [`StacCatalog::create_item_table`]. Its `extent` is stored unchanged, and the
    /// `bbox`, `geometry`, `start_datetime` and `end_datetime` columns are
    /// derived from the first bounding box and first interval.
    pub async fn create_collection(&self, collection: Collection, parents: &[&str]) -> Result<()> {
        self.create(Record::Collection(collection), parents).await
    }

    /// Replace the metadata of the stored Catalog that has the same ID.
    ///
    /// The submitted record replaces every field and every link that icestac
    /// does not manage. The stored managed links stay. The submission may
    /// leave them out or repeat them unchanged, so a record returned by
    /// [`StacCatalog::get`] can be edited and passed back. A managed link that
    /// differs from the stored ones is an error: use
    /// [`StacCatalog::set_parents`] to move a record.
    ///
    /// This does not detect a metadata change made between your `get` and
    /// this call. The later replacement wins.
    ///
    /// # Errors
    ///
    /// [`Error::RecordNotFound`] if there is no such record and
    /// [`Error::InvalidChange`] if it is a Collection or a managed link differs.
    pub async fn replace_catalog(&self, catalog: Catalog) -> Result<()> {
        self.replace(Record::Catalog(catalog)).await
    }

    /// Replace the metadata of the stored Collection that has the same ID.
    ///
    /// This works like [`StacCatalog::replace_catalog`]. It also keeps the link
    /// to the Item table and derives the extent columns again.
    pub async fn replace_collection(&self, collection: Collection) -> Result<()> {
        self.replace(Record::Collection(collection)).await
    }

    /// Make `parents` the complete list of parents of the record `id`.
    ///
    /// Both sides of every added and removed relationship change in one commit.
    /// Descendants move with the record. Passing the current list in the same
    /// order commits nothing.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidChange`] if `parents` is empty or `id` is the root,
    /// [`Error::RecordNotFound`] or [`Error::ParentNotFound`] for unknown IDs,
    /// and [`Error::CatalogGraph`] if the record would become its own ancestor.
    pub async fn set_parents(&self, id: &str, parents: &[&str]) -> Result<()> {
        let (table, mut records, root) = self.snapshot().await?;
        let refused = |reason| {
            Err(Error::InvalidChange {
                id: id.to_owned(),
                reason,
            })
        };
        if id == root {
            return refused("the root Catalog cannot have a parent");
        }
        if parents.is_empty() {
            return refused("every record except the root needs a parent");
        }
        let position = find_record(&records, id)?;
        let current: Vec<String> = records[position]
            .links()
            .iter()
            .filter(|link| link.rel == "parent")
            .filter_map(target)
            .collect();
        if current == parents {
            return Ok(());
        }

        let placed = place(&mut records, id, parents, &current)?;
        for record in &mut records {
            if !parents.contains(&record.id()) {
                record.remove_child(id)?;
            }
        }
        let links = records[position].links_mut()?;
        let first = links
            .iter()
            .position(|link| link.rel == "parent")
            .expect("a validated record other than the root has a parent");
        links.retain(|link| link.rel != "parent");
        links.splice(first..first, placed);
        self.commit(&table, &records).await
    }

    /// Delete the Catalog or Collection `id` and its parents' links to it.
    ///
    /// Nothing cascades: move or delete the children first. A Collection must
    /// not link an Item table, so call [`StacCatalog::unlink_item_table`]
    /// first. Other records' unmanaged links to `id`, such as `related`, are
    /// left alone.
    ///
    /// # Errors
    ///
    /// [`Error::RecordNotFound`] if there is no such record.
    /// [`Error::InvalidChange`] if it is the root, has children or links an
    /// Item table.
    pub async fn delete(&self, id: &str) -> Result<()> {
        let (table, mut records, root) = self.snapshot().await?;
        let position = find_record(&records, id)?;
        let links = records[position].links();
        let reason = if id == root {
            "the root Catalog cannot be deleted"
        } else if links.iter().any(|link| link.rel == "child") {
            "it still has children"
        } else if links.iter().any(is_item_link) {
            "it still links an Item table"
        } else {
            records.remove(position);
            for record in &mut records {
                record.remove_child(id)?;
            }
            return self.commit(&table, &records).await;
        };
        Err(Error::InvalidChange {
            id: id.to_owned(),
            reason,
        })
    }

    /// Return the Catalog or Collection with this ID, if there is one.
    pub async fn get(&self, id: &str) -> Result<Option<Value>> {
        reader::get(&self.load().await?, id).await
    }

    /// Return every Catalog and Collection in the table's current snapshot.
    pub async fn list(&self) -> Result<Vec<Value>> {
        let table = self.load().await?;
        let records = reader::list(&table, None).await?;
        Ok(records.into_iter().map(Record::into_value).collect())
    }

    /// List all Catalogs (including the root), or only direct children of `parent`.
    /// A parent can be a Catalog or Collection. Unknown IDs return [`Error::RecordNotFound`].
    pub async fn list_catalogs(&self, parent: Option<&str>) -> Result<Vec<Catalog>> {
        let records = reader::list(&self.load().await?, parent).await?;
        Ok(records
            .into_iter()
            .filter_map(|record| match record {
                Record::Catalog(catalog) => Some(catalog),
                _ => None,
            })
            .collect())
    }

    /// List all Collections, or only direct children of `parent`.
    /// A parent can be a Catalog or Collection. Unknown IDs return [`Error::RecordNotFound`].
    pub async fn list_collections(&self, parent: Option<&str>) -> Result<Vec<Collection>> {
        let records = reader::list(&self.load().await?, parent).await?;
        Ok(records
            .into_iter()
            .filter_map(|record| match record {
                Record::Collection(collection) => Some(collection),
                _ => None,
            })
            .collect())
    }

    /// Create an empty Item table and link it to the Collection `collection_id`.
    ///
    /// Build `schema` with [`item_schema`](crate::item_schema). The table is an
    /// unpartitioned, unsorted Iceberg v3 table in the namespace of the
    /// Catalog and Collection table. `table_name` may use ASCII letters, digits,
    /// `-`, `.`, `_` and `~`, and need not match the Collection ID.
    ///
    /// Creating the table and linking it are two separate Iceberg changes. If
    /// the first succeeds and the second does not, this returns
    /// [`Error::ItemTableNotLinked`] and keeps the empty table. Finish with
    /// [`StacCatalog::link_item_table`]. To set table properties, a location
    /// or anything else, create the table yourself and then link it.
    pub async fn create_item_table(
        &self,
        collection_id: &str,
        table_name: &str,
        schema: Schema,
    ) -> Result<Table> {
        self.create_item_table_with_layout(collection_id, table_name, schema, None, None)
            .await
    }

    /// Create and link an Item table with an Iceberg partition spec and sort order.
    ///
    /// Omit either for the Iceberg default. Bind sort source IDs to `schema`.
    /// As with [`Self::create_item_table`], linking is a separate commit.
    pub async fn create_item_table_with_layout(
        &self,
        collection_id: &str,
        table_name: &str,
        schema: Schema,
        partition_spec: Option<UnboundPartitionSpec>,
        sort_order: Option<SortOrder>,
    ) -> Result<Table> {
        self.create_item_table_with_options(
            collection_id,
            table_name,
            schema,
            ItemTableOptions {
                partition_spec,
                sort_order,
                ..Default::default()
            },
        )
        .await
    }

    /// Create and link an Item table with optional layout and Parquet row group byte target.
    ///
    /// `None` leaves the Iceberg writer default in effect. The target is not a row count.
    pub async fn create_item_table_with_options(
        &self,
        collection_id: &str,
        table_name: &str,
        schema: Schema,
        options: ItemTableOptions,
    ) -> Result<Table> {
        let ItemTableOptions {
            partition_spec,
            sort_order,
            row_group_size_bytes,
        } = options;
        Binding::validate_committed(&schema)?;
        let ident = TableIdent::new(self.table.namespace().clone(), table_name.to_owned());
        let spec = partition_spec
            .clone()
            .map(|s| s.bind(schema.clone()))
            .transpose()?
            .unwrap_or_else(iceberg::spec::PartitionSpec::unpartition_spec);
        let order = sort_order.unwrap_or_else(SortOrder::unsorted_order);
        crate::writer::validate_layout(&ident, &schema, &spec, &order)?;
        let (_, records, _) = self.snapshot().await?;
        let invalid = |reason: &str| Error::InvalidItemTable {
            collection: collection_id.to_owned(),
            table: table_name.to_owned(),
            reason: reason.to_owned(),
        };
        if claim(&records, collection_id, table_name)?.is_none() {
            return Err(invalid("the Collection already links this table"));
        }
        let namespace = self.table.namespace();
        if self.catalog.table_exists(&ident).await? {
            return Err(invalid(
                "the table already exists; use `link_item_table` to adopt it",
            ));
        }

        let mut properties = HashMap::new();
        if let Some(bytes) = row_group_size_bytes {
            properties.insert(
                TableProperties::PROPERTY_PARQUET_ROW_GROUP_SIZE_BYTES.to_owned(),
                bytes.to_string(),
            );
        }
        let creation = TableCreation::builder()
            .name(table_name.to_owned())
            .properties(properties)
            .partition_spec_opt(partition_spec)
            .sort_order(order)
            .schema(schema)
            .format_version(FormatVersion::V3)
            .build();
        self.catalog.create_table(namespace, creation).await?;
        self.link_item_table(collection_id, table_name)
            .await
            .map_err(|source| Error::ItemTableNotLinked {
                collection: collection_id.to_owned(),
                table: ident,
                source: Box::new(source),
            })
    }

    /// Link the existing Item table `table_name` to the Collection `collection_id`.
    ///
    /// The table must be in the namespace of the Catalog and Collection table
    /// and be one that [`ItemWriter`](crate::ItemWriter) can write to. If it has
    /// Items, this reads their whole `collection` column and fails unless every
    /// value is `collection_id`. That check covers the snapshot it read: don't
    /// let anything write to the table while linking it.
    ///
    /// Repeating an existing link returns the table without rechecking or committing.
    pub async fn link_item_table(&self, collection_id: &str, table_name: &str) -> Result<Table> {
        let (table, mut records, _) = self.snapshot().await?;
        let position = claim(&records, collection_id, table_name)?;
        let ident = TableIdent::new(self.table.namespace().clone(), table_name.to_owned());
        let items = self.load_table(&ident).await?;
        let Some(position) = position else {
            return Ok(items);
        };

        check_item_table(&items).await?;
        if items.metadata().current_snapshot().is_some() {
            let mut batches = items
                .scan()
                .select(["collection"])
                .build()?
                .to_arrow(ArrowReaderOptions::builder().build())
                .await?;
            while let Some(batch) = batches.try_next().await? {
                let found = batch.column(0).as_string::<i32>();
                if let Some(other) = found.iter().find(|value| *value != Some(collection_id)) {
                    return Err(Error::InvalidItemTable {
                        collection: collection_id.to_owned(),
                        table: table_name.to_owned(),
                        reason: format!("it has an Item with `collection` {other:?}"),
                    });
                }
            }
        }

        let link = Link::new(format!("./{table_name}"), "items");
        records[position].add_managed(link.r#type(Some(ICEBERG_ITEMS.to_owned())))?;
        self.commit(&table, &records).await?;
        Ok(items)
    }

    /// Load the Item table linked to the Collection `collection_id`.
    ///
    /// Pass the result to [`search`](crate::search). For writes use [`Self::item_writer`].
    ///
    /// # Errors
    ///
    /// [`Error::CollectionNotFound`] if there is no such Collection,
    /// [`Error::NoItemTable`] if it has no link, and [`Error::TableNotFound`]
    /// naming the Item table if the link is broken.
    ///
    /// The lookup checks the selected Collection's Iceberg link, not the rest
    /// of the hierarchy or other Collections' table ownership. It can't detect
    /// a table that was dropped and recreated under the same name.
    pub async fn item_table(&self, collection_id: &str) -> Result<Table> {
        let name = reader::item_table_name(&self.load().await?, collection_id).await?;
        let ident = TableIdent::new(self.table.namespace().clone(), name);
        self.load_table(&ident).await
    }

    /// Resolve the linked table once and bind a writer to this Collection.
    ///
    /// Supply a private local scratch directory. Share one [`ItemWriter`] per
    /// physical table and drop it before unlinking or changing the association.
    /// A writer rejects a replacement table with a different UUID; a newly
    /// opened writer resolves the current table by name.
    ///
    /// # Errors
    ///
    /// Returns the lookup errors of [`Self::item_table`] or an error if the
    /// catalog table name cannot be used in a relative link.
    pub async fn item_writer(
        &self,
        collection_id: &str,
        scratch_root: PathBuf,
    ) -> Result<ItemWriter> {
        let table = self.item_table(collection_id).await?;
        let name = self.table.name();
        if !is_table_name(name) {
            return Err(Error::InvalidItemTable {
                collection: collection_id.into(),
                table: table.identifier().name().into(),
                reason: format!("catalog table `{name}` cannot be used in a relative link"),
            });
        }
        Ok(ItemWriter::new(
            self.catalog.clone(),
            table.identifier().clone(),
            table.metadata().uuid(),
            collection_id,
            format!("./{name}{}", fragment(collection_id)),
            scratch_root,
        ))
    }

    /// Remove the link from the Collection `collection_id` to its Item table.
    ///
    /// Only the link goes. The Iceberg table stays registered with all its
    /// Items, and [`StacCatalog::link_item_table`] can link it again. The table
    /// doesn't have to exist, so this also clears a broken link. An
    /// [`ItemWriter`](crate::ItemWriter) that is already open keeps working,
    /// so drop it first.
    ///
    /// Each Item keeps its `collection` link to the records table, even if the
    /// Collection is later deleted. Linking the table again doesn't backfill
    /// or rewrite those links. icestac doesn't unregister or purge Item
    /// tables; use your Iceberg catalog's tools.
    ///
    /// # Errors
    ///
    /// [`Error::CollectionNotFound`] if there is no such Collection and
    /// [`Error::NoItemTable`] if it has no link.
    pub async fn unlink_item_table(&self, collection_id: &str) -> Result<()> {
        let (table, mut records, _) = self.snapshot().await?;
        let position = find_collection(&records, collection_id)?;
        let links = records[position].links_mut()?;
        let index = links
            .iter()
            .position(is_item_link)
            .ok_or_else(|| Error::NoItemTable(collection_id.to_owned()))?;
        links.remove(index);
        self.commit(&table, &records).await
    }

    async fn create(&self, mut record: Record, parents: &[&str]) -> Result<()> {
        record.check()?;
        let (table, mut records, root) = self.snapshot().await?;
        let id = record.id().to_owned();
        if records.iter().any(|stored| stored.id() == id) {
            return Err(Error::DuplicateRecordId(id));
        }

        let default = [root.as_str()];
        let parents = if parents.is_empty() {
            &default
        } else {
            parents
        };
        let mut managed = vec![
            Link::new(fragment(&id), "self"),
            Link::new(fragment(&root), "root"),
        ];
        managed.extend(place(&mut records, &id, parents, &[])?);
        record.links_mut()?.splice(0..0, managed);
        records.push(record);
        self.commit(&table, &records).await
    }

    async fn replace(&self, mut record: Record) -> Result<()> {
        let (table, mut records, _) = self.snapshot().await?;
        let position = find_record(&records, record.id())?;
        records[position].materialize()?;
        let stored = &records[position];
        let refused = |reason| {
            Err(Error::InvalidChange {
                id: stored.id().to_owned(),
                reason,
            })
        };
        if stored.is_collection() != record.is_collection() {
            return refused("a Catalog cannot become a Collection, or the reverse");
        }
        if record
            .links()
            .iter()
            .any(|link| is_managed(link) && !stored.links().contains(link))
        {
            return refused(
                "a submitted `self`, `root`, `parent`, `child` or Iceberg `items` link differs from the stored ones",
            );
        }
        record.links_mut()?.retain(|link| !is_managed(link));
        record.check()?;
        let kept = records[position].links_mut()?.drain(..).filter(is_managed);
        record.links_mut()?.splice(0..0, kept);
        records[position] = record;
        self.commit(&table, &records).await
    }

    /// Keep the validated hierarchy and its exact commit base together.
    async fn snapshot(&self) -> Result<(Table, Vec<Record>, String)> {
        let table = self.load().await?;
        let mut records = Vec::new();
        if table.metadata().current_snapshot().is_some() {
            let mut batches = table
                .scan()
                .build()?
                .to_arrow(ArrowReaderOptions::builder().build())
                .await?;
            while let Some(batch) = batches.try_next().await? {
                let batch = Arc::new(batch);
                for index in 0..batch.num_rows() {
                    records.push(Record::stored(batch.clone(), index)?);
                }
            }
        }
        let root = validate(&self.table, &records)?.to_owned();
        Ok((table, records, root))
    }

    async fn load(&self) -> Result<Table> {
        let table = self.load_table(&self.table).await?;
        schema::check(table.current_schema_ref().as_ref())?;
        Ok(table)
    }

    async fn load_table(&self, ident: &TableIdent) -> Result<Table> {
        self.catalog.load_table(ident).await.map_err(|source| {
            let table = ident.clone();
            let kind = source.kind();
            let source = Box::new(source);
            match kind {
                ErrorKind::NamespaceNotFound | ErrorKind::TableNotFound => {
                    Error::TableNotFound { table, source }
                }
                _ => Error::TableLoad { table, source },
            }
        })
    }

    /// Write `records` to one new data file and swap it for every live file of
    /// `table` in a single commit that fails if the table has changed.
    async fn commit(&self, table: &Table, records: &[Record]) -> Result<()> {
        validate(&self.table, records)?;
        let schema = table.current_schema_ref();
        let arrow = Arc::new(schema_to_arrow_schema(schema.as_ref())?);
        let batch = stored::rewrite(&arrow, records)?;
        self.overwrite(table, batch).await
    }

    /// Stage the complete snapshot and clean up only a known failed publication.
    async fn overwrite(&self, table: &Table, batch: RecordBatch) -> Result<()> {
        let schema = table.current_schema_ref();
        let removals = self.live_files(table).await?;

        let properties = table.metadata().table_properties();
        let rolling = RollingFileWriterBuilder::new(
            ParquetWriterBuilder::from_table_properties(&properties, schema)?,
            properties.write_target_file_size_bytes()?,
            table.file_io().clone(),
            DefaultLocationGenerator::new(table.metadata())?,
            DefaultFileNameGenerator::new(
                Uuid::new_v4().to_string(),
                None,
                DataFileFormat::Parquet,
            ),
        );
        let mut writer = DataFileWriterBuilder::new(rolling).build(None).await?;
        writer.write(batch).await?;
        let additions = writer.close().await?;
        let staged: Vec<String> = additions
            .iter()
            .map(|file| file.file_path().to_owned())
            .collect();

        let published = publish(self.catalog.clone(), table, additions, removals).await;
        match published {
            Ok(_) => Ok(()),
            // The commit may have landed, so the new file may be live.
            Err(error @ Error::CommitUnknown { .. }) => Err(error),
            Err(error) => {
                for path in staged {
                    if let Err(source) = table.file_io().delete(&path).await {
                        tracing::warn!(
                            table = %self.table, path, %source,
                            "could not delete an unpublished STAC catalog data file"
                        );
                    }
                }
                Err(error)
            }
        }
    }

    /// List the data files a full rewrite must remove.
    async fn live_files(&self, table: &Table) -> Result<Vec<DataFile>> {
        let Some(snapshot) = table.metadata().current_snapshot() else {
            return Ok(Vec::new());
        };
        let manifests = table.manifest_list_reader(snapshot).load().await?;
        let reader = table.manifest_reader();
        let mut files = Vec::new();
        for entry in manifests.entries() {
            let manifest = reader.read(entry).await?;
            for live in manifest.entries().iter().filter(|file| file.is_alive()) {
                let file = live.data_file();
                if entry.content != ManifestContentType::Data
                    || file.content_type() != DataContentType::Data
                {
                    // A rewrite that drops data files would orphan these deletes.
                    return Err(Error::UnsupportedLayout {
                        table: self.table.clone(),
                        reason: "snapshot has live delete files",
                    });
                }
                files.push(file.clone());
            }
        }
        Ok(files)
    }
}

/// Submitted or edited STAC model, or a reference to an unchanged Arrow row.
// Same unboxed shape as `stac::Value`, which the public API returns.
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
enum Record {
    Catalog(Catalog),
    Collection(Collection),
    Stored {
        batch: Arc<RecordBatch>,
        index: usize,
        id: String,
        collection: bool,
        links: Vec<Link>,
    },
}

impl Record {
    fn id(&self) -> &str {
        match self {
            Self::Stored { id, .. } => id,
            Self::Catalog(catalog) => &catalog.id,
            Self::Collection(collection) => &collection.id,
        }
    }

    fn links(&self) -> &[Link] {
        match self {
            Self::Stored { links, .. } => links,
            Self::Catalog(catalog) => &catalog.links,
            Self::Collection(collection) => &collection.links,
        }
    }

    fn links_mut(&mut self) -> Result<&mut Vec<Link>> {
        self.materialize()?;
        Ok(match self {
            Self::Catalog(catalog) => &mut catalog.links,
            Self::Collection(collection) => &mut collection.links,
            Self::Stored { .. } => unreachable!("materialized above"),
        })
    }

    fn item_table(&self) -> Option<&str> {
        self.links().iter().find_map(item_table_name)
    }

    /// Add a managed link after the others, ahead of the producer's own links.
    fn add_managed(&mut self, link: Link) -> Result<()> {
        let links = self.links_mut()?;
        let after_managed = links
            .iter()
            .rposition(is_managed)
            .map_or(0, |last| last + 1);
        links.insert(after_managed, link);
        Ok(())
    }

    /// Drop this record's `child` link to `id`, if it has one.
    fn remove_child(&mut self, id: &str) -> Result<()> {
        if let Some(index) = self
            .links()
            .iter()
            .position(|link| link.rel == "child" && target(link).as_deref() == Some(id))
        {
            self.links_mut()?.remove(index);
        }
        Ok(())
    }

    /// Check a submitted record on its own, before looking at the table.
    fn check(&self) -> Result<()> {
        let (description, license) = match self {
            Self::Stored { .. } => unreachable!("only submitted records are checked"),
            Self::Catalog(catalog) => (&catalog.description, None),
            Self::Collection(collection) => (&collection.description, Some(&collection.license)),
        };
        let reason = if self.id().is_empty() {
            "`id` is empty"
        } else if description.is_empty() {
            "`description` is empty"
        } else if license.is_some_and(String::is_empty) {
            "a Collection needs a `license`"
        } else if self.links().iter().any(is_managed) {
            "`self`, `root`, `parent`, `child` and Iceberg `items` links are managed by icestac"
        } else {
            return Ok(());
        };
        Err(Error::InvalidRecord {
            id: self.id().to_owned(),
            reason,
        })
    }

    fn to_row(&self) -> Result<rows::Object> {
        let json = match self {
            Self::Stored { .. } => unreachable!("unchanged rows stay in Arrow"),
            Self::Catalog(catalog) => serde_json::to_value(catalog),
            Self::Collection(collection) => serde_json::to_value(collection),
        };
        match json.map_err(record_json)? {
            Json::Object(row) => Ok(row),
            _ => Err(Error::InvalidRecord {
                id: self.id().to_owned(),
                reason: "the record does not serialize to a JSON object",
            }),
        }
    }

    fn from_row(row: rows::Object) -> Result<Self> {
        let collection = row.get("type").and_then(Json::as_str) == Some("Collection");
        let row = Json::Object(row);
        // `stac` rejects any other `type` when it deserializes a Catalog.
        if collection {
            serde_json::from_value(row).map(Self::Collection)
        } else {
            serde_json::from_value(row).map(Self::Catalog)
        }
        .map_err(record_json)
    }

    fn into_value(self) -> Value {
        match self {
            Self::Stored { .. } => unreachable!("only decoded records are returned"),
            Self::Catalog(catalog) => Value::Catalog(catalog),
            Self::Collection(collection) => Value::Collection(collection),
        }
    }
}

fn record_json(source: serde_json::Error) -> Error {
    Error::CatalogJson {
        field: "record".into(),
        source,
    }
}

/// The href of a managed link to the record `id` in the same table.
fn fragment(id: &str) -> String {
    format!("#id={}", utf8_percent_encode(id, FRAGMENT))
}

/// The record ID that a `#id=` fragment link refers to.
fn target(link: &Link) -> Option<String> {
    let encoded = link.href.strip_prefix("#id=")?;
    let id = percent_decode_str(encoded).decode_utf8().ok()?;
    Some(id.into_owned())
}

/// Whether icestac owns this link, so producers may not submit it.
fn is_managed(link: &Link) -> bool {
    matches!(link.rel.as_str(), "self" | "root" | "parent" | "child") || is_item_link(link)
}

/// Whether this link claims an Iceberg Item table, valid or not.
fn is_item_link(link: &Link) -> bool {
    link.rel == "items" && link.r#type.as_deref() == Some(ICEBERG_ITEMS)
}

/// The table that an Iceberg `items` link names, if its href is `./<table>`.
fn item_table_name(link: &Link) -> Option<&str> {
    let name = link.href.strip_prefix("./")?;
    (is_item_link(link) && is_table_name(name)).then_some(name)
}

/// Whether `name` can follow `./` in an href without escaping or traversal.
fn is_table_name(name: &str) -> bool {
    let unreserved = |byte: u8| byte.is_ascii_alphanumeric() || b"-._~".contains(&byte);
    !matches!(name, "" | "." | "..") && name.bytes().all(unreserved)
}

/// The position of the record `id` in `records`.
fn find_record(records: &[Record], id: &str) -> Result<usize> {
    records
        .iter()
        .position(|record| record.id() == id)
        .ok_or_else(|| Error::RecordNotFound(id.to_owned()))
}

/// Add a `child` link for `id` to each of `parents` that is not in `current`,
/// and return the matching `parent` links for all of `parents`.
fn place(
    records: &mut [Record],
    id: &str,
    parents: &[&str],
    current: &[String],
) -> Result<Vec<Link>> {
    let mut links = Vec::new();
    for (position, parent) in parents.iter().enumerate() {
        if parents[..position].contains(parent) {
            return Err(Error::InvalidRecord {
                id: id.to_owned(),
                reason: "a parent is listed more than once",
            });
        }
        let Some(stored) = records.iter_mut().find(|stored| stored.id() == *parent) else {
            return Err(Error::ParentNotFound {
                id: id.to_owned(),
                parent: (*parent).to_owned(),
            });
        };
        if !current.iter().any(|current| current == parent) {
            stored.add_managed(Link::new(fragment(id), "child"))?;
        }
        links.push(Link::new(fragment(parent), "parent"));
    }
    Ok(links)
}

fn find_collection(records: &[Record], id: &str) -> Result<usize> {
    records
        .iter()
        .position(|r| r.is_collection() && r.id() == id)
        .ok_or_else(|| Error::CollectionNotFound(id.to_owned()))
}

/// Return the position to link, or `None` if the link already exists.
fn claim(records: &[Record], id: &str, name: &str) -> Result<Option<usize>> {
    let invalid = |reason: String| Error::InvalidItemTable {
        collection: id.to_owned(),
        table: name.to_owned(),
        reason,
    };
    if !is_table_name(name) {
        return Err(invalid(
            "a table name may only use ASCII letters, digits, `-`, `.`, `_` and `~`, and cannot be `.` or `..`".into(),
        ));
    }
    let position = find_collection(records, id)?;
    if let Some(linked) = records[position].item_table() {
        return if linked == name {
            Ok(None)
        } else {
            Err(invalid(format!("the Collection already links `{linked}`")))
        };
    }
    let owner = records
        .iter()
        .find(|record| record.item_table() == Some(name));
    match owner {
        Some(owner) => Err(invalid(format!("`{}` already links it", owner.id()))),
        None => Ok(Some(position)),
    }
}

#[cfg(test)]
mod tests;
