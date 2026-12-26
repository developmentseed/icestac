//! STAC Catalogs and Collections stored as rows of one Iceberg table.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use futures::TryStreamExt;
use iceberg::arrow::{ArrowReaderOptions, schema_to_arrow_schema};
use iceberg::spec::{
    DataContentType, DataFile, DataFileFormat, FormatVersion, ManifestContentType,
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

use crate::writer::guard::{Action, publish};
use crate::{Error, Result};

mod rows;
mod schema;

/// Media type that marks an `items` link to a Collection's Iceberg table.
const ICEBERG_ITEMS: &str = "application/x-apache-iceberg";

/// Bytes written literally in a `#id=` fragment: the RFC 3986 unreserved set.
const FRAGMENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// A STAC catalog tree stored in one Iceberg table.
///
/// The table holds one row per STAC Catalog or Collection. Both types share
/// one ID space. The hierarchy lives only in each record's `links`: every
/// record has a `self` and a `root` link, and each parent/child relationship
/// is a `parent` link on the child plus a `child` link on the parent. These
/// managed links use `#id=<percent-encoded id>` fragments that refer to rows
/// of the same table snapshot.
///
/// Every mutation reads the whole table, checks the resulting hierarchy and
/// replaces the table's data in one Iceberg commit against the snapshot it
/// read. A concurrent change makes the commit fail with
/// [`Error::CommitConflict`] rather than being overwritten. After
/// [`Error::CommitUnknown`], reload before deciding whether to retry.
///
/// Records round trip through the `stac` models, so a value read back equals
/// the submitted one after `stac` normalization plus the managed links.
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
        root.links_mut()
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
        if !self.read(&table).await?.is_empty() {
            return Err(Error::CatalogInitialized(self.table.clone()));
        }
        let records = vec![root];
        validate(&self.table, &records)?;
        self.commit(&table, &records).await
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
    /// starts without an Item table. Its `extent` is stored unchanged, and the
    /// `bbox`, `geometry`, `start_datetime` and `end_datetime` columns are
    /// derived from the first bounding box and first interval.
    pub async fn create_collection(&self, collection: Collection, parents: &[&str]) -> Result<()> {
        self.create(Record::Collection(collection), parents).await
    }

    /// Return the Catalog or Collection with this ID, if there is one.
    pub async fn get(&self, id: &str) -> Result<Option<Value>> {
        let table = self.load().await?;
        let records = self.read(&table).await?;
        let found = records.into_iter().find(|record| record.id() == id);
        Ok(found.map(Record::into_value))
    }

    /// Return every Catalog and Collection in the table's current snapshot.
    pub async fn list(&self) -> Result<Vec<Value>> {
        let table = self.load().await?;
        let records = self.read(&table).await?;
        Ok(records.into_iter().map(Record::into_value).collect())
    }

    async fn create(&self, mut record: Record, parents: &[&str]) -> Result<()> {
        record.check()?;
        let table = self.load().await?;
        let mut records = self.read(&table).await?;
        // Checking the stored hierarchy first also finds the root.
        let root = validate(&self.table, &records)?.to_owned();
        let id = record.id().to_owned();
        if records.iter().any(|stored| stored.id() == id) {
            return Err(Error::DuplicateRecordId(id));
        }

        let parents = if parents.is_empty() {
            vec![root.as_str()]
        } else {
            parents.to_vec()
        };
        let mut managed = vec![
            Link::new(fragment(&id), "self"),
            Link::new(fragment(&root), "root"),
        ];
        for (position, parent) in parents.iter().enumerate() {
            if parents[..position].contains(parent) {
                return Err(Error::InvalidRecord {
                    id,
                    reason: "a parent is listed more than once",
                });
            }
            let Some(stored) = records.iter_mut().find(|stored| stored.id() == *parent) else {
                return Err(Error::ParentNotFound {
                    id,
                    parent: (*parent).to_owned(),
                });
            };
            // Keep managed links together, ahead of the producer's own links.
            let links = stored.links_mut();
            let after_managed = links
                .iter()
                .rposition(is_managed)
                .map_or(0, |last| last + 1);
            links.insert(after_managed, Link::new(fragment(&id), "child"));
            managed.push(Link::new(fragment(parent), "parent"));
        }
        record.links_mut().splice(0..0, managed);
        records.push(record);

        validate(&self.table, &records)?;
        self.commit(&table, &records).await
    }

    async fn load(&self) -> Result<Table> {
        let table = self
            .catalog
            .load_table(&self.table)
            .await
            .map_err(|source| {
                let table = self.table.clone();
                let kind = source.kind();
                let source = Box::new(source);
                match kind {
                    ErrorKind::NamespaceNotFound | ErrorKind::TableNotFound => {
                        Error::TableNotFound { table, source }
                    }
                    _ => Error::TableLoad { table, source },
                }
            })?;
        schema::check(table.current_schema_ref().as_ref())?;
        Ok(table)
    }

    /// Decode every row of the table's current snapshot.
    async fn read(&self, table: &Table) -> Result<Vec<Record>> {
        if table.metadata().current_snapshot().is_none() {
            return Ok(Vec::new());
        }
        let arrow = Arc::new(schema_to_arrow_schema(table.current_schema_ref().as_ref())?);
        let batches: Vec<RecordBatch> = table
            .scan()
            .build()?
            .to_arrow(ArrowReaderOptions::builder().build())
            .await?
            .try_collect()
            .await?;
        let mut records = Vec::new();
        for batch in &batches {
            for row in rows::decode(&arrow, batch)? {
                records.push(Record::from_row(row)?);
            }
        }
        Ok(records)
    }

    /// Write `records` to one new data file and swap it for every live file of
    /// `table` in a single commit that fails if the table has changed.
    async fn commit(&self, table: &Table, records: &[Record]) -> Result<()> {
        let schema = table.current_schema_ref();
        let arrow = Arc::new(schema_to_arrow_schema(schema.as_ref())?);
        let rows = records.iter().map(Record::to_row).collect::<Result<_>>()?;
        let batch = rows::encode(&arrow, rows)?;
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

        let published = publish(
            Action::Overwrite,
            self.catalog.clone(),
            table,
            additions,
            removals,
        )
        .await;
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

/// Check the rules that span records and return the root Catalog's ID.
///
/// Requires unique IDs, one `self` and one `root` link per record, a single
/// parentless record that is a Catalog, reciprocal parent/child links
/// between existing records, and a hierarchy without cycles in which the
/// root reaches every record.
fn validate<'a>(table: &TableIdent, records: &'a [Record]) -> Result<&'a str> {
    struct Node<'a> {
        record: &'a Record,
        root: String,
        parents: Vec<String>,
        children: Vec<String>,
    }
    let graph = |reason: String| Error::CatalogGraph {
        table: table.clone(),
        reason,
    };

    let mut nodes: HashMap<&str, Node> = HashMap::new();
    for record in records {
        let id = record.id();
        let (mut selves, mut roots) = (0, Vec::new());
        let (mut parents, mut children) = (Vec::new(), Vec::new());
        for link in record.links() {
            let rel = link.rel.as_str();
            if !matches!(rel, "self" | "root" | "parent" | "child") {
                continue;
            }
            let target = target(link).ok_or_else(|| {
                graph(format!(
                    "`{id}` has a `{rel}` link that is not an `#id=` fragment"
                ))
            })?;
            match rel {
                "self" if target == id => selves += 1,
                "self" => return Err(graph(format!("`{id}` has a `self` link to `{target}`"))),
                "root" => roots.push(target),
                "parent" => parents.push(target),
                _ => children.push(target),
            }
        }
        if selves != 1 || roots.len() != 1 {
            return Err(graph(format!(
                "`{id}` needs exactly one `self` and one `root` link"
            )));
        }
        let root = roots.remove(0);
        let node = Node {
            record,
            root,
            parents,
            children,
        };
        if nodes.insert(id, node).is_some() {
            return Err(graph(format!("ID `{id}` occurs more than once")));
        }
    }

    let mut parentless = nodes.values().filter(|node| node.parents.is_empty());
    let root = match (parentless.next(), parentless.next()) {
        (Some(node), None) if matches!(node.record, Record::Catalog(_)) => node.record.id(),
        _ => {
            return Err(graph(
                "expected exactly one record without a parent, the root Catalog".into(),
            ));
        }
    };
    for (id, node) in &nodes {
        if node.root != root {
            return Err(graph(format!(
                "`{id}` has a `root` link to `{}`, not `{root}`",
                node.root
            )));
        }
        for (targets, rel) in [(&node.parents, "parent"), (&node.children, "child")] {
            for (position, target) in targets.iter().enumerate() {
                let other = nodes.get(target.as_str()).ok_or_else(|| {
                    graph(format!("`{id}` has a `{rel}` link to missing `{target}`"))
                })?;
                let back = if rel == "parent" {
                    &other.children
                } else {
                    &other.parents
                };
                let reciprocal = back.iter().any(|back| back == id);
                if target == id || targets[..position].contains(target) || !reciprocal {
                    return Err(graph(format!(
                        "`{id}` and `{target}` need one reciprocal pair of `parent` and `child` links"
                    )));
                }
            }
        }
    }

    // Depth-first walk over `child` links. `false` marks a record on the
    // current path, so meeting one again is a cycle. `true` marks a
    // finished record, which a second placement may reach again.
    let mut finished = HashMap::from([(root, false)]);
    let mut path = vec![(root, 0)];
    while let Some(&(id, next)) = path.last() {
        let Some(child) = nodes[id].children.get(next) else {
            finished.insert(id, true);
            path.pop();
            continue;
        };
        path.last_mut().expect("path is not empty").1 += 1;
        match finished.get(child.as_str()) {
            Some(true) => {}
            Some(false) => return Err(graph(format!("cycle through `{child}`"))),
            None => {
                finished.insert(child, false);
                path.push((child, 0));
            }
        }
    }
    if let Some(id) = nodes.keys().find(|id| !finished.contains_key(*id)) {
        return Err(graph(format!("`{id}` is not reachable from `{root}`")));
    }
    Ok(root)
}

/// One row of the table as its `stac` model.
// Same unboxed shape as `stac::Value`, which the public API returns.
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
enum Record {
    Catalog(Catalog),
    Collection(Collection),
}

impl Record {
    fn id(&self) -> &str {
        match self {
            Self::Catalog(catalog) => &catalog.id,
            Self::Collection(collection) => &collection.id,
        }
    }

    fn links(&self) -> &[Link] {
        match self {
            Self::Catalog(catalog) => &catalog.links,
            Self::Collection(collection) => &collection.links,
        }
    }

    fn links_mut(&mut self) -> &mut Vec<Link> {
        match self {
            Self::Catalog(catalog) => &mut catalog.links,
            Self::Collection(collection) => &mut collection.links,
        }
    }

    /// Check a submitted record on its own, before looking at the table.
    fn check(&self) -> Result<()> {
        let (description, license) = match self {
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
    matches!(link.rel.as_str(), "self" | "root" | "parent" | "child")
        || (link.rel == "items" && link.r#type.as_deref() == Some(ICEBERG_ITEMS))
}

#[cfg(test)]
mod tests;
