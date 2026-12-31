mod compact;
mod input;
mod table;

use std::collections::HashMap;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::{env, fs};

use clap::{Parser, Subcommand};
use iceberg::io::{LocalFsStorageFactory, StorageFactory};
use iceberg::{Catalog as IcebergCatalog, NamespaceIdent, TableIdent};
use iceberg_catalog_loader::{CatalogLoader, supported_types};
use iceberg_storage_opendal::OpenDalStorageFactory;
use icestac::{Error, StacCatalog, WriteMode};
use serde::{Deserialize, Serialize};
use serde_json::json;
use stac::{Catalog, Collection, Value};

#[derive(Parser)]
#[command(version, about = "Manage STAC records in Iceberg")]
struct Cli {
    /// TOML settings file. Alternatively, set ICESTAC_CONFIG_JSON.
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Initialize the records table with a root Catalog.
    Init {
        #[arg(long, default_value = "root")]
        root_id: String,
        #[arg(long)]
        description: String,
    },
    /// Access STAC Catalog records.
    #[command(subcommand)]
    Catalog(RecordCommand),
    /// Access STAC Collection records.
    #[command(subcommand)]
    Collection(RecordCommand),
    /// Create or adopt an Item table for a Collection.
    #[command(subcommand)]
    Table(table::TableCommand),
    /// Compact whole Item partitions offline. Exclude writers and relinking until exit.
    Compact(compact::Compact),
    /// Upsert one local Arrow IPC or Parquet file into the linked Item table.
    Load {
        collection: String,
        file: PathBuf,
        /// Assume all IDs are new. Does not check live IDs; replay can create duplicates.
        #[arg(long)]
        append: bool,
    },
}

#[derive(Clone, Copy)]
enum Kind {
    Catalog,
    Collection,
}

#[derive(Subcommand)]
enum RecordCommand {
    /// Add one STAC JSON record under the root or the specified parents.
    Add {
        file: PathBuf,
        /// Parent ID. Repeat for multiple parents.
        #[arg(long = "parent", value_name = "ID")]
        parents: Vec<String>,
    },
    /// Print one record as JSON.
    Get { id: String },
    /// Print all records of this type as a JSON array, in no particular order.
    List {
        /// Only direct children of this Catalog or Collection.
        #[arg(long, value_name = "ID")]
        parent: Option<String>,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    catalog: CatalogSettings,
    storage: String,
    scratch_root: Option<PathBuf>,
    namespace: Option<String>,
    table: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogSettings {
    #[serde(rename = "type")]
    kind: String,
    name: String,
    #[serde(default)]
    properties: HashMap<String, String>,
}

impl Settings {
    // Parser and backend errors can include the source text or a connection URI.
    fn read(path: Option<&Path>, json: Option<&str>) -> Result<Self, &'static str> {
        match (path, json) {
            (Some(path), None) => {
                let text = fs::read_to_string(path).map_err(|_| "cannot read --config file")?;
                toml::from_str(&text)
                    .map_err(|_| "invalid --config TOML; check settings and string properties")
            }
            (None, Some(text)) => serde_json::from_str(text)
                .map_err(|_| "invalid ICESTAC_CONFIG_JSON; check settings and string properties"),
            _ => Err("provide exactly one of --config or ICESTAC_CONFIG_JSON"),
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(Cli::parse()).await {
        Ok(code) => code,
        Err(message) => {
            eprintln!("icestac: {message}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<ExitCode, String> {
    let json = env::var_os("ICESTAC_CONFIG_JSON")
        .map(|v| {
            v.into_string()
                .map_err(|_| "ICESTAC_CONFIG_JSON must be UTF-8")
        })
        .transpose()?;
    let settings = Settings::read(cli.config.as_deref(), json.as_deref())?;
    match cli.command {
        Command::Compact(c) => return c.run(settings).await,
        Command::Table(command) => command.run(settings).await,
        Command::Load {
            collection,
            file,
            append,
        } => {
            let reader = input::open(&file)?;
            let mut scratch = tempfile::Builder::new();
            scratch.prefix("icestac-");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                scratch.permissions(fs::Permissions::from_mode(0o700));
            }
            let scratch = match &settings.scratch_root {
                Some(root) if !root.is_dir() => {
                    return Err("scratch_root must be an existing directory".into());
                }
                Some(root) => scratch.tempdir_in(root),
                None => scratch.tempdir(),
            }
            .map_err(
                |_| "cannot create private scratch directory; check scratch_root and permissions",
            )?;
            let (stac, _) = open_catalog(settings).await?;
            let writer = stac
                .item_writer(&collection, scratch.path().to_owned())
                .await
                .map_err(|err| match err {
                    Error::CollectionNotFound(_) => "Collection not found",
                    Error::NoItemTable(_) => "Collection has no linked Item table",
                    Error::TableNotFound { .. } => "linked Item table not found",
                    _ => "cannot resolve Item table; check catalog and storage access",
                })?;
            let mode = if append {
                WriteMode::Append
            } else {
                WriteMode::Upsert
            };
            let result = writer.write(reader, mode).await.map_err(load_error)?;
            if result.collection_links_replaced > 0 {
                eprintln!(
                    "warning: replaced collection links on {} of {} Items",
                    result.collection_links_replaced,
                    result.inserted + result.replaced
                );
            }
            write_json(&json!({"inserted": result.inserted, "replaced": result.replaced, "snapshot_id": result.snapshot_id})).map_err(String::from)
        }
        Command::Init {
            root_id,
            description,
        } => {
            open_catalog(settings)
                .await?
                .0
                .init(Catalog::new(&root_id, description))
                .await
                .map_err(record_write_error)?;
            write_json(&json!({"root_id": root_id})).map_err(String::from)
        }
        Command::Catalog(command) => {
            records(open_catalog(settings).await?.0, Kind::Catalog, command)
                .await
                .map_err(String::from)
        }
        Command::Collection(command) => {
            records(open_catalog(settings).await?.0, Kind::Collection, command)
                .await
                .map_err(String::from)
        }
    }?;
    Ok(ExitCode::SUCCESS)
}

async fn open_catalog(
    settings: Settings,
) -> Result<(StacCatalog, Arc<dyn IcebergCatalog>), &'static str> {
    let catalog = settings.catalog;
    if !supported_types()
        .iter()
        .any(|t| t.eq_ignore_ascii_case(catalog.kind.trim()))
    {
        return Err("unsupported catalog.type");
    }
    let storage: Arc<dyn StorageFactory> = match settings.storage.as_str() {
        "local" => Arc::new(LocalFsStorageFactory),
        "s3" => Arc::new(OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        }),
        _ => return Err("unsupported storage; expected local or s3"),
    };
    // SQL uses the warehouse as a physical path. LocalFs would treat s3:// as
    // a relative directory. REST warehouses can instead be logical names.
    if catalog.kind.trim().eq_ignore_ascii_case("sql") {
        let warehouse = catalog
            .properties
            .get("warehouse")
            .filter(|value| !value.trim().is_empty())
            .ok_or("SQL catalog requires catalog.properties.warehouse")?;
        match settings.storage.as_str() {
            "local" if warehouse.contains("://") && !warehouse.starts_with("file://") => {
                return Err("local storage requires a local SQL warehouse");
            }
            "s3" if !warehouse.starts_with("s3://") => {
                return Err("s3 storage requires an s3:// SQL warehouse");
            }
            _ => {}
        }
    }
    if catalog.name.trim().is_empty() {
        return Err("catalog.name must not be empty");
    }
    let namespace = settings.namespace.unwrap_or_else(|| "icestac".into());
    let table = settings.table.unwrap_or_else(|| "catalog".into());
    if namespace.trim().is_empty() || table.trim().is_empty() {
        return Err("namespace and table must not be empty");
    }
    let backend = CatalogLoader::from(catalog.kind.as_str())
        .with_storage_factory(storage)
        .load(catalog.name, catalog.properties)
        .await
        .map_err(|_| "cannot load Iceberg catalog; check catalog.properties and access")?;
    let stac = StacCatalog::new(
        backend.clone(),
        TableIdent::new(NamespaceIdent::new(namespace), table),
    );
    Ok((stac, backend))
}

async fn records(
    stac: StacCatalog,
    kind: Kind,
    command: RecordCommand,
) -> Result<(), &'static str> {
    match command {
        RecordCommand::Add { file, parents } => {
            let bytes = fs::read(file).map_err(|_| "cannot read STAC file")?;
            // Both native models default a missing `type`. Require it on input.
            let input: serde_json::Value =
                serde_json::from_slice(&bytes).map_err(|_| "invalid STAC JSON")?;
            let parents: Vec<_> = parents.iter().map(String::as_str).collect();
            let (id, result) = match kind {
                Kind::Catalog => {
                    if input["type"] != "Catalog" {
                        return Err("expected type Catalog");
                    }
                    let record: Catalog =
                        serde_json::from_value(input).map_err(|_| "invalid Catalog")?;
                    (
                        record.id.clone(),
                        stac.create_catalog(record, &parents).await,
                    )
                }
                Kind::Collection => {
                    if input["type"] != "Collection" {
                        return Err("expected type Collection");
                    }
                    let record: Collection =
                        serde_json::from_value(input).map_err(|_| "invalid Collection")?;
                    (
                        record.id.clone(),
                        stac.create_collection(record, &parents).await,
                    )
                }
            };
            result.map_err(record_write_error)?;
            write_json(&json!({"id": id}))
        }
        RecordCommand::List { parent } => {
            let parent = parent.as_deref();
            let list_error = |err| match err {
                Error::RecordNotFound(_) => "parent not found",
                Error::DuplicateRecordId(_) => "ambiguous parent ID",
                Error::InvalidRecord { reason, .. } => reason,
                _ => "cannot read catalog table",
            };
            match kind {
                Kind::Catalog => write_json(&stac.list_catalogs(parent).await.map_err(list_error)?),
                Kind::Collection => {
                    write_json(&stac.list_collections(parent).await.map_err(list_error)?)
                }
            }
        }
        RecordCommand::Get { id } => {
            let record = stac
                .get(&id)
                .await
                .map_err(|_| "cannot read catalog table")?;
            match (kind, record) {
                (Kind::Catalog, Some(Value::Catalog(record))) => write_json(&record),
                (Kind::Collection, Some(Value::Collection(record))) => write_json(&record),
                (Kind::Catalog, None) => Err("Catalog not found"),
                (Kind::Collection, None) => Err("Collection not found"),
                (Kind::Catalog, _) => Err("record is not a Catalog"),
                (Kind::Collection, _) => Err("record is not a Collection"),
            }
        }
    }
}

fn load_error(err: Error) -> String {
    match err {
        Error::InvalidValue { .. } => return err.to_string(),
        Error::SchemaMismatch { field, .. }
        | Error::FieldSchema { field, .. }
        | Error::InvalidType { field, .. }
        | Error::MissingField(field) => return format!("incompatible Item schema at {field:?}"),
        Error::BatchArrow { field, .. } => {
            return format!("cannot normalize input field {field:?}");
        }
        Error::EmptySubmission => "empty Item submission",
        Error::DuplicateId { .. } => "duplicate Item ID in input",
        Error::Reader(_) => "cannot read input batch",
        Error::ScratchIo { .. }
        | Error::ScratchIndex { .. }
        | Error::ScratchIpc { .. }
        | Error::ScratchSetupCleanup { .. } => {
            "writer scratch failed; check available space and permissions"
        }
        Error::TableNotFound { .. } => "linked Item table not found",
        Error::CommitConflict { .. } => "commit conflict; reload the table before retrying",
        Error::CommitUnknown { .. } | Error::AttemptWorkerLost(_) | Error::AttemptBlocked(_) => {
            "write outcome unknown; inspect the table before retrying"
        }
        _ => "load failed; inspect the table before retrying",
    }
    .into()
}

fn record_write_error(err: Error) -> &'static str {
    match err {
        Error::CatalogInitialized(_) => "catalog already initialized",
        Error::DuplicateRecordId(_) => "record ID already exists",
        Error::ParentNotFound { .. } => "parent not found",
        Error::InvalidRecord { reason, .. } => reason,
        Error::CommitConflict { .. } => "commit conflict; reload the catalog before retrying",
        Error::CommitUnknown { .. } => {
            "commit outcome unknown; inspect the catalog before retrying"
        }
        _ => "record write failed; inspect the catalog before retrying",
    }
}

fn write_json(value: &impl Serialize) -> Result<(), &'static str> {
    const FAILED: &str =
        "operation completed but writing JSON output failed; inspect state before retrying";
    let mut out = io::stdout().lock();
    serde_json::to_writer(&mut out, value).map_err(|_| FAILED)?;
    writeln!(out).map_err(|_| FAILED)
}

#[test]
fn native_properties_keep_punctuation_case_and_string_values() {
    let dir = tempfile::tempdir_in(env!("CARGO_MANIFEST_DIR")).unwrap();
    let file = dir.path().join("icestac.toml");
    fs::write(
        &file,
        r#"storage = "local"
[catalog]
type = "sql"
name = "local"
[catalog.properties]
"sql.bind-style" = "QMark"
"Custom.x-y" = " 001=true "
"#,
    )
    .unwrap();
    let env = r#"{"storage":"local","catalog":{"type":"sql","name":"local",
        "properties":{"sql.bind-style":"QMark","Custom.x-y":" 001=true "}}}"#;
    let expected = HashMap::from([
        ("sql.bind-style".to_owned(), "QMark".to_owned()),
        ("Custom.x-y".to_owned(), " 001=true ".to_owned()),
    ]);
    let from_file = Settings::read(Some(&file), None).unwrap();
    let from_env = Settings::read(None, Some(env)).unwrap();
    assert_eq!(from_file.catalog.properties, expected);
    assert_eq!(from_env.catalog.properties, expected);
}
