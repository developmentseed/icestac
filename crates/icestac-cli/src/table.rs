use std::num::NonZeroUsize;
use std::path::PathBuf;

use clap::Subcommand;
use iceberg::spec::{
    NullOrder, PartitionSpec, SortDirection, SortField, SortOrder, TableProperties, Transform,
};
use icestac::{Error, ItemTableOptions, item_schema};
use serde_json::json;

use crate::{Settings, input, open_catalog, write_json};

#[derive(Subcommand)]
pub(crate) enum TableCommand {
    /// Create and link an empty Item table. Does not validate or load rows.
    Create {
        collection: String,
        #[arg(long)]
        name: String,
        /// Local Arrow IPC file, saved IPC stream or Parquet file.
        #[arg(long, value_name = "FILE")]
        schema_from: PathBuf,
        /// Repeat in key order. Transforms: identity, year, month, day, hour.
        #[arg(long, value_name = "TRANSFORM:FIELD")]
        partition: Vec<String>,
        /// Ascending, nulls first. Repeat in key order.
        #[arg(long, value_name = "FIELD")]
        sort: Vec<String>,
        /// Only write.parquet.row-group-size-bytes is supported (positive byte target).
        #[arg(long = "property", value_name = "KEY=VALUE", value_parser = parse_property)]
        row_group_size_bytes: Option<NonZeroUsize>,
    },
    /// Adopt an existing Item table. Stop writes during validation and linking.
    Link { collection: String, name: String },
}

fn parse_property(value: &str) -> Result<NonZeroUsize, &'static str> {
    let (key, bytes) = value.split_once('=').ok_or("expected KEY=VALUE")?;
    if key != TableProperties::PROPERTY_PARQUET_ROW_GROUP_SIZE_BYTES {
        return Err("only write.parquet.row-group-size-bytes is supported");
    }
    bytes.parse().map_err(|_| "expected a positive byte count")
}

impl TableCommand {
    /// Validate local inputs before accessing the catalog, then acknowledge the link.
    pub(crate) async fn run(self, settings: Settings) -> Result<(), String> {
        let (collection, name, result) = match self {
            Self::Create {
                collection,
                name,
                schema_from,
                partition,
                sort,
                row_group_size_bytes,
            } => {
                let schema = item_schema(&input::open(&schema_from)?.schema())
                    .map_err(|_| "input schema is not a supported Item schema")?;
                let spec = if partition.is_empty() {
                    None
                } else {
                    let mut builder = PartitionSpec::builder(schema.clone());
                    for key in partition {
                        let (op, field) = key
                            .split_once(':')
                            .ok_or("expected --partition TRANSFORM:FIELD")?;
                        let transform = match op {
                            "identity" => Transform::Identity,
                            "year" => Transform::Year,
                            "month" => Transform::Month,
                            "day" => Transform::Day,
                            "hour" => Transform::Hour,
                            _ => return Err(format!("unsupported partition transform {op:?}")),
                        };
                        let target = if transform == Transform::Identity {
                            field.to_owned()
                        } else {
                            format!("{field}_{op}")
                        };
                        builder = builder
                            .add_partition_field(field, target, transform)
                            .map_err(|_| format!("invalid partition key {key:?}"))?;
                    }
                    Some(
                        builder
                            .build()
                            .map_err(|_| "invalid partition specification")?
                            .into(),
                    )
                };
                let order = if sort.is_empty() {
                    None
                } else {
                    let mut builder = SortOrder::builder();
                    for field in sort {
                        let source = schema
                            .field_by_name(&field)
                            .ok_or_else(|| format!("unknown sort field {field:?}"))?;
                        builder.with_sort_field(SortField {
                            source_id: source.id,
                            transform: Transform::Identity,
                            direction: SortDirection::Ascending,
                            null_order: NullOrder::First,
                        });
                    }
                    Some(builder.build(&schema).map_err(|_| "invalid sort order")?)
                };
                let (stac, _) = open_catalog(settings).await?;
                let result = stac
                    .create_item_table_with_options(
                        &collection,
                        &name,
                        schema,
                        ItemTableOptions {
                            partition_spec: spec,
                            sort_order: order,
                            row_group_size_bytes,
                        },
                    )
                    .await;
                (collection, name, result)
            }
            Self::Link { collection, name } => {
                let (stac, _) = open_catalog(settings).await?;
                let result = stac.link_item_table(&collection, &name).await;
                (collection, name, result)
            }
        };
        result.map_err(|err| {
            let message = match err {
                Error::ItemTableNotLinked { .. } => "table created but link unconfirmed; inspect the Collection and table registration, then use `table link` if needed",
                Error::CollectionNotFound(_) => "Collection not found",
                Error::TableNotFound { .. } => "table not found",
                Error::InvalidItemTable { .. } => "check table name, ownership and Collection values; use `table link` for an existing table",
                Error::UnsupportedLayout { reason, .. } => reason,
                Error::CommitConflict { .. } => "commit conflict; reload the catalog before retrying",
                Error::CommitUnknown { .. } => "commit outcome unknown; inspect the link before retrying",
                _ => "table setup failed; inspect the Collection and table registration before retrying",
            };
            format!("Collection {collection:?}, table {name:?}: {message}")
        })?;
        write_json(&json!({"collection": collection, "table": name})).map_err(String::from)
    }
}
