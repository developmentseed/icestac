//! Order the combined survivor and write stream, keeping one partition open at a time.
use std::sync::Arc;

use arrow_array::{RecordBatch, cast::AsArray};
use arrow_schema::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion::logical_expr::ident;
use futures::{SinkExt, StreamExt, TryStreamExt, channel::mpsc};
use iceberg::TableIdent;
use iceberg::arrow::{PartitionValueCalculator, arrow_struct_to_literal};
use iceberg::spec::{
    DataContentType, DataFile, Literal, NullOrder, PartitionKey, PartitionSpec, PrimitiveType,
    Schema, SortDirection, SortOrder, Struct, Transform, Type,
};
use iceberg::table::Table;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::{RollingFileWriter, RollingFileWriterBuilder};

use super::{TrackedParquet, native};
use crate::{Error, Result, SearchOptions};

pub(crate) fn validate_layout(
    table: &TableIdent,
    schema: &Schema,
    spec: &PartitionSpec,
    order: &SortOrder,
) -> Result<()> {
    let unsupported = |reason| Error::UnsupportedLayout {
        table: table.clone(),
        reason,
    };
    let scalar = |id| {
        schema.as_struct().fields().iter().any(|f| {
            f.id == id
                && matches!(
                    f.field_type.as_ref(),
                    Type::Primitive(
                        PrimitiveType::Boolean
                            | PrimitiveType::Int
                            | PrimitiveType::Long
                            | PrimitiveType::String
                            | PrimitiveType::Date
                            | PrimitiveType::Timestamp
                            | PrimitiveType::Timestamptz
                    )
                )
        })
    };
    if !spec.is_unpartitioned() {
        for field in spec.fields() {
            if !matches!(
                field.transform,
                Transform::Identity
                    | Transform::Year
                    | Transform::Month
                    | Transform::Day
                    | Transform::Hour
            ) || !scalar(field.source_id)
            {
                return Err(unsupported("unsupported partition transform or source"));
            }
        }
        PartitionValueCalculator::try_new(spec, schema)
            .map_err(native("bind partition transforms"))?;
    }
    if i32::try_from(order.order_id).is_err()
        || order.order_id < 0
        || (order.order_id == 0) != order.fields.is_empty()
    {
        return Err(unsupported("invalid sort order ID"));
    }
    for field in &order.fields {
        if field.transform != Transform::Identity || !scalar(field.source_id) {
            return Err(unsupported("unsupported sort transform or source"));
        }
    }
    Ok(())
}

type Builder =
    RollingFileWriterBuilder<TrackedParquet, DefaultLocationGenerator, DefaultFileNameGenerator>;
type Rolling =
    RollingFileWriter<TrackedParquet, DefaultLocationGenerator, DefaultFileNameGenerator>;

pub(super) enum BatchSink<'a> {
    Direct(&'a mut PartitionWriter),
    Sort(mpsc::Sender<RecordBatch>),
}

impl BatchSink<'_> {
    pub(super) async fn write(
        &mut self,
        batch: RecordBatch,
        operation: &'static str,
    ) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        match self {
            Self::Direct(writer) => writer.write(&batch, None, operation).await,
            Self::Sort(tx) => tx
                .send(batch)
                .await
                .map_err(|_| Error::rewrite_coverage(None, "layout stream stopped early")),
        }
    }
}

pub(super) struct PartitionWriter {
    table: Table,
    builder: Builder,
    current: Option<(Option<PartitionKey>, Rolling)>,
    files: Vec<DataFile>,
}

impl PartitionWriter {
    pub(super) fn new(table: &Table, builder: Builder) -> Self {
        Self {
            table: table.clone(),
            builder,
            current: None,
            files: Vec::new(),
        }
    }

    pub(super) async fn sort(
        &mut self,
        input: mpsc::Receiver<RecordBatch>,
        output: SchemaRef,
        options: SearchOptions,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<()> {
        let spec = self.table.metadata().default_partition_spec();
        let schema = self.table.current_schema_ref();
        let calculator = (!spec.is_unpartitioned())
            .then(|| PartitionValueCalculator::try_new(spec, &schema))
            .transpose()
            .map_err(native("resolve partition transforms"))?
            .map(Arc::new);
        let mut fields = output.fields().to_vec();
        let mut order = Vec::new();
        // Temporary keys lead the sort but never enter the physical schema.
        if let Some(calc) = &calculator
            && let DataType::Struct(keys) = calc.partition_arrow_type()
        {
            for key in keys {
                let mut name = format!("__icestac_partition_{}", fields.len());
                while output.field_with_name(&name).is_ok() {
                    name.push('_');
                }
                order.push(ident(&name).sort(true, true));
                fields.push(Arc::new(Field::new(name, key.data_type().clone(), true)));
            }
        }
        for key in &self.table.metadata().default_sort_order().fields {
            let field = schema
                .field_by_id(key.source_id)
                .expect("validated sort source");
            order.push(ident(&field.name).sort(
                key.direction == SortDirection::Ascending,
                key.null_order == NullOrder::First,
            ));
        }
        let augmented = Arc::new(ArrowSchema::new_with_metadata(
            fields,
            output.metadata().clone(),
        ));
        let input_schema = augmented.clone();
        let calc = calculator.clone();
        let batches = input
            .map(move |batch| {
                let Some(calc) = &calc else { return Ok(batch) };
                let keys = calc
                    .calculate(&batch)
                    .map_err(native("calculate partition keys"))?;
                let mut columns = batch.columns().to_vec();
                columns.extend_from_slice(keys.as_struct().columns());
                RecordBatch::try_new(input_schema.clone(), columns).map_err(|source| {
                    Error::RewriteArrow {
                        operation: "append partition keys",
                        source,
                    }
                })
            })
            .boxed();
        let ordering_error = |error| match error {
            Error::SearchExecution(source) => Error::RewriteOrder(source),
            other => other,
        };
        let mut sorted = crate::search::execution::execute(
            batches,
            augmented,
            &output,
            vec![],
            order,
            None,
            options,
        )
        .await
        .map_err(ordering_error)?;
        while let Some(batch) = sorted.try_next().await.map_err(ordering_error)? {
            check()?;
            let Some(calc) = &calculator else {
                self.write(&batch, None, "write sorted batch").await?;
                continue;
            };
            let values = calc
                .calculate(&batch)
                .map_err(native("resolve sorted partitions"))?;
            let keys = arrow_struct_to_literal(&values, calc.partition_type())
                .map_err(native("encode partition keys"))?;
            let mut offset = 0;
            for group in keys.chunk_by(|a, b| a == b) {
                check()?;
                let Some(Literal::Struct(key)) = &group[0] else {
                    return Err(Error::rewrite_coverage(None, "missing partition tuple"));
                };
                self.write(
                    &batch.slice(offset, group.len()),
                    Some(key),
                    "write partition batch",
                )
                .await?;
                offset += group.len();
            }
        }
        Ok(())
    }

    async fn write(
        &mut self,
        batch: &RecordBatch,
        key: Option<&Struct>,
        operation: &'static str,
    ) -> Result<()> {
        if self
            .current
            .as_ref()
            .is_some_and(|(pk, _)| key.is_some_and(|k| pk.as_ref().is_none_or(|p| p.data() != k)))
        {
            self.finish_partition().await?;
        }
        let (partition, rolling) = self.current.get_or_insert_with(|| {
            let spec = self.table.metadata().default_partition_spec();
            let tuple = key.cloned().unwrap_or_else(|| {
                Struct::from_iter(std::iter::repeat_n(None, spec.fields().len()))
            });
            (
                Some(PartitionKey::new(
                    spec.as_ref().clone(),
                    self.table.current_schema_ref(),
                    tuple,
                )),
                self.builder.build(),
            )
        });
        rolling
            .write(partition, batch)
            .await
            .map_err(native(operation))
    }

    async fn finish_partition(&mut self) -> Result<()> {
        let Some((Some(key), rolling)) = self.current.take() else {
            return Ok(());
        };
        let id = self.table.metadata().default_sort_order_id();
        for mut file in rolling
            .close()
            .await
            .map_err(native("close rolling data writer"))?
        {
            file.content(DataContentType::Data)
                .partition(key.data().clone())
                .partition_spec_id(key.spec().spec_id());
            if id != 0 {
                file.sort_order_id(id as i32);
            }
            self.files.push(
                file.build().map_err(|_| {
                    Error::rewrite_coverage(None, "incomplete data file descriptor")
                })?,
            );
        }
        Ok(())
    }

    pub(super) async fn close(mut self) -> Result<Vec<DataFile>> {
        self.finish_partition().await?;
        Ok(self.files)
    }
}
