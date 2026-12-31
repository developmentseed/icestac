use arrow_array::RecordBatch;
use arrow_schema::{DataType, Schema, TimeUnit};
use chrono::DateTime;
use datafusion::common::ScalarValue;
use datafusion::functions::core::expr_fn::coalesce;
use datafusion::logical_expr::{Expr, ident, lit};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::ArrowReaderOptions;
use iceberg::expr::{Predicate, Reference};
use iceberg::spec::Datum;
use iceberg::table::Table;

use super::field;
use super::spatial::SpatialQuery;
use crate::{Error, Result};

/// A query lower bound constrains the Item end, and vice versa. Only push a
/// comparison when a per-row endpoint cannot override the instant column.
pub(super) fn overlap(
    schema: &Schema,
    input: &str,
    native: &mut Vec<Predicate>,
    residual: &mut Vec<Expr>,
) -> Result<()> {
    let invalid = || Error::InvalidSearchInput {
        field: "datetime",
        reason: "expected an RFC 3339 instant or ordered interval with at least one bound",
    };
    let parse = |s: &str| match s {
        ".." | "" => Ok(None),
        _ => DateTime::parse_from_rfc3339(s)
            .map(Some)
            .map_err(|_| invalid()),
    };
    let (start, end) = input.split_once('/').unwrap_or((input, input));
    let (start, end) = (parse(start)?, parse(end)?);
    if (start.is_none() && end.is_none()) || matches!((start, end), (Some(a), Some(b)) if a > b) {
        return Err(invalid());
    }
    let instant = field(schema, "datetime")?.data_type();
    let DataType::Timestamp(TimeUnit::Microsecond, Some(zone)) = instant else {
        return Err(Error::UnsupportedSearch(format!("datetime type {instant}")));
    };
    for (endpoint, bound, lower) in [
        ("end_datetime", start, true),
        ("start_datetime", end, false),
    ] {
        let Some(bound) = bound else { continue };
        // Round inward on the microsecond grid, including times before the epoch.
        let micros = bound.timestamp_micros()
            + i64::from(lower && !bound.timestamp_subsec_nanos().is_multiple_of(1000));
        if let Ok(column) = schema.field_with_name(endpoint) {
            if column.data_type() != instant {
                return Err(Error::UnsupportedSearch(format!(
                    "{endpoint} type {}",
                    column.data_type()
                )));
            }
            let value = coalesce(vec![ident(endpoint), ident("datetime")]);
            let time = lit(ScalarValue::TimestampMicrosecond(
                Some(micros),
                Some(zone.clone()),
            ));
            residual.push(if lower {
                value.gt_eq(time)
            } else {
                value.lt_eq(time)
            });
        } else {
            let value = Reference::new("datetime");
            let time = Datum::timestamptz_micros(micros);
            native.push(if lower {
                value.greater_than_or_equal_to(time)
            } else {
                value.less_than_or_equal_to(time)
            });
        }
    }
    Ok(())
}

/// Keep Iceberg's current schema, predicates and delete files. Setting an
/// explicit snapshot ID would instead bind the historical snapshot schema.
pub(super) fn batches(
    table: &Table,
    schema: &Schema,
    predicates: Vec<Predicate>,
    spatial: Option<SpatialQuery>,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let mut scan = table.scan().select(schema.fields.iter().map(|f| f.name()));
    if let Some(predicate) = predicates.into_iter().reduce(Predicate::and) {
        scan = scan.with_filter(predicate);
    }
    if spatial.is_some() {
        scan = scan.with_column_stats(["geometry"]);
    }
    let scan = scan.build()?;
    let options = ArrowReaderOptions::builder()
        .with_batch_size(1024)
        .with_data_file_concurrency_limit(1)
        .build();
    let mut reader = table.reader_builder().with_options(options);
    if let Some(query) = &spatial {
        reader = query.prune_row_groups(reader);
    }
    let reader = reader.build();
    let spatial = spatial.map(std::sync::Arc::new);
    let pruning = spatial.clone();
    let input = stream::once(async move {
        let tasks = scan.plan_files().await?.try_filter(move |task| {
            std::future::ready(pruning.as_ref().is_none_or(|query| query.candidate(task)))
        });
        reader.read(tasks.boxed()).map(|result| result.stream())
    })
    .try_flatten();
    Ok(input
        .map(move |batch| match &spatial {
            Some(query) => query.filter(batch?),
            None => Ok(batch?),
        })
        .boxed())
}
