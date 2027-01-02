use std::ops::Not;

use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::{DateTime, NaiveDate};
use cql2::Expr as Cql;
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{Expr, ident, lit};
use serde_json::Value;

use super::request::FilterInput;
use super::{SearchFilter, field};
use crate::{Error, Result};

/// Compare only within a scalar family. In particular, don't let the engine
/// silently parse a string as a number or stringify a timestamp.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Scalar {
    Boolean,
    String,
    Number,
    Date,
    Timestamp,
}

pub(super) fn scalar_type(field: &Field) -> Result<Scalar> {
    Ok(match field.data_type() {
        DataType::Boolean => Scalar::Boolean,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Scalar::String,
        DataType::Int32 | DataType::Int64 | DataType::Float32 | DataType::Float64 => Scalar::Number,
        DataType::Date32 => Scalar::Date,
        DataType::Timestamp(TimeUnit::Microsecond, Some(zone))
            if matches!(zone.as_ref(), "+00:00" | "UTC") =>
        {
            Scalar::Timestamp
        }
        ty => {
            return Err(Error::UnsupportedSearch(format!(
                "{} has type {ty}",
                field.name()
            )));
        }
    })
}

pub(super) fn predicate(schema: &Schema, input: SearchFilter) -> Result<Expr> {
    let tree = match input.0 {
        FilterInput::Text(text) => {
            cql2::parse_text(&text).map_err(|e| Error::InvalidFilter(e.to_string()))?
        }
        FilterInput::Json(raw) => {
            // Expr ignores extra members and flattens nested AND/OR. Check
            // shape independently, then give the parser the original token.
            check_shape(&serde_json::from_str(raw.get()).map_err(Error::SearchFilterJson)?)?;
            serde_json::from_str(raw.get()).map_err(Error::SearchFilterJson)?
        }
    };
    let (expr, kind) = lower(schema, &tree)?;
    if kind != Scalar::Boolean {
        return Err(Error::InvalidFilter("expected a boolean predicate".into()));
    }
    Ok(expr)
}

fn check_shape(value: &Value) -> Result<()> {
    match value {
        Value::Object(map)
            if map.len() == 2 && map.contains_key("op") && map.contains_key("args") =>
        {
            if let (Some(op), Some(args)) = (map["op"].as_str(), map["args"].as_array()) {
                if (op.eq_ignore_ascii_case("and") || op.eq_ignore_ascii_case("or"))
                    && args.len() < 2
                {
                    return Err(Error::InvalidFilter(format!(
                        "{op} requires at least two arguments"
                    )));
                }
                return args.iter().try_for_each(check_shape);
            }
        }
        Value::Object(map)
            if map.len() == 1
                && ["property", "timestamp", "date"]
                    .iter()
                    .any(|key| map.get(*key).is_some_and(Value::is_string)) =>
        {
            return Ok(());
        }
        Value::Object(_) => (),
        Value::Array(values) => return values.iter().try_for_each(check_shape),
        _ => return Ok(()),
    }
    Err(Error::InvalidFilter(
        "invalid or ambiguous expression object".into(),
    ))
}

fn lower(schema: &Schema, node: &Cql) -> Result<(Expr, Scalar)> {
    use Scalar::*;
    let Cql::Operation { op, args } = node else {
        return Ok(match node {
            Cql::Property { property } => (ident(property), scalar_type(field(schema, property)?)?),
            Cql::Bool(value) => (lit(*value), Boolean),
            Cql::Literal(value) => (lit(value.clone()), String),
            // Keep integral comparisons in the integer domain, rather than
            // converting an entire Int64 column to the parser's f64 type.
            Cql::Float(n)
                if n.fract() == 0. && *n >= i64::MIN as f64 && *n < -(i64::MIN as f64) =>
            {
                (lit(*n as i64), Number)
            }
            Cql::Float(n) if n.is_finite() => (lit(*n), Number),
            Cql::Date { date } => {
                let Cql::Literal(s) = date.as_ref() else {
                    return Err(Error::InvalidFilter("expected date string".into()));
                };
                let date = s
                    .parse::<NaiveDate>()
                    .map_err(|e| Error::InvalidFilter(e.to_string()))?;
                let days = (date - NaiveDate::default()).num_days() as i32;
                (lit(ScalarValue::Date32(Some(days))), Date)
            }
            Cql::Timestamp { timestamp } => {
                let Cql::Literal(s) = timestamp.as_ref() else {
                    return Err(Error::InvalidFilter("expected timestamp string".into()));
                };
                let time = DateTime::parse_from_rfc3339(s)
                    .map_err(|e| Error::InvalidFilter(e.to_string()))?;
                if !time.timestamp_subsec_nanos().is_multiple_of(1000) {
                    return Err(Error::UnsupportedSearch(
                        "sub-microsecond CQL2 timestamp".into(),
                    ));
                }
                (
                    lit(ScalarValue::TimestampMicrosecond(
                        Some(time.timestamp_micros()),
                        Some("+00:00".into()),
                    )),
                    Timestamp,
                )
            }
            _ => return Err(Error::UnsupportedSearch("non-scalar CQL2 operand".into())),
        });
    };

    let operand = |arg: &Cql, expected| {
        let (expr, actual) = lower(schema, arg)?;
        if actual != expected {
            return Err(Error::InvalidFilter(format!(
                "{op}: expected {expected:?}, got {actual:?}"
            )));
        }
        Ok(expr)
    };
    let result = match (op.as_str(), args.as_slice()) {
        ("isNull", [a]) => lower(schema, a)?.0.is_null(),
        ("not", [a]) => operand(a, Boolean)?.not(),
        ("and" | "or", [first, rest @ ..]) if !rest.is_empty() => {
            let mut expr = operand(first, Boolean)?;
            for arg in rest {
                let next = operand(arg, Boolean)?;
                expr = if op == "and" {
                    expr.and(next)
                } else {
                    expr.or(next)
                };
            }
            expr
        }
        ("like", [a, b]) => operand(a, String)?.like(operand(b, String)?),
        ("between", [a, low, high]) => {
            let (value, kind) = lower(schema, a)?;
            value.between(operand(low, kind)?, operand(high, kind)?)
        }
        ("in", [a, list]) => {
            let (value, kind) = lower(schema, a)?;
            let Cql::Array(items) = list.as_ref() else {
                return Err(Error::InvalidFilter("IN expects a list".into()));
            };
            if items.is_empty() {
                return Err(Error::InvalidFilter("empty IN list".into()));
            }
            let values = items
                .iter()
                .map(|item| operand(item, kind))
                .collect::<Result<_>>()?;
            value.in_list(values, false)
        }
        ("=" | "<>" | "<" | ">" | "<=" | ">=", [a, b]) => {
            let (left, kind) = lower(schema, a)?;
            let right = operand(b, kind)?;
            match op.as_str() {
                "=" => left.eq(right),
                "<>" => left.not_eq(right),
                "<" => left.lt(right),
                ">" => left.gt(right),
                "<=" => left.lt_eq(right),
                _ => left.gt_eq(right),
            }
        }
        (
            "isNull" | "not" | "and" | "or" | "like" | "between" | "in" | "=" | "<>" | "<" | ">"
            | "<=" | ">=",
            _,
        ) => {
            return Err(Error::InvalidFilter(format!(
                "wrong argument count for {op}"
            )));
        }
        _ => return Err(Error::UnsupportedSearch(format!("CQL2 operator {op}"))),
    };
    Ok((result, Boolean))
}
