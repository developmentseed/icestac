//! CQL2 Text and JSON evaluation over every supported scalar type.
//!
//! Expected Items are worked out by hand from the fixture below, not by
//! comparing one encoding or parser with another.

pub mod common;

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Float32Array, Float64Array, Int32Array, Int64Array,
    RecordBatch, StringArray,
};
use arrow_schema::{Field, Schema};
use common::{Fixture, items, reader};
use futures::TryStreamExt;
use iceberg::table::Table;
use icestac::{Error, SearchFilter, SearchRequest, WriteMode, search};

/// Five Items with nulls spread across the scalar columns.
///
/// | n | flag  | name   | small | big              | ratio | score  | day        |
/// |---|-------|--------|-------|------------------|-------|--------|------------|
/// | 0 | true  | `a_b`  | 1     | 9007199254740992 | 0.5   | 0.5    | 2024-01-01 |
/// | 1 | false | `a%b`  | 2     | 9007199254740993 | 1.5   | 150    | 2024-01-02 |
/// | 2 | null  | `axb`  | null  | -1               | null  | null   | null       |
/// | 3 | true  | null   | 4     | null             | -2.25 | -2.25  | 2024-01-03 |
/// | 4 | false | `it's` | 5     | 0                | 0     | 0.001  | 2023-12-31 |
///
/// `datetime` comes from the shared fixture: 22:13:20Z plus n minutes on
/// 2023-11-14, null for Item 0.
async fn table(fixture: &Fixture) -> Table {
    fixture
        .writer()
        .await
        .write(reader(&batch(), 5), WriteMode::Upsert)
        .await
        .unwrap();
    fixture.table().await
}

fn batch() -> RecordBatch {
    let base = items(0..5, 1);
    let mut fields = base.schema().fields.to_vec();
    let mut columns = base.columns().to_vec();
    let days = |d: [Option<i32>; 5]| Date32Array::from(d.to_vec());
    // 2024-01-01 is day 19723 after the epoch.
    let added: [(&str, ArrayRef); 7] = [
        (
            "flag",
            Arc::new(BooleanArray::from(vec![
                Some(true),
                Some(false),
                None,
                Some(true),
                Some(false),
            ])),
        ),
        (
            "name",
            Arc::new(StringArray::from(vec![
                Some("a_b"),
                Some("a%b"),
                Some("axb"),
                None,
                Some("it's"),
            ])),
        ),
        (
            "small",
            Arc::new(Int32Array::from(vec![
                Some(1),
                Some(2),
                None,
                Some(4),
                Some(5),
            ])),
        ),
        (
            "big",
            Arc::new(Int64Array::from(vec![
                Some(9_007_199_254_740_992),
                Some(9_007_199_254_740_993),
                Some(-1),
                None,
                Some(0),
            ])),
        ),
        (
            "ratio",
            Arc::new(Float32Array::from(vec![
                Some(0.5),
                Some(1.5),
                None,
                Some(-2.25),
                Some(0.),
            ])),
        ),
        (
            "score",
            Arc::new(Float64Array::from(vec![
                Some(0.5),
                Some(150.),
                None,
                Some(-2.25),
                Some(0.001),
            ])),
        ),
        (
            "day",
            Arc::new(days([
                Some(19723),
                Some(19724),
                None,
                Some(19725),
                Some(19722),
            ])),
        ),
    ];
    for (name, values) in added {
        fields.push(Arc::new(Field::new(name, values.data_type().clone(), true)));
        columns.push(values);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

/// Item numbers matched by `filter`, in ascending order.
async fn numbers(table: &Table, filter: SearchFilter) -> icestac::Result<Vec<usize>> {
    let mut result = search(table, SearchRequest::new().filter(filter)).await?;
    let mut numbers = Vec::new();
    while let Some(batch) = result.batches.try_next().await? {
        let ids = batch.column_by_name("id").unwrap().as_string::<i32>();
        numbers.extend(
            ids.iter()
                .map(|id| id.unwrap()[5..].parse::<usize>().unwrap()),
        );
    }
    numbers.sort();
    Ok(numbers)
}

#[tokio::test]
async fn both_encodings_match_independent_expectations() {
    let fixture = Fixture::with_schema(batch().schema_ref(), None, Default::default()).await;
    let table = table(&fixture).await;
    let cases: &[(&str, &str, &[usize])] = &[
        // Booleans and three-valued logic: a null operand never matches.
        (
            "flag = true",
            r#"{"op":"=","args":[{"property":"flag"},true]}"#,
            &[0, 3],
        ),
        (
            "NOT (flag = true)",
            r#"{"op":"not","args":[{"op":"=","args":[{"property":"flag"},true]}]}"#,
            &[1, 4],
        ),
        (
            "flag IS NULL",
            r#"{"op":"isNull","args":[{"property":"flag"}]}"#,
            &[2],
        ),
        (
            "NOT (small = 1 AND flag = true)",
            r#"{"op":"not","args":[{"op":"and","args":[{"op":"=","args":[{"property":"small"},1]},{"op":"=","args":[{"property":"flag"},true]}]}]}"#,
            &[1, 3, 4],
        ),
        (
            "small = 1 OR flag = false",
            r#"{"op":"or","args":[{"op":"=","args":[{"property":"small"},1]},{"op":"=","args":[{"property":"flag"},false]}]}"#,
            &[0, 1, 4],
        ),
        // Integers, floats and mixed numeric comparisons.
        (
            "small > 1 AND small < 5",
            r#"{"op":"and","args":[{"op":">","args":[{"property":"small"},1]},{"op":"<","args":[{"property":"small"},5]}]}"#,
            &[1, 3],
        ),
        (
            "small > 1.5",
            r#"{"op":">","args":[{"property":"small"},1.5]}"#,
            &[1, 3, 4],
        ),
        (
            "small = 2.0",
            r#"{"op":"=","args":[{"property":"small"},2.0]}"#,
            &[1],
        ),
        (
            "small <> 2",
            r#"{"op":"<>","args":[{"property":"small"},2]}"#,
            &[0, 3, 4],
        ),
        (
            "big BETWEEN -1 AND 0",
            r#"{"op":"between","args":[{"property":"big"},-1,0]}"#,
            &[2, 4],
        ),
        (
            "big = 9007199254740992",
            r#"{"op":"=","args":[{"property":"big"},9007199254740992]}"#,
            &[0],
        ),
        (
            "big >= 9.007199254740992E15",
            r#"{"op":">=","args":[{"property":"big"},9.007199254740992E15]}"#,
            &[0, 1],
        ),
        (
            "ratio IN (0.5, -2.25)",
            r#"{"op":"in","args":[{"property":"ratio"},[0.5,-2.25]]}"#,
            &[0, 3],
        ),
        (
            "ratio <= 0",
            r#"{"op":"<=","args":[{"property":"ratio"},0]}"#,
            &[3, 4],
        ),
        (
            "score = 1.5e2",
            r#"{"op":"=","args":[{"property":"score"},1.5e2]}"#,
            &[1],
        ),
        (
            "score = 1E-3",
            r#"{"op":"=","args":[{"property":"score"},1E-3]}"#,
            &[4],
        ),
        (
            "score < small",
            r#"{"op":"<","args":[{"property":"score"},{"property":"small"}]}"#,
            &[0, 3, 4],
        ),
        // Strings: wildcards, an escaped wildcard and a doubled quote.
        (
            "name LIKE 'a_b'",
            r#"{"op":"like","args":[{"property":"name"},"a_b"]}"#,
            &[0, 1, 2],
        ),
        (
            r"name LIKE 'a\_b'",
            r#"{"op":"like","args":[{"property":"name"},"a\\_b"]}"#,
            &[0],
        ),
        (
            r"name LIKE 'a\%b'",
            r#"{"op":"like","args":[{"property":"name"},"a\\%b"]}"#,
            &[1],
        ),
        (
            "name LIKE '%b'",
            r#"{"op":"like","args":[{"property":"name"},"%b"]}"#,
            &[0, 1, 2],
        ),
        (
            "name = 'it''s'",
            r#"{"op":"=","args":[{"property":"name"},"it's"]}"#,
            &[4],
        ),
        (
            "name <> 'axb'",
            r#"{"op":"<>","args":[{"property":"name"},"axb"]}"#,
            &[0, 1, 4],
        ),
        (
            "name IN ('axb', 'zzz')",
            r#"{"op":"in","args":[{"property":"name"},["axb","zzz"]]}"#,
            &[2],
        ),
        (
            "name > 'a_b'",
            r#"{"op":">","args":[{"property":"name"},"a_b"]}"#,
            &[2, 4],
        ),
        // Dates and timestamps.
        (
            "day = DATE('2024-01-02')",
            r#"{"op":"=","args":[{"property":"day"},{"date":"2024-01-02"}]}"#,
            &[1],
        ),
        (
            "day BETWEEN DATE('2024-01-01') AND DATE('2024-01-02')",
            r#"{"op":"between","args":[{"property":"day"},{"date":"2024-01-01"},{"date":"2024-01-02"}]}"#,
            &[0, 1],
        ),
        (
            "datetime > TIMESTAMP('2023-11-14T22:15:20Z')",
            r#"{"op":">","args":[{"property":"datetime"},{"timestamp":"2023-11-14T22:15:20Z"}]}"#,
            &[3, 4],
        ),
        (
            "datetime = TIMESTAMP('2023-11-14T23:14:20+01:00')",
            r#"{"op":"=","args":[{"property":"datetime"},{"timestamp":"2023-11-14T23:14:20+01:00"}]}"#,
            &[1],
        ),
        (
            "datetime IS NULL",
            r#"{"op":"isNull","args":[{"property":"datetime"}]}"#,
            &[0],
        ),
    ];
    for (text, json, expected) in cases {
        for filter in [
            SearchFilter::text(*text),
            SearchFilter::json(*json).unwrap(),
        ] {
            let actual = numbers(&table, filter).await;
            assert_eq!(actual.unwrap(), *expected, "{text}");
        }
    }
}

#[tokio::test]
async fn mismatched_and_unsupported_operands_fail_before_scanning() {
    let fixture = Fixture::with_schema(batch().schema_ref(), None, Default::default()).await;
    let table = table(&fixture).await;
    let invalid = [
        // No string-to-number, number-to-string or date-to-timestamp coercion.
        (
            "small = '1'",
            r#"{"op":"=","args":[{"property":"small"},"1"]}"#,
        ),
        ("name = 1", r#"{"op":"=","args":[{"property":"name"},1]}"#),
        (
            "'1' = small",
            r#"{"op":"=","args":["1",{"property":"small"}]}"#,
        ),
        (
            "small IN (1, '2')",
            r#"{"op":"in","args":[{"property":"small"},[1,"2"]]}"#,
        ),
        (
            "small BETWEEN '1' AND 2",
            r#"{"op":"between","args":[{"property":"small"},"1",2]}"#,
        ),
        (
            "datetime = DATE('2023-11-14')",
            r#"{"op":"=","args":[{"property":"datetime"},{"date":"2023-11-14"}]}"#,
        ),
        ("flag = 1", r#"{"op":"=","args":[{"property":"flag"},1]}"#),
        (
            "flag LIKE 'x'",
            r#"{"op":"like","args":[{"property":"flag"},"x"]}"#,
        ),
        (
            "small LIKE '1'",
            r#"{"op":"like","args":[{"property":"small"},"1"]}"#,
        ),
        // Non-boolean roots and branches.
        (
            "small",
            r#"{"op":"and","args":[{"property":"small"},true]}"#,
        ),
        ("NOT small", r#"{"op":"not","args":[{"property":"small"}]}"#),
        // Invalid literals and malformed shapes.
        (
            "day = DATE('2024-13-01')",
            r#"{"op":"=","args":[{"property":"day"},{"date":"2024-13-01"}]}"#,
        ),
        (
            "small >",
            r#"{"op":"between","args":[{"property":"small"},1]}"#,
        ),
        (
            "small IN ()",
            r#"{"op":"in","args":[{"property":"small"},[]]}"#,
        ),
        ("small = small = 1", r#"{}"#),
    ];
    for (text, json) in invalid {
        for filter in [SearchFilter::text(text), SearchFilter::json(json).unwrap()] {
            let result = search(&table, SearchRequest::new().filter(filter)).await;
            assert!(
                matches!(
                    result,
                    Err(Error::InvalidFilter(_) | Error::SearchFilterJson(_))
                ),
                "{text} / {json}: {:?}",
                result.err()
            );
        }
    }
    let unsupported = [
        // Struct operands, spatial, temporal and case-insensitive operators.
        (
            "assets IS NULL",
            r#"{"op":"=","args":[{"property":"assets"},1]}"#,
        ),
        (
            "S_INTERSECTS(geometry, POINT(0 0))",
            r#"{"op":"s_intersects","args":[{"property":"geometry"},{"property":"geometry"}]}"#,
        ),
        (
            "T_AFTER(datetime, TIMESTAMP('2023-11-14T22:15:20Z'))",
            r#"{"op":"t_after","args":[{"property":"datetime"},{"timestamp":"2023-11-14T22:15:20Z"}]}"#,
        ),
        (
            "CASEI(name) = 'AXB'",
            r#"{"op":"=","args":[{"op":"casei","args":[{"property":"name"}]},"axb"]}"#,
        ),
        (
            "datetime = TIMESTAMP('2023-11-14T22:15:20.0000001Z')",
            r#"{"op":"=","args":[{"property":"datetime"},{"timestamp":"2023-11-14T22:15:20.0000001Z"}]}"#,
        ),
    ];
    for (text, json) in unsupported {
        for filter in [SearchFilter::text(text), SearchFilter::json(json).unwrap()] {
            let result = search(&table, SearchRequest::new().filter(filter)).await;
            assert!(
                matches!(result, Err(Error::UnsupportedSearch(_))),
                "{text} / {json}: {:?}",
                result.err()
            );
        }
    }
}

// Known cql2 0.6.1 gaps. These describe the correct results and fail until
// upstream fixes them; see the CQL2 notes in README.md.
#[tokio::test]
#[ignore = "cql2 0.6.1 rounds integers above 2^53 to f64"]
async fn integers_above_two_to_the_fifty_third_are_exact() {
    let fixture = Fixture::with_schema(batch().schema_ref(), None, Default::default()).await;
    let table = table(&fixture).await;
    for filter in [
        SearchFilter::text("big = 9007199254740993"),
        SearchFilter::json(r#"{"op":"=","args":[{"property":"big"},9007199254740993]}"#).unwrap(),
    ] {
        assert_eq!(numbers(&table, filter).await.unwrap(), [1]);
    }
}

#[tokio::test]
#[ignore = "cql2 0.6.1 keeps Text control escapes literal and rejects backslash-quote"]
async fn text_escapes_are_decoded() {
    let fixture = Fixture::with_schema(batch().schema_ref(), None, Default::default()).await;
    let table = table(&fixture).await;
    assert_eq!(
        numbers(&table, SearchFilter::text(r"name = 'it\'s'"))
            .await
            .unwrap(),
        [4]
    );
}
