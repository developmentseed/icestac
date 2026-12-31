use std::collections::HashSet;
use std::fmt;
use std::path::{Path, PathBuf};

use serde::Deserializer;
use serde::de::{Error as _, MapAccess, SeqAccess, Visitor};
use serde_json::value::RawValue;
use stac::api::{Fields, Sortby};
use stac::{Bbox, Geometry};

use crate::{Error, Result};

/// Typed inputs for searching one Item table, not a STAC API request body.
///
/// Builders preserve the inputs. Validation against the table schema and
/// validation of datetime, spatial and CQL2 semantics happen at search time.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct SearchRequest {
    /// Exact Item IDs to match; empty means unrestricted.
    pub ids: Vec<String>,
    /// An RFC 3339 instant or interval, which may have an open endpoint.
    pub datetime: Option<String>,
    /// The sole spatial constraint, if any.
    pub spatial: Option<SearchSpatial>,
    /// Output projection using exact, case-sensitive top-level names (dots are literal).
    ///
    /// An absent or empty include list starts with all columns. Excludes apply
    /// last, remaining columns stay in schema order, and empty output is invalid.
    pub fields: Option<Fields>,
    /// Sort keys in caller order, using exact top-level names; empty means unordered.
    pub sortby: Vec<Sortby>,
    /// Maximum rows; absent means unlimited. Zero returns no rows after full validation.
    /// At execution the limit must fit both `usize` and `i64`.
    pub limit: Option<u64>,
    /// An explicitly encoded CQL2 filter; only absence means no filter was supplied.
    pub filter: Option<SearchFilter>,
}

/// The spatial alternative for an Item search.
#[derive(Clone, Debug)]
pub enum SearchSpatial {
    /// Match a bounding box. Search validates it in 2D CRS84 and permits longitude wrap.
    Bbox(Bbox),
    /// Intersect a GeoJSON geometry. Search validates the query geometry in 2D CRS84.
    Intersects(Geometry),
}

impl SearchRequest {
    /// Create an unrestricted request with no projection or guaranteed order.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the exact Item IDs to match. An empty list removes the ID restriction.
    #[must_use]
    pub fn ids(mut self, ids: Vec<String>) -> Self {
        self.ids = ids;
        self
    }

    /// Set the raw datetime constraint for validation at search time.
    #[must_use]
    pub fn datetime(mut self, datetime: impl Into<String>) -> Self {
        self.datetime = Some(datetime.into());
        self
    }

    /// Replace any spatial constraint with the supplied bbox, without normalizing it.
    #[must_use]
    pub fn bbox(mut self, bbox: Bbox) -> Self {
        self.spatial = Some(SearchSpatial::Bbox(bbox));
        self
    }

    /// Replace any spatial constraint with the supplied GeoJSON geometry.
    #[must_use]
    pub fn intersects(mut self, intersects: Geometry) -> Self {
        self.spatial = Some(SearchSpatial::Intersects(intersects));
        self
    }

    /// Set the output projection; see [`Self::fields`] for its rules.
    #[must_use]
    pub fn fields(mut self, fields: Fields) -> Self {
        self.fields = Some(fields);
        self
    }

    /// Set sort keys in caller order. An empty list means unordered.
    #[must_use]
    pub fn sortby(mut self, sortby: Vec<Sortby>) -> Self {
        self.sortby = sortby;
        self
    }

    /// Set the row limit. Zero returns no rows after full validation.
    #[must_use]
    pub fn limit(mut self, limit: u64) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Set an explicitly encoded filter for CQL2 validation at search time.
    #[must_use]
    pub fn filter(mut self, filter: SearchFilter) -> Self {
        self.filter = Some(filter);
        self
    }
}

/// Owned CQL2 input in the encoding explicitly selected by the caller.
///
/// Input spelling is preserved until CQL2 parsing, except for whitespace
/// outside the JSON token. Neither constructor validates CQL2 expressions.
///
/// Search supports scalar filters on strings, booleans, numbers, dates and
/// UTC timestamps. Both sides of a comparison must be the same kind. Integers
/// and floats compare with each other, but a string never matches a number
/// and a date never matches a timestamp. Mismatches fail before any files are
/// read. Floats compare as stored, so a Float32 value written as `0.1` may
/// not equal the literal `0.1`.
///
/// Spatial, temporal and case-insensitive CQL2 functions return
/// [`Error::UnsupportedSearch`]. A CQL2 JSON GeoJSON literal is rejected
/// earlier, as [`Error::InvalidFilter`].
///
/// # Known parser caveats
///
/// The parser can round large integers such as `9007199254740993`, leave
/// Text control escapes undecoded or reject backslash-escaped quotes. Use
/// doubled quotes in Text. Support is not full CQL2 conformance: the Annex A
/// tests that need the prescribed dataset have not been run. Ignored tests in
/// `tests/search_cql2.rs` record the known discrepancies.
#[derive(Clone, Debug)]
pub struct SearchFilter(pub(super) FilterInput);

#[derive(Clone, Debug)]
pub(super) enum FilterInput {
    Text(String),
    Json(Box<RawValue>),
}

impl SearchFilter {
    /// Store the exact CQL2 Text input without parsing it.
    pub fn text(input: impl Into<String>) -> Self {
        Self(FilterInput::Text(input.into()))
    }

    /// Store a raw CQL2 JSON object or boolean without interpreting it as CQL2.
    ///
    /// # Errors
    ///
    /// Rejects malformed JSON, trailing values, any other root type, duplicate
    /// decoded keys at any level, and more than 128 nested objects and arrays.
    pub fn json(input: impl Into<String>) -> Result<Self> {
        const MAX_DEPTH: usize = 128;

        let raw = RawValue::from_string(input.into()).map_err(Error::SearchFilterJson)?;
        match raw.get() {
            "true" | "false" => {}
            object if object.starts_with('{') => {
                // RawValue captures complete tokens without converting numbers.
                // Use serde for decoded keys and child boundaries, without recursing
                // on the Rust stack. Only containers and escaped strings need a second pass.
                let mut pending = vec![(&*raw, 1)];
                while let Some((token, depth)) = pending.pop() {
                    let token = token.get();
                    if token.starts_with('"') {
                        // RawValue skips string decoding, including surrogate-pair checks.
                        let _: String =
                            serde_json::from_str(token).map_err(Error::SearchFilterJson)?;
                        continue;
                    }
                    if depth > MAX_DEPTH {
                        return Err(Error::InvalidSearchInput {
                            field: "filter",
                            reason: "JSON exceeds 128 levels of object/array nesting",
                        });
                    }
                    let mut de = serde_json::Deserializer::from_str(token);
                    let children = JsonChildren {
                        pending: &mut pending,
                        depth: depth + 1,
                    };
                    if token.starts_with('{') {
                        de.deserialize_map(children)
                    } else {
                        de.deserialize_seq(children)
                    }
                    .map_err(Error::SearchFilterJson)?;
                }
            }
            _ => {
                return Err(Error::InvalidSearchInput {
                    field: "filter",
                    reason: "JSON root must be an object or boolean",
                });
            }
        }
        Ok(Self(FilterInput::Json(raw)))
    }

    /// Borrow the exact CQL2 Text input, or return `None` for a JSON filter.
    pub fn as_text(&self) -> Option<&str> {
        match &self.0 {
            FilterInput::Text(text) => Some(text),
            FilterInput::Json(_) => None,
        }
    }

    /// Borrow the raw CQL2 JSON token, or return `None` for a Text filter.
    pub fn as_json(&self) -> Option<&str> {
        match &self.0 {
            FilterInput::Json(raw) => Some(raw.get()),
            FilterInput::Text(_) => None,
        }
    }
}

struct JsonChildren<'a, 'de> {
    pending: &'a mut Vec<(&'de RawValue, usize)>,
    depth: usize,
}

impl<'de> JsonChildren<'_, 'de> {
    fn queue_child(&mut self, child: &'de RawValue) {
        let token = child.get();
        if token.starts_with(['{', '[']) || (token.starts_with('"') && token.contains('\\')) {
            self.pending.push((child, self.depth));
        }
    }
}

impl<'de> Visitor<'de> for JsonChildren<'_, 'de> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON object or array")
    }

    fn visit_map<A: MapAccess<'de>>(mut self, mut map: A) -> std::result::Result<(), A::Error> {
        let mut keys = HashSet::new();
        while let Some(key) = map.next_key::<String>()? {
            if keys.contains(&key) {
                return Err(A::Error::custom(format_args!(
                    "duplicate object key {key:?}"
                )));
            }
            keys.insert(key);
            self.queue_child(map.next_value()?);
        }
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(mut self, mut seq: A) -> std::result::Result<(), A::Error> {
        while let Some(child) = seq.next_element()? {
            self.queue_child(child);
        }
        Ok(())
    }
}

/// Per-search budgets for tracked execution memory and spill files.
///
/// The defaults are 128 MiB of tracked memory and 1 GiB of spill, with
/// spilling enabled and no caller scratch root. These are not process RSS
/// limits or quotas for all filesystem activity. Construction performs no I/O.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SearchOptions {
    memory_bytes: usize,
    spill_bytes: u64,
    spill_enabled: bool,
    scratch_root: Option<PathBuf>,
}

impl Default for SearchOptions {
    fn default() -> Self {
        Self {
            memory_bytes: 128 * 1024 * 1024,
            spill_bytes: 1024 * 1024 * 1024,
            spill_enabled: true,
            scratch_root: None,
        }
    }
}

impl SearchOptions {
    /// Set the tracked memory budget, in bytes.
    ///
    /// # Errors
    ///
    /// Rejects zero and budgets that cannot fit in `usize` on this platform.
    pub fn with_memory_bytes(mut self, bytes: u64) -> Result<Self> {
        let field = "memory_bytes";
        if bytes == 0 {
            return Err(Error::InvalidSearchInput {
                field,
                reason: "memory budget must be positive",
            });
        }
        self.memory_bytes =
            usize::try_from(bytes).map_err(|source| Error::SearchOptionSize { field, source })?;
        Ok(self)
    }

    /// Set the spill budget, in bytes. It applies only when spilling is enabled.
    ///
    /// # Errors
    ///
    /// Rejects zero. Use [`Self::with_spill_enabled`] to disable spilling instead.
    pub fn with_spill_bytes(mut self, bytes: u64) -> Result<Self> {
        if bytes == 0 {
            return Err(Error::InvalidSearchInput {
                field: "spill_bytes",
                reason: "spill budget must be positive",
            });
        }
        self.spill_bytes = bytes;
        Ok(self)
    }

    /// Enable or disable spilling without changing the spill budget or scratch root.
    #[must_use]
    pub fn with_spill_enabled(mut self, enabled: bool) -> Self {
        self.spill_enabled = enabled;
        self
    }

    /// Set the parent for private spill directories without inspecting the path.
    ///
    /// When absent, spilling uses the OS temporary directory. When spilling is
    /// disabled, the root is unused.
    #[must_use]
    pub fn with_scratch_root(mut self, root: impl Into<PathBuf>) -> Self {
        self.scratch_root = Some(root.into());
        self
    }

    /// Return the tracked memory budget in bytes, checked for platform size.
    pub fn memory_bytes(&self) -> usize {
        self.memory_bytes
    }

    /// Return the spill budget in bytes, whether or not spilling is enabled.
    pub fn spill_bytes(&self) -> u64 {
        self.spill_bytes
    }

    /// Return whether the search is allowed to spill.
    pub fn spill_enabled(&self) -> bool {
        self.spill_enabled
    }

    /// Borrow the configured caller scratch root, if any.
    pub fn scratch_root(&self) -> Option<&Path> {
        self.scratch_root.as_deref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_and_default_have_no_restrictions() {
        for request in [SearchRequest::new(), SearchRequest::default()] {
            assert!(request.ids.is_empty());
            assert!(request.datetime.is_none());
            assert!(request.spatial.is_none());
            assert!(request.fields.is_none());
            assert!(request.sortby.is_empty());
            assert_eq!(request.limit, None);
            assert!(request.filter.is_none());
        }
    }

    #[test]
    fn builders_preserve_input_before_search_validation() {
        let fields = Fields {
            include: vec!["assets.thumbnail".into(), "id".into()],
            exclude: vec!["id".into()],
        };
        let sortby = vec![Sortby::desc("eo:cloud_cover"), Sortby::asc("id")];
        let request = SearchRequest::new()
            .ids(vec!["A".into(), "a".into()])
            .datetime("../2026-12-21T12:00:00+04:00")
            .fields(fields.clone())
            .sortby(sortby.clone())
            .limit(0);

        assert_eq!(request.ids, ["A", "a"]);
        assert_eq!(
            request.datetime.as_deref(),
            Some("../2026-12-21T12:00:00+04:00")
        );
        assert_eq!(request.fields, Some(fields));
        assert_eq!(request.sortby, sortby);
        assert_eq!(request.limit, Some(0));
    }

    #[test]
    fn spatial_builders_replace_each_other_without_validating() {
        let wrapped = Bbox::TwoDimensional([170., -10., -170., 10.]);
        let geometry: Geometry = r#"{"type":"Point","coordinates":[1,2]}"#.parse().unwrap();
        let request = SearchRequest::new().bbox(wrapped);
        assert!(matches!(request.spatial, Some(SearchSpatial::Bbox(b)) if b == wrapped));

        let request = request.intersects(geometry.clone());
        assert!(matches!(&request.spatial, Some(SearchSpatial::Intersects(g)) if *g == geometry));

        let bbox_3d = Bbox::ThreeDimensional([0., 1., 2., 3., 4., 5.]);
        let request = request.bbox(bbox_3d);
        assert!(matches!(request.spatial, Some(SearchSpatial::Bbox(b)) if b == bbox_3d));
    }

    #[test]
    fn absent_filter_differs_from_both_boolean_encodings() {
        let unrestricted = SearchRequest::new();
        assert!(unrestricted.filter.is_none());
        for literal in ["true", "false"] {
            let text = unrestricted.clone().filter(SearchFilter::text(literal));
            let filter = text.filter.unwrap();
            assert_eq!(filter.as_text(), Some(literal));
            assert_eq!(filter.as_json(), None);

            let json = unrestricted
                .clone()
                .filter(SearchFilter::json(format!(" \n{literal}\t")).unwrap());
            let filter = json.filter.unwrap();
            assert_eq!(filter.as_text(), None);
            assert_eq!(filter.as_json(), Some(literal));
        }
    }

    #[test]
    fn retains_json_tokens_without_number_conversion_or_string_decoding() {
        let input = r#"{"o\u0070":"=","args":[{"property":"x"}, 9007199254740993, 1.20E+003, 1e999, 0.0000000000000000001,"a\nb\\c\u0007\uD834\uDD1E"]}"#;
        let filter = SearchFilter::json(format!(" \n{input}\t")).unwrap();
        assert_eq!(filter.as_json(), Some(input));
        assert_eq!(SearchFilter::json("{}").unwrap().as_json(), Some("{}"));
    }

    #[test]
    fn does_not_parse_or_unescape_text() {
        for input in [r"  x = '\a\b\t\n\v\f\r' ", "x = 9007199254740993", "x ="] {
            assert_eq!(SearchFilter::text(input).as_text(), Some(input));
        }
    }

    #[test]
    fn rejects_trailing_values_and_invalid_json() {
        for input in [
            "",
            "{",
            "false true",
            "{}{}",
            r#"{"args":[01]}"#,
            r#"{"args":[1e]}"#,
            r#"{"args":["\x"]}"#,
            r#"{"args":["\uD800"]}"#,
            r#"{"args":[true,]}"#,
        ] {
            assert!(
                matches!(SearchFilter::json(input), Err(Error::SearchFilterJson(_))),
                "{input:?}"
            );
        }
    }

    #[test]
    fn rejects_valid_json_of_the_wrong_root_type() {
        for input in ["null", "[]", "0", "1e999", r#""false""#, r#""score = 2""#] {
            assert!(
                matches!(
                    SearchFilter::json(input),
                    Err(Error::InvalidSearchInput {
                        field: "filter",
                        ..
                    })
                ),
                "{input:?}"
            );
        }
    }

    #[test]
    fn rejects_duplicate_decoded_keys_in_objects_and_arrays() {
        for (input, key) in [
            (r#"{"op":"=","op":"<>"}"#, "op"),
            (r#"{"op":"=","o\u0070":"<>"}"#, "op"),
            (r#"{"args":[[{"x":1e999,"\u0078":2}]]}"#, "x"),
            (r#"{"args":{"𝄞":1,"\ud834\udd1e":2}}"#, "𝄞"),
            (r#"{"args":{"a/b":1,"a\/b":2}}"#, "a/b"),
        ] {
            let Err(Error::SearchFilterJson(source)) = SearchFilter::json(input) else {
                panic!("accepted duplicate key: {input}");
            };
            assert!(
                source
                    .to_string()
                    .contains(&format!("duplicate object key {key:?}"))
            );
        }
        let distinct = r#"{"x":0,"args":[{"x":1},{"\u0078":2}],"X":3}"#;
        assert_eq!(
            SearchFilter::json(distinct).unwrap().as_json(),
            Some(distinct)
        );
    }

    #[test]
    fn bounds_json_nesting_and_rejects_deep_malformed_input() {
        for n in [127, 128, 100_000] {
            let input = format!(r#"{{"args":{}0{}}}"#, "[".repeat(n), "]".repeat(n));
            assert_eq!(SearchFilter::json(input).is_ok(), n == 127);
        }
        let malformed = format!(r#"{{"args":{}!"#, "[".repeat(100_000));
        assert!(matches!(
            SearchFilter::json(malformed),
            Err(Error::SearchFilterJson(_))
        ));
    }

    #[test]
    fn defaults_use_bounded_resources_with_spill_enabled() {
        let defaults = SearchOptions::default();
        assert_eq!(defaults.memory_bytes(), 128 * 1024 * 1024);
        assert_eq!(defaults.spill_bytes(), 1024 * 1024 * 1024);
        assert!(defaults.spill_enabled());
        assert_eq!(defaults.scratch_root(), None);
    }

    #[test]
    fn resource_builders_preserve_settings_without_touching_scratch() {
        let temp = tempfile::tempdir().unwrap();
        let nonexistent = temp.path().join("caller-root");
        let options = SearchOptions::default()
            .with_memory_bytes(128)
            .unwrap()
            .with_spill_bytes(u64::MAX)
            .unwrap()
            .with_scratch_root(&nonexistent);

        assert_eq!(options.memory_bytes(), 128);
        assert_eq!(options.spill_bytes(), u64::MAX);
        assert_eq!(options.scratch_root(), Some(nonexistent.as_path()));
        let options = options.with_spill_enabled(false);
        assert!(!options.spill_enabled());
        assert_eq!(options.spill_bytes(), u64::MAX);
        assert_eq!(options.scratch_root(), Some(nonexistent.as_path()));
        assert!(!nonexistent.exists());
    }

    #[test]
    fn rejects_zero_resource_settings_and_checks_platform_size() {
        let defaults = SearchOptions::default();
        assert!(matches!(
            defaults.clone().with_memory_bytes(0),
            Err(Error::InvalidSearchInput {
                field: "memory_bytes",
                ..
            })
        ));
        assert!(matches!(
            defaults.clone().with_spill_bytes(0),
            Err(Error::InvalidSearchInput {
                field: "spill_bytes",
                ..
            })
        ));

        let result = defaults.with_memory_bytes(u64::MAX);
        if usize::BITS < u64::BITS {
            assert!(matches!(
                result,
                Err(Error::SearchOptionSize {
                    field: "memory_bytes",
                    ..
                })
            ));
        } else {
            assert_eq!(
                u64::try_from(result.unwrap().memory_bytes()).unwrap(),
                u64::MAX
            );
        }
    }
}
