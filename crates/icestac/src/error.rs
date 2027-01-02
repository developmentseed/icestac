use std::error::Error as StdError;
use std::fmt::{self, Display, Formatter};
use std::io::Error as IoError;
use std::path::PathBuf;

use arrow_schema::ArrowError;

impl Error {
    /// Describe unprovable rewrite coverage without exposing publisher values.
    pub(crate) fn rewrite_coverage(path: Option<&str>, reason: &'static str) -> Self {
        Self::RewriteCoverage {
            path: path.map(str::to_owned),
            reason,
        }
    }
}

/// The opt-in writer limit that an attempt exceeded.
///
/// See [`WriterLimits`](crate::WriterLimits) for what each limit measures.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Limit {
    /// Bytes of attempt scratch: the IPC stream plus the SQLite index files.
    ScratchBytes,
    /// Arrow buffer memory of one input batch, before normalization.
    BatchBytes,
}

impl Display for Limit {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ScratchBytes => "scratch",
            Self::BatchBytes => "input batch",
        })
    }
}

/// Errors from an icestac operation.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// A search input has an invalid shape or setting.
    #[error("invalid Item search input `{field}`: {reason}")]
    InvalidSearchInput {
        /// Request parameter or option name.
        field: &'static str,
        /// The requirement that the input violated.
        reason: &'static str,
    },

    /// A raw JSON filter failed syntax or structural checks.
    #[error("invalid JSON for Item search `filter`: {0}")]
    SearchFilterJson(#[source] serde_json::Error),

    /// A search names a column that does not exist at the top level.
    #[error("unknown Item search field `{0}`")]
    UnknownSearchField(String),

    /// A recognized query feature is outside the supported reader subset.
    #[error("unsupported Item search: {0}")]
    UnsupportedSearch(String),

    /// A CQL2 filter could not be parsed or type checked.
    #[error("invalid CQL2 filter: {0}")]
    InvalidFilter(String),

    /// Search planning or execution failed after request validation.
    #[error("Item search failed: {0}")]
    SearchExecution(#[source] Box<dyn std::error::Error + Send + Sync>),

    /// A search option does not fit a machine-sized execution setting.
    #[error("Item search option `{field}` does not fit on this platform: {source}")]
    SearchOptionSize {
        /// The option that could not be represented.
        field: &'static str,
        /// The checked conversion error.
        #[source]
        source: std::num::TryFromIntError,
    },

    /// A submitted Catalog or Collection failed a check on that record alone.
    #[error("invalid STAC record `{id}`: {reason}")]
    InvalidRecord {
        /// ID of the submitted record, which may be empty.
        id: String,
        /// The rule that the record violated.
        reason: &'static str,
    },

    /// A Catalog or Collection with this ID already exists.
    #[error("a Catalog or Collection with ID `{0}` already exists")]
    DuplicateRecordId(String),

    /// A requested parent is not in the STAC catalog.
    #[error("parent `{parent}` of `{id}` was not found")]
    ParentNotFound {
        /// ID of the record being placed.
        id: String,
        /// ID of the missing parent.
        parent: String,
    },

    /// The STAC catalog has no Catalog or Collection with this ID.
    #[error("no Catalog or Collection with ID `{0}` was found")]
    RecordNotFound(String),

    /// A stored Catalog or Collection does not allow the requested change.
    #[error("cannot change STAC record `{id}`: {reason}")]
    InvalidChange {
        /// ID of the stored record.
        id: String,
        /// The rule that the change would break.
        reason: &'static str,
    },

    /// The table already holds records, so it cannot be initialized again.
    #[error("STAC catalog table `{0}` is already initialized")]
    CatalogInitialized(iceberg::TableIdent),

    /// The stored or resulting hierarchy violates a rule that spans records.
    #[error("invalid STAC catalog hierarchy in `{table}`: {reason}")]
    CatalogGraph {
        /// The mixed Catalog and Collection table.
        table: iceberg::TableIdent,
        /// The violated rule, naming the records involved.
        reason: String,
    },

    /// The STAC catalog has no Collection with this ID. A Catalog may have it.
    #[error("no Collection with ID `{0}` was found")]
    CollectionNotFound(String),

    /// The Collection exists but has no linked Item table.
    #[error("Collection `{0}` has no linked Item table")]
    NoItemTable(String),

    /// An Item table cannot be created for, or linked to, a Collection.
    #[error("cannot link Item table `{table}` to Collection `{collection}`: {reason}")]
    InvalidItemTable {
        /// ID of the Collection.
        collection: String,
        /// Requested table name, without its namespace.
        table: String,
        /// The violated rule.
        reason: String,
    },

    /// A new Item table was created, but its link was not confirmed.
    ///
    /// The empty table is kept. Finish with
    /// [`StacCatalog::link_item_table`](crate::StacCatalog::link_item_table),
    /// which succeeds without a commit if the link did land.
    #[error(
        "created Item table `{table}` but did not confirm its link to Collection `{collection}`: {source}"
    )]
    ItemTableNotLinked {
        /// ID of the Collection.
        collection: String,
        /// The table that was created.
        table: iceberg::TableIdent,
        /// Why the link failed.
        #[source]
        source: Box<Error>,
    },

    /// A record could not be converted to or from JSON.
    #[error("cannot convert `{field}` of a STAC record: {source}")]
    CatalogJson {
        /// Column or member being converted, or `record` for a whole row.
        field: String,
        /// The underlying JSON error.
        #[source]
        source: serde_json::Error,
    },

    /// A schema omitted a required column or nested member.
    #[error("missing STAC field `{0}`")]
    MissingField(String),

    /// A publisher column would shadow a writer or Iceberg metadata column.
    #[error("reserved Item column `{0}`")]
    ReservedField(String),

    /// More than one Arrow field has the same name within a struct or at the top level.
    #[error("duplicate Arrow field `{name}` in {scope}")]
    DuplicateField {
        /// Repeated field name.
        name: String,
        /// The enclosing struct name or the top level of the schema.
        scope: String,
    },

    /// The field has a type outside the supported STAC mapping.
    #[error("invalid type for `{field}`: expected {expected}, got {actual}")]
    InvalidType {
        /// Field path in the Item schema.
        field: String,
        /// Required logical type.
        expected: &'static str,
        /// Type supplied by the producer or resolved by Iceberg.
        actual: String,
    },

    /// The reader schema, emitted schema, or committed Item schema is incompatible.
    #[error("schema mismatch at `{field}`: expected {expected}, got {actual}")]
    SchemaMismatch {
        /// Field path, or the batch schema when the reader's declaration changes.
        field: String,
        /// Required field, type or other schema property.
        expected: String,
        /// Observed schema property.
        actual: String,
    },

    /// A visible value violates the Item table's admission rules.
    #[error(
        "invalid value at {field:?}, input row {input_row} (batch row {row}){item}: {reason}",
        item = .item_id.as_ref().map(|id| format!(", Item {id:?}")).unwrap_or_default()
    )]
    InvalidValue {
        /// Field path, including nested elements where applicable.
        field: String,
        /// Zero-based row in the input batch, not an index into child storage.
        row: usize,
        /// Zero-based row across the entire input stream.
        input_row: u64,
        /// Nonempty Item ID when available.
        item_id: Option<String>,
        /// Reason for rejecting the value.
        reason: &'static str,
    },

    /// Iceberg could not resolve a field's Arrow schema semantics.
    #[error("cannot resolve the schema for `{field}`: {source}")]
    FieldSchema {
        /// Field path in the Item schema.
        field: String,
        /// Iceberg's schema conversion error.
        #[source]
        source: Box<iceberg::Error>,
    },

    /// Arrow could not decode, cast, or construct the required storage array.
    #[error("cannot normalize `{field}`: {source}")]
    BatchArrow {
        /// Field path, or the batch when construction fails.
        field: String,
        /// Arrow's underlying error.
        #[source]
        source: ArrowError,
    },

    /// The submission contained no rows.
    #[error("empty Item submission")]
    EmptySubmission,

    /// An exact Item ID occurred more than once in the submission.
    #[error("duplicate Item ID at input row {row}; first seen at input row {first_row}")]
    DuplicateId {
        /// Zero-based row of the duplicate across all input batches.
        row: i64,
        /// Zero-based row of its first occurrence across all input batches.
        first_row: i64,
    },

    /// The submission exceeded the signed row offset range of the scratch index.
    #[error("Item submission exceeds the scratch index row offset range")]
    ScratchRowOverflow,

    /// A failed or finished spool cannot accept or finalize more input.
    #[error("scratch spool is no longer open for input")]
    ScratchNotSpooling,

    /// Access to the scratch directory or one of its files failed.
    #[error("cannot {operation} at {path:?}: {source}")]
    ScratchIo {
        /// The failing operation.
        operation: &'static str,
        /// The directory or file involved.
        path: PathBuf,
        /// The underlying I/O error.
        #[source]
        source: IoError,
    },

    /// Arrow could not read or write the normalized scratch stream.
    #[error("cannot {operation} at {path:?}: {source}")]
    ScratchIpc {
        /// The failing operation.
        operation: &'static str,
        /// The IPC stream file.
        path: PathBuf,
        /// The underlying Arrow error.
        #[source]
        source: ArrowError,
    },

    /// The private scratch index reported a database error.
    #[error("cannot {operation} at {path:?}: {source}")]
    ScratchIndex {
        /// The failing operation.
        operation: &'static str,
        /// The scratch index file.
        path: PathBuf,
        /// The underlying database error.
        #[source]
        source: Box<dyn StdError + Send + Sync>,
    },

    /// An attempt exceeded a limit that the caller opted into.
    ///
    /// This is an ordinary pre-publication failure: nothing was committed,
    /// unpublished data files and attempt scratch were removed, and the owner
    /// stays ready for the next write. The values are an approximate
    /// measurement, not a guarantee about process memory or disk usage; see
    /// [`WriterLimits`](crate::WriterLimits).
    #[error("Item attempt exceeded the {limit} limit: {observed} > {configured} bytes")]
    LimitExceeded {
        /// The limit that was exceeded.
        limit: Limit,
        /// The configured maximum, in bytes.
        configured: u64,
        /// The measured size that exceeded it, in bytes.
        observed: u64,
    },

    /// Scratch could not be initialized and cleanup also failed.
    #[error("scratch setup failed: {source}; cleanup also failed: {cleanup}")]
    ScratchSetupCleanup {
        /// The original initialization error.
        #[source]
        source: Box<Error>,
        /// The additional cleanup error.
        cleanup: Box<Error>,
    },

    /// Iceberg failed during metadata preflight or staged rewrite.
    #[error("cannot {operation} for Item rewrite: {source}")]
    RewriteIceberg {
        /// Stage of the rewrite that failed.
        operation: &'static str,
        /// Native planning, storage or writer failure.
        #[source]
        source: Box<iceberg::Error>,
    },

    /// The partition and sort stage could not execute or spill.
    #[error("cannot order Item rewrite batches: {0}")]
    RewriteOrder(#[source] Box<dyn std::error::Error + Send + Sync>),

    /// Arrow could not construct or filter a rewrite batch.
    #[error("cannot {operation} for Item rewrite: {source}")]
    RewriteArrow {
        /// Failing batch operation.
        operation: &'static str,
        /// Underlying Arrow error.
        #[source]
        source: ArrowError,
    },

    /// A submitted ID matched more than one live row of the base snapshot.
    #[error("Item at input row {input_row} matched multiple live rows (second file: {path})")]
    DuplicateLiveMatch {
        /// Zero-based offset in the submission.
        input_row: i64,
        /// File of the second match.
        path: String,
    },

    /// Metadata, scan, index, and replay did not describe the same rewrite.
    #[error("cannot verify Item rewrite coverage at {path:?}: {reason}")]
    RewriteCoverage {
        /// File when the inconsistency can be attributed to one.
        path: Option<String>,
        /// Invariant that failed.
        reason: &'static str,
    },

    /// Iceberg rejected the schema or could not represent an Arrow type.
    #[error(transparent)]
    Iceberg(#[from] iceberg::Error),

    /// The target table or its namespace does not exist.
    #[error("table `{table}` was not found: {source}")]
    TableNotFound {
        /// Requested Iceberg table.
        table: iceberg::TableIdent,
        /// Catalog's rejection.
        #[source]
        source: Box<iceberg::Error>,
    },

    /// The catalog could not load the target table.
    #[error("cannot load table `{table}`: {source}")]
    TableLoad {
        /// Requested Iceberg table.
        table: iceberg::TableIdent,
        /// Catalog's underlying error.
        #[source]
        source: Box<iceberg::Error>,
    },

    /// The writer's table name now resolves to a different physical table.
    #[error("Item table `{table}` was replaced: expected UUID {expected}, got {actual}")]
    ItemTableReplaced {
        /// Requested Iceberg table.
        table: iceberg::TableIdent,
        /// UUID bound when the writer was opened.
        expected: uuid::Uuid,
        /// UUID found on reload.
        actual: uuid::Uuid,
    },

    /// The target table does not have a supported writable layout.
    #[error("unsupported layout for table `{table}`: {reason}")]
    UnsupportedLayout {
        /// Requested Iceberg table.
        table: iceberg::TableIdent,
        /// Unsupported metadata property.
        reason: &'static str,
    },

    /// The input reader could not produce a record batch.
    #[error("cannot read Item batch: {0}")]
    Reader(#[source] ArrowError),

    /// An attempt could not obtain the caller's Tokio runtime handle.
    #[error("Item attempt requires an active Tokio runtime: {0}")]
    AttemptRuntime(#[source] Box<dyn StdError + Send + Sync>),

    /// The OS could not start the dedicated attempt thread.
    #[error("cannot start Item attempt worker: {0}")]
    AttemptSpawn(#[source] std::io::Error),

    /// The caller stopped waiting before the attempt reached publication.
    #[error("Item attempt cancelled")]
    AttemptCancelled,

    /// A worker exited without reporting its outcome.
    #[error("Item attempt worker exited without an outcome: {0}")]
    AttemptWorkerLost(#[source] Box<dyn StdError + Send + Sync>),

    /// A prior attempt left this writer blocked pending reconciliation.
    #[error("Item writer for table `{0}` is blocked")]
    AttemptBlocked(iceberg::TableIdent),

    /// The table changed after planning and no update was forwarded.
    #[error("cannot commit to `{table}`: {source}")]
    CommitConflict {
        /// Target Iceberg table.
        table: iceberg::TableIdent,
        /// Details of the rejected refresh.
        #[source]
        source: Box<iceberg::Error>,
    },

    /// The native commit failed before forwarding an update.
    #[error("commit to `{table}` failed before publication: {source}")]
    CommitFailed {
        /// Target Iceberg table.
        table: iceberg::TableIdent,
        /// Native transaction or guarded refresh failure.
        #[source]
        source: Box<iceberg::Error>,
    },

    /// An update was forwarded but publication could not be verified.
    #[error("unknown commit outcome for table `{table}`: {source}")]
    CommitUnknown {
        /// Target Iceberg table.
        table: iceberg::TableIdent,
        /// Catalog error or reason the acknowledgement could not be verified.
        #[source]
        source: std::sync::Arc<iceberg::Error>,
    },
}
