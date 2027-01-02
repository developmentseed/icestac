/// Errors converting a flattened Item schema.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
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

    /// Iceberg schema conversion failed.
    #[error(transparent)]
    Iceberg(#[from] iceberg::Error),
}
