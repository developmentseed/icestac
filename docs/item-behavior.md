# Item behavior

This checklist records behavior exercised by the retired Python public API tests. It is historical, not a description of a current writer or a promise of future support.

## Former Python behavior

- [x] Infer schemas from nonempty PyArrow or arro3 tables; reject dictionary inputs, missing required columns and incompatible field types. The inferred `id` was an Iceberg identifier and geometry was binary.
- [x] Insert Items into a collection table and replace matching IDs; reject mismatched collections, duplicate IDs in a batch and the reserved `collections` table. Dotted collection IDs worked as tuple identifiers.
- [x] Clear omitted optional fields on replacement, including nested asset and link fields; preserve populated extended links and support empty links.
- [x] Reject new fields unless schema evolution was enabled; evolve nested fields and write replacements together, without committing schema changes on a failed write.
- [x] Reject conflicting concurrent replacements rather than replay stale matches, and preserve the table's configured retry policy.
- [x] Accept dictionary-encoded columns, null geometry and interval Items; Arrow input was not checked for STAC temporal semantics.

## Current Rust scope

The Rust crate converts an Arrow schema to an Iceberg v3 schema and posts Items to existing supported tables, using `post(reader, mode)`. `WriteMode::Upsert` inserts new IDs and fully replaces matches. `WriteMode::Append` trusts the caller to supply new IDs. Both reject duplicate IDs within a submission. It also searches a table snapshot with ID, spatial, datetime and scalar CQL2 filters, field projection, sorting and a limit. It validates collection, ID and geometry values and serializes posts through a shared table owner. It does not create or evolve tables, coordinate independent writers, or validate STAC temporal semantics. Its geometry representation and schema requirements differ from the retired Python implementation. See the [README](../README.md) for ownership, cancellation and search limitations and [schema tests](../tests/schema.rs).
