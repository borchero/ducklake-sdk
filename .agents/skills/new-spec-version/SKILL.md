---
name: new-spec-version
description: Update the SDK to be compatible with a new version of the DuckLake specification.
user-invocable: true
disable-model-invocation: true
---

# Context

The SDK supports multiple versions of the DuckLake specification at the same time: catalogs that implement an older
(but still current) version can be used without upgrading them, new catalogs implement the latest version, and
`upgrade=True` upgrades catalogs to the latest version. The version of a connected catalog is available via
`DucklakeConnection::spec_version` and must be passed explicitly to the versioned helpers of the database layer (e.g.
`Transaction::insert_entities`).

When adding a new spec version, start by updating the `crates/ducklake/src/spec` folder for the new version.
Afterwards, the remainder of the codebase should be updated s.t. `cargo check` runs successfully and the SDK behaves
correctly for catalogs of _all_ supported versions.

## Instructions

Follow these steps to add support for a new version of the DuckLake specification in the Rust SDK:

1. Extract the version of the new specification to support from the user query. Add the new version as the last
   variant of `SpecVersion` in `spec/version.rs` and update `SpecVersion::LATEST`. If the new version drops support for
   older catalogs (i.e. requires catalogs to be upgraded), update `SpecVersion::MIN_CURRENT`.
2. Find the relevant migration in the official DuckDB ducklake implementation at <https://github.com/duckdb/ducklake>.
   Migrations are implemented by the metadata managers in `src/storage/ducklake_metadata_manager.cpp` and
   `src/metadata_manager/`. The relevant migration is the one which migrates from the previous latest supported spec
   version to the new one.
3. Update all entity definitions in `entities.rs` in line with the new specification. This especially includes adding
   new fields, updating existing ones, and adding new entity types if necessary. Make sure that the order of fields
   matches the order in the official implementation. New fields MUST be annotated with `#[since = "x.y"]` (and be
   `Option`s), new entities with `#[ducklake_table(since = "x.y")]`, such that they are only read and written for
   catalogs that implement the new version.
4. Add a new upgrade in the `upgrades/` folder in a new file matching the name of the new version and register it in
   `upgrades/mod.rs`. The implementation of the new upgrade must be structurally equivalent to the implementation of
   the existing upgrades. Do not add comments just like it is the case for existing upgrades. Newly created tables MUST
   NOT be created with `Table::create_entity` but with manual `create_table!` calls. Upgrades MUST NOT access
   `crate::spec::entities` as this renders upgrades useless once the entities are updated. Data migrations must be
   ported such that they work for all catalog databases (SQLite, PostgreSQL, and MySQL).
5. Update `init.rs` with newly available entities and, if necessary, new defaults. Whether the latter is necessary
   depends on whether the initialization of new catalogs in the official implementation differs from what is currently
   implemented.
6. Update the constants in `metadata.rs` to match the descriptions and available options in
   <https://raw.githubusercontent.com/duckdb/ducklake/main/src/functions/ducklake_options.cpp>. Update the remainder of
   the codebase to support new options for reading and writing global, schema-level, and table-level metadata. Make
   sure to skip experimental options.
7. Add a snapshot of a catalog implementing the _previous_ latest version to `tests/_snapshots` (see
   `make_snapshot.sh`, which requires a `ducklake-vX-Y` pixi environment with the matching DuckDB version) and a test
   in `tests/unit/ducklake/test_connect.py` which verifies that the SDK upgrades the snapshot to the new version.

Afterwards, work on required updates to the rest of the codebase. Behavior that differs between versions must branch
on the catalog's version, and features that are only available for the new version must raise
`DucklakeError::UnsupportedByVersion` for older catalogs. The tests can be run for catalogs of a specific version via
`pytest --spec-version x.y`; add CI jobs for every supported version that is not the latest.
