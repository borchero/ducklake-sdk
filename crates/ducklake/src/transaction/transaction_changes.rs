use std::collections::{HashMap, HashSet};

use arrow_array::RecordBatch;
use itertools::Itertools;
use sea_query::{
    Alias,
    Asterisk,
    ColumnDef,
    Condition,
    Expr,
    ExprTrait,
    IntoIden,
    Query,
    Table,
    Value,
};

use crate::db::sea_query_ext::{CreatableEntity, CreateTable, EntityColumn, InsertableEntity};
use crate::spec::*;
use crate::transaction::CommitState;
use crate::{Bound, DucklakeResult, db};

/// Typed changes collected for one commit attempt, before any catalog writes.
#[derive(Default)]
pub(super) struct TransactionChanges {
    pub new_schemas: Vec<DucklakeSchema>,
    pub new_tables: Vec<DucklakeTable>,
    pub new_views: Vec<DucklakeView>,
    pub new_macros: Vec<DucklakeMacro>,
    pub new_macro_impls: Vec<DucklakeMacroImpl>,
    pub new_macro_parameters: Vec<DucklakeMacroParameters>,
    pub new_columns: Vec<DucklakeColumn>,
    pub new_partition_info: Vec<DucklakePartitionInfo>,
    pub new_partition_columns: Vec<DucklakePartitionColumn>,
    pub new_sort_info: Vec<DucklakeSortInfo>,
    pub new_sort_expressions: Vec<DucklakeSortExpression>,
    pub new_tags: Vec<DucklakeTag>,
    pub new_column_tags: Vec<DucklakeColumnTag>,
    pub new_view_column_tags: Vec<DucklakeViewColumnTag>,
    pub dropped_schemas: HashSet<i64>,
    pub dropped_tables: HashSet<i64>,
    pub dropped_views: HashSet<i64>,
    pub dropped_macros: HashSet<i64>,
    pub detached_tables: HashSet<i64>,
    pub renamed_tables: HashMap<i64, String>,
    pub retired_partition_tables: HashSet<i64>,
    pub retired_sort_tables: HashSet<i64>,
    pub retired_columns: HashSet<(i64, i64)>,
    pub table_tags: HashMap<i64, Vec<TagChange>>,
    pub column_tags: HashMap<(i64, i64), Vec<TagChange>>,
    pub view_column_tags: HashMap<(i64, String), Vec<TagChange>>,
    pub files: FileChanges,
    /// Tables whose schema changes in this commit, tracked in `ducklake_schema_versions`.
    pub schema_changed_tables: HashSet<i64>,
    pub inline_tables: HashMap<i64, crate::Schema>,
    pub inline_data: HashMap<i64, Vec<RecordBatch>>,
    pub written_columns: HashMap<i64, HashSet<i64>>,
}

/// Explicit tag edits retain their order because SQL determines key equality.
pub(super) struct TagChange {
    pub key: String,
    pub value: Option<String>,
}

impl TagChange {
    /// A change that sets the provided tag.
    pub(super) fn set(tag: &crate::Tag) -> Self {
        Self {
            key: tag.key.clone(),
            value: Some(tag.value.clone()),
        }
    }

    /// A change that removes the tag with the provided key.
    pub(super) fn unset(key: &str) -> Self {
        Self {
            key: key.to_owned(),
            value: None,
        }
    }
}

#[derive(Default)]
pub(super) struct FileChanges {
    pub column_mappings: Vec<DucklakeColumnMapping>,
    pub name_mappings: Vec<DucklakeNameMapping>,
    pub data_files: Vec<DucklakeDataFile>,
    pub partition_values: Vec<DucklakeFilePartitionValue>,
    pub column_stats: Vec<DucklakeFileColumnStats>,
    pub delete_files: Vec<DucklakeDeleteFile>,
    pub inline_deletes: HashMap<i64, Vec<DucklakeInlinedDelete>>,
}

impl TransactionChanges {
    /// Persist the collected changes in dependency order within a single transaction.
    pub(super) async fn persist(
        self,
        tx: &mut db::Transaction<'_>,
        state: &mut CommitState<'_>,
    ) -> DucklakeResult<()> {
        let snapshot_id = state.snapshot_id();
        let spec_version = state.spec_version();

        macro_rules! delete {
            ($table:ident, $column:ident, $ids:expr) => {
                tx.delete_rows($table::Table, [$table::Column::$column], &$ids)
                    .await?;
            };
        }
        macro_rules! retire {
            ($table:ident, $column:ident, $ids:expr) => {
                retire_rows(
                    tx,
                    snapshot_id,
                    $table::Table,
                    [$table::Column::$column],
                    $table::Column::EndSnapshot,
                    $ids.map(|id| [(*id).into()]).collect(),
                )
                .await?;
            };
            ($table:ident, [$($column:ident),+], $rows:expr) => {
                retire_rows(
                    tx,
                    snapshot_id,
                    $table::Table,
                    [$($table::Column::$column),+],
                    $table::Column::EndSnapshot,
                    $rows,
                )
                .await?;
            };
        }

        // Detaching transfers ownership of file metadata, so remove those rows physically.
        let detached_tables: Vec<_> = self
            .detached_tables
            .into_iter()
            .map(|id| [id.into()])
            .collect();
        delete!(ducklake_file_column_stats, TableId, detached_tables);
        delete!(ducklake_file_partition_value, TableId, detached_tables);
        delete!(ducklake_data_file, TableId, detached_tables);
        delete!(ducklake_delete_file, TableId, detached_tables);

        retire!(
            ducklake_table,
            TableId,
            self.dropped_tables.iter().chain(self.renamed_tables.keys())
        );
        retire!(ducklake_schema, SchemaId, self.dropped_schemas.iter());
        retire!(ducklake_view, ViewId, self.dropped_views.iter());
        if DucklakeViewColumnTag::SINCE <= spec_version {
            retire!(ducklake_view_column_tag, ViewId, self.dropped_views.iter());
        }
        retire!(ducklake_macro, MacroId, self.dropped_macros.iter());
        retire!(ducklake_column, TableId, self.dropped_tables.iter());
        retire!(ducklake_column_tag, TableId, self.dropped_tables.iter());
        retire!(ducklake_data_file, TableId, self.dropped_tables.iter());
        retire!(ducklake_delete_file, TableId, self.dropped_tables.iter());
        retire!(
            ducklake_partition_info,
            TableId,
            self.dropped_tables
                .iter()
                .chain(&self.retired_partition_tables)
        );
        retire!(
            ducklake_sort_info,
            TableId,
            self.dropped_tables.iter().chain(&self.retired_sort_tables)
        );
        retire!(
            ducklake_tag,
            ObjectId,
            self.dropped_tables
                .iter()
                .chain(&self.dropped_schemas)
                .chain(&self.dropped_views)
        );
        retire!(
            ducklake_column,
            [TableId, ColumnId],
            self.retired_columns
                .iter()
                .map(|&(table, column)| [table.into(), column.into()])
                .collect()
        );

        tx.insert_entities(self.new_schemas, spec_version).await?;
        persist_table_renames(tx, snapshot_id, self.renamed_tables, spec_version).await?;
        tx.insert_entities(self.new_tables, spec_version).await?;
        tx.insert_entities(self.new_views, spec_version).await?;
        tx.insert_entities(self.new_macros, spec_version).await?;
        tx.insert_entities(self.new_macro_impls, spec_version)
            .await?;
        tx.insert_entities(self.new_macro_parameters, spec_version)
            .await?;
        tx.insert_entities(self.new_columns, spec_version).await?;
        tx.insert_entities(self.new_partition_info, spec_version)
            .await?;
        tx.insert_entities(self.new_partition_columns, spec_version)
            .await?;
        tx.insert_entities(self.new_sort_info, spec_version).await?;
        tx.insert_entities(self.new_sort_expressions, spec_version)
            .await?;
        tx.insert_entities(self.new_tags, spec_version).await?;
        tx.insert_entities(self.new_column_tags, spec_version)
            .await?;
        tx.insert_entities(self.new_view_column_tags, spec_version)
            .await?;

        // Initial tags are ordinary inserts. Explicit edits retire earlier values using SQL's
        // key equality, including values inserted earlier in this same commit.
        persist_tags(
            tx,
            snapshot_id,
            spec_version,
            ducklake_tag::Table,
            [ducklake_tag::Column::ObjectId, ducklake_tag::Column::Key],
            ducklake_tag::Column::EndSnapshot,
            self.table_tags,
            |id, key| [(*id).into(), key.into()],
            |object_id, key, value| DucklakeTag {
                object_id,
                begin_snapshot: snapshot_id,
                end_snapshot: None,
                key,
                value,
            },
        )
        .await?;
        persist_tags(
            tx,
            snapshot_id,
            spec_version,
            ducklake_column_tag::Table,
            [
                ducklake_column_tag::Column::TableId,
                ducklake_column_tag::Column::ColumnId,
                ducklake_column_tag::Column::Key,
            ],
            ducklake_column_tag::Column::EndSnapshot,
            self.column_tags,
            |&(table, column), key| [table.into(), column.into(), key.into()],
            |(table_id, column_id), key, value| DucklakeColumnTag {
                table_id,
                column_id,
                begin_snapshot: snapshot_id,
                end_snapshot: None,
                key,
                value,
            },
        )
        .await?;

        persist_tags(
            tx,
            snapshot_id,
            spec_version,
            ducklake_view_column_tag::Table,
            [
                ducklake_view_column_tag::Column::ViewId,
                ducklake_view_column_tag::Column::ColumnName,
                ducklake_view_column_tag::Column::Key,
            ],
            ducklake_view_column_tag::Column::EndSnapshot,
            self.view_column_tags,
            |(view, column), key| [(*view).into(), column.as_str().into(), key.into()],
            |(view_id, column_name), key, value| DucklakeViewColumnTag {
                view_id,
                column_name,
                begin_snapshot: snapshot_id,
                end_snapshot: None,
                key,
                value,
            },
        )
        .await?;

        persist_files(tx, self.files, spec_version).await?;
        let schema_versions = self
            .schema_changed_tables
            .iter()
            .map(|&table_id| DucklakeSchemaVersions {
                begin_snapshot: snapshot_id,
                schema_version: state.schema_version(),
                table_id: Some(table_id),
            })
            .collect::<Vec<_>>();
        tx.insert_entities(schema_versions, spec_version).await?;
        persist_inline_data(
            tx,
            self.inline_tables,
            self.inline_data,
            &self.schema_changed_tables,
            state.schema_version(),
            spec_version,
        )
        .await?;
        persist_statistics(tx, state, self.written_columns).await
    }
}

/* ------------------------------------------ DELETION ----------------------------------------- */

async fn retire_rows<C: IntoIden + Copy, const K: usize>(
    tx: &mut db::Transaction<'_>,
    snapshot_id: i64,
    table: impl IntoIden,
    keys: [C; K],
    end_snapshot: C,
    rows: Vec<[Value; K]>,
) -> DucklakeResult<()> {
    tx.update_matching_rows(
        table,
        keys,
        &rows,
        [(end_snapshot, snapshot_id.into())],
        Condition::all().add(Expr::col(end_snapshot).is_null()),
    )
    .await
}

/* ---------------------------------------- PERSISTENCE ---------------------------------------- */

async fn persist_table_renames(
    tx: &mut db::Transaction<'_>,
    snapshot_id: i64,
    renames: HashMap<i64, String>,
    spec_version: SpecVersion,
) -> DucklakeResult<()> {
    use ducklake_table::Column;

    tx.copy_rows_with_updates(
        ducklake_table::Table,
        [Column::TableId],
        [Column::TableName],
        renames
            .into_iter()
            .map(|(id, name)| ([id.into()], [name.into()]))
            .collect(),
        [
            (Column::BeginSnapshot, snapshot_id.into()),
            (Column::EndSnapshot, None::<i64>.into()),
        ],
        Condition::all().add(Expr::col(Column::EndSnapshot).eq(snapshot_id)),
        spec_version,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn persist_tags<K: Clone, E: InsertableEntity, C: IntoIden + Copy, const N: usize>(
    tx: &mut db::Transaction<'_>,
    snapshot_id: i64,
    spec_version: SpecVersion,
    table: impl IntoIden,
    keys: [C; N],
    end_snapshot: C,
    changes: HashMap<K, Vec<TagChange>>,
    key_values: impl Fn(&K, &str) -> [Value; N],
    entity: impl Fn(K, String, String) -> E,
) -> DucklakeResult<()> {
    let table = table.into_iden();
    let mut pending: Vec<_> = changes
        .into_iter()
        .map(|(key, changes)| (key, changes.into_iter()))
        .collect();
    loop {
        let mut retirements = Vec::new();
        let mut inserts = Vec::new();
        // Different objects are independent; edits to one object's keys must stay ordered.
        for (key, changes) in &mut pending {
            if let Some(change) = changes.next() {
                retirements.push(key_values(key, &change.key));
                if let Some(value) = change.value {
                    inserts.push(entity(key.clone(), change.key, value));
                }
            }
        }
        if retirements.is_empty() {
            break;
        }
        retire_rows(
            tx,
            snapshot_id,
            table.clone(),
            keys,
            end_snapshot,
            retirements,
        )
        .await?;
        tx.insert_entities(inserts, spec_version).await?;
    }
    Ok(())
}

async fn persist_files(
    tx: &mut db::Transaction<'_>,
    files: FileChanges,
    spec_version: SpecVersion,
) -> DucklakeResult<()> {
    tx.insert_entities(files.column_mappings, spec_version)
        .await?;
    tx.insert_entities(files.name_mappings, spec_version)
        .await?;
    tx.insert_entities(files.data_files, spec_version).await?;
    tx.insert_entities(files.partition_values, spec_version)
        .await?;
    tx.insert_entities(files.column_stats, spec_version).await?;
    tx.insert_entities(files.delete_files, spec_version).await?;
    for (table_id, deletes) in files.inline_deletes {
        let name = DucklakeInlinedDelete::table_name(table_id);
        let query = Table::create_entity::<DucklakeInlinedDelete>(tx.dialect(), spec_version)
            .table(name.clone())
            .if_not_exists()
            .to_owned();
        tx.execute(&query).await?;
        tx.insert_entities_into(&name, deletes, spec_version)
            .await?;
    }
    Ok(())
}

async fn persist_inline_data(
    tx: &mut db::Transaction<'_>,
    tables: HashMap<i64, crate::Schema>,
    data: HashMap<i64, Vec<arrow_array::RecordBatch>>,
    schema_changed_tables: &HashSet<i64>,
    schema_version: i64,
    spec_version: SpecVersion,
) -> DucklakeResult<()> {
    #[cfg(feature = "mysql")]
    if matches!(tx.dialect(), db::Dialect::MySql) {
        if !data.is_empty() {
            unimplemented!("data inlining is not yet implemented for MySQL");
        }
        return Ok(());
    }

    // Tables whose schema changes in this commit always need new storage; all others reuse
    // existing storage if it is still current.
    let unchanged: Vec<_> = tables
        .keys()
        .copied()
        .filter(|id| !schema_changed_tables.contains(id))
        .collect();
    let mut names = current_inline_tables(tx, &unchanged).await?;

    // The catalog-wide schema version also advances for unrelated changes (e.g. tags or other
    // tables). New storage must instead be registered at the version of the table's last schema
    // change: only this version is guaranteed to have a `ducklake_schema_versions` entry, which
    // retains the table's schema after snapshot expiration.
    let missing: Vec<_> = unchanged
        .into_iter()
        .filter(|id| !names.contains_key(id))
        .collect();
    let versions = last_schema_changes(tx, &missing).await?;

    let mut registrations = Vec::new();
    for (table_id, schema) in tables {
        if names.contains_key(&table_id) {
            continue;
        }
        let schema_version = versions.get(&table_id).copied().unwrap_or(schema_version);
        let name = DucklakeInlinedData::table_name(table_id, schema_version);
        let dialect = tx.dialect();
        let mut query = Table::create();
        query.table(name.clone());
        for column in ducklake_inlined_data::Column::iter_in(spec_version) {
            query.col(ColumnDef::new_with_type(
                Alias::new(DucklakeInlinedData::column_name(column, spec_version)),
                dialect.column_type_i64(),
            ));
        }
        for (column, info) in schema.columns {
            query.col(ColumnDef::new_with_type(
                column,
                dialect.column_type_for_data_inlining(&info.dtype)?,
            ));
        }
        tx.execute(&query).await?;
        registrations.push(DucklakeInlinedDataTables {
            table_id,
            table_name: name.clone(),
            schema_version,
        });
        names.insert(table_id, name);
    }
    tx.insert_entities(registrations, spec_version).await?;

    for (table_id, batches) in data {
        let name = &names[&table_id];
        for batch in batches {
            tx.insert_all_arrow(name, batch).await?;
        }
    }
    Ok(())
}

/// Find the latest inline storage of each table that is not older than the table's schema, i.e.
/// that was registered at or after the table's last schema change.
async fn current_inline_tables(
    tx: &mut db::Transaction<'_>,
    table_ids: &[i64],
) -> DucklakeResult<HashMap<i64, String>> {
    use ducklake_inlined_data_tables as inlined;
    use ducklake_schema_versions as versions;

    if table_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let later_schema_change = Query::select()
        .expr(Expr::val(1))
        .from(versions::Table)
        .and_where(
            Expr::col((versions::Table, versions::Column::TableId))
                .equals((inlined::Table, inlined::Column::TableId)),
        )
        .and_where(
            Expr::col((versions::Table, versions::Column::SchemaVersion))
                .gt(Expr::col((inlined::Table, inlined::Column::SchemaVersion))),
        )
        .to_owned();
    let query = Query::select()
        .column(Asterisk)
        .from(inlined::Table)
        .and_where(
            inlined::Column::TableId
                .col()
                .is_in(table_ids.iter().copied()),
        )
        .and_where(Expr::exists(later_schema_change).not())
        .to_owned();
    let tables: Vec<DucklakeInlinedDataTables> = tx.fetch_all(&query).await?;
    Ok(tables
        .into_iter()
        .map(|table| (table.table_id, table))
        .into_grouping_map()
        .max_by_key(|_, table| table.schema_version)
        .into_iter()
        .map(|(id, table)| (id, table.table_name))
        .collect())
}

/// Find the schema version at which each table's schema last changed.
async fn last_schema_changes(
    tx: &mut db::Transaction<'_>,
    table_ids: &[i64],
) -> DucklakeResult<HashMap<i64, i64>> {
    use ducklake_schema_versions::Column;

    if table_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let query = Query::select()
        .column(Column::TableId)
        .expr(Column::SchemaVersion.col().max())
        .from(ducklake_schema_versions::Table)
        .and_where(Column::TableId.col().is_in(table_ids.iter().copied()))
        .group_by_col(Column::TableId)
        .to_owned();
    let versions: Vec<(i64, i64)> = tx.fetch_all(&query).await?;
    Ok(versions.into_iter().collect())
}

/// Persist the final statistics once, even when a table was written multiple times.
async fn persist_statistics(
    tx: &mut db::Transaction<'_>,
    state: &mut CommitState<'_>,
    written_columns: HashMap<i64, HashSet<i64>>,
) -> DucklakeResult<()> {
    let mut new_tables = Vec::new();
    let mut updated_tables = Vec::new();
    let mut new_columns = Vec::new();
    let mut updated_columns = Vec::new();
    for (table_id, column_ids) in written_columns {
        let column_ids: Vec<_> = column_ids
            .into_iter()
            .filter(|&column_id| state.column_stats_changed(table_id, column_id))
            .collect();
        let stats = state.table_stats(table_id).await?;
        let entity = DucklakeTableStats {
            table_id,
            record_count: stats.record_count(),
            next_row_id: stats.next_row_id(),
            file_size_bytes: stats.file_size_bytes(),
        };
        if stats.is_persisted() {
            updated_tables.push((
                [table_id.into()],
                [
                    entity.record_count.into(),
                    entity.next_row_id.into(),
                    entity.file_size_bytes.into(),
                ],
            ));
        } else {
            new_tables.push(entity);
        }

        for column_id in column_ids {
            let stats = stats.column_stats_mut(column_id);
            let (min, max) = (storable_bound(stats.min()), storable_bound(stats.max()));
            let entity = DucklakeTableColumnStats {
                table_id,
                column_id,
                contains_null: stats.contains_null(),
                contains_nan: stats.contains_nan(),
                min_value: min.map(|bound| bound.value.to_string()),
                max_value: max.map(|bound| bound.value.to_string()),
                extra_stats: None,
                min_is_exact: min.map(|bound| bound.is_exact),
                max_is_exact: max.map(|bound| bound.is_exact),
            };
            if stats.is_persisted() {
                updated_columns.push((
                    [table_id.into(), column_id.into()],
                    [
                        entity.contains_null.into(),
                        entity.contains_nan.into(),
                        entity.min_value.into(),
                        entity.max_value.into(),
                        entity.min_is_exact.into(),
                        entity.max_is_exact.into(),
                    ],
                ));
            } else {
                new_columns.push(entity);
            }
        }
    }

    tx.insert_entities(new_tables, state.spec_version()).await?;
    tx.insert_entities(new_columns, state.spec_version())
        .await?;
    use ducklake_table_stats::Column as TableColumn;
    tx.update_rows(
        ducklake_table_stats::Table,
        [TableColumn::TableId],
        [
            TableColumn::RecordCount,
            TableColumn::NextRowId,
            TableColumn::FileSizeBytes,
        ],
        updated_tables,
        state.spec_version(),
    )
    .await?;
    use ducklake_table_column_stats::Column as StatsColumn;
    tx.update_rows(
        ducklake_table_column_stats::Table,
        [StatsColumn::TableId, StatsColumn::ColumnId],
        [
            StatsColumn::ContainsNull,
            StatsColumn::ContainsNan,
            StatsColumn::MinValue,
            StatsColumn::MaxValue,
            StatsColumn::MinIsExact,
            StatsColumn::MaxIsExact,
        ],
        updated_columns,
        state.spec_version(),
    )
    .await?;
    Ok(())
}

/// Omit a bound that cannot be stored in the catalog. Like in DuckLake, string bounds with NUL
/// bytes are omitted on all catalog backends as PostgreSQL cannot store them in text columns.
pub(super) fn storable_bound(bound: Option<&Bound>) -> Option<&Bound> {
    bound.filter(|bound| {
        !matches!(&bound.value, crate::Value::Varchar(s) | crate::Value::Json(s) if s.contains('\0'))
    })
}
