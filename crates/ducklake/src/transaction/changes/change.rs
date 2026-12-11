use std::collections::HashSet;

use itertools::Itertools;

use super::{AppliedChange, AppliedChangeSet};
use crate::catalog::{ColumnRef, MacroRef, SchemaRef, TableRef, ViewRef};
use crate::transaction::{
    CommitDataFile,
    CommitInlineData,
    CommitState,
    TransactionChanges,
    executors,
};
use crate::{DucklakeError, DucklakeResult, db, io};

/* ----------------------------------------- CHANGE SET ---------------------------------------- */

/// A set of changes that ought to be applied within a transaction.
#[derive(Debug, Clone)]
pub(crate) struct ChangeSet {
    changes: Vec<Change>,
}

impl ChangeSet {
    /// Initialize a new change set from the provided changes.
    ///
    /// The change set retains the order of changes, but de-duplicates them based on their type.
    /// For example: if a table is renamed multiple times, only the last rename is kept.
    pub(crate) fn new(changes: Vec<Change>) -> Self {
        // Deduplicate in reverse to keep the last change for each key, then restore input order.
        let mut changes = changes
            .into_iter()
            .rev()
            .enumerate()
            .unique_by(|(index, change)| HashableChange::new(change, *index))
            .map(|(_, change)| change)
            .collect_vec();
        changes.reverse();

        // We also have to handle some special cases: if a table is deleted, all previous changes
        // to this table become irrelevant and should be removed. If a table is created in the
        // same transaction, the drop itself should also be removed.
        let created_tables: HashSet<_> = changes
            .iter()
            .filter_map(|c| {
                if let Change::CreateTable { table_ref, .. } = c {
                    Some(*table_ref)
                } else {
                    None
                }
            })
            .collect();
        let deleted_tables: HashSet<_> = changes
            .iter()
            .filter_map(|c| {
                if let Change::DeleteTable { table_ref, .. } = c {
                    Some(*table_ref)
                } else {
                    None
                }
            })
            .collect();
        changes.retain(|c| match c {
            Change::DeleteTable { table_ref, .. } => !created_tables.contains(table_ref),
            c => c
                .affected_table_ref()
                .map(|r| !deleted_tables.contains(&r))
                .unwrap_or(true),
        });

        // The same logic applies to macros created and deleted in one transaction.
        let created_macros: HashSet<_> = changes
            .iter()
            .filter_map(|change| match change {
                Change::CreateMacro { macro_ref, .. } => Some(*macro_ref),
                _ => None,
            })
            .collect();
        let deleted_macros: HashSet<_> = changes
            .iter()
            .filter_map(|change| match change {
                Change::DeleteMacro { macro_ref, .. } => Some(*macro_ref),
                _ => None,
            })
            .collect();
        changes.retain(|change| match change {
            Change::DeleteMacro { macro_ref, .. } => !created_macros.contains(macro_ref),
            Change::CreateMacro { macro_ref, .. } => !deleted_macros.contains(macro_ref),
            _ => true,
        });

        // The same logic applies to views: if a view is created and deleted in the same
        // transaction, both changes become irrelevant.
        let created_views: HashSet<_> = changes
            .iter()
            .filter_map(|c| {
                if let Change::CreateView { view_ref, .. } = c {
                    Some(*view_ref)
                } else {
                    None
                }
            })
            .collect();
        let deleted_views: HashSet<_> = changes
            .iter()
            .filter_map(|c| {
                if let Change::DeleteView { view_ref } = c {
                    Some(*view_ref)
                } else {
                    None
                }
            })
            .collect();
        changes.retain(|c| match c {
            Change::DeleteView { view_ref } => !created_views.contains(view_ref),
            c => c
                .affected_view_ref()
                .map(|r| !deleted_views.contains(&r))
                .unwrap_or(true),
        });

        // The same applies to schemas. However, there are no modifications other than schema
        // creation
        let created_schemas: HashSet<_> = changes
            .iter()
            .filter_map(|c| {
                if let Change::CreateSchema { schema_ref, .. } = c {
                    Some(*schema_ref)
                } else {
                    None
                }
            })
            .collect();
        let deleted_schemas: HashSet<_> = changes
            .iter()
            .filter_map(|c| {
                if let Change::DeleteSchema { schema_ref } = c {
                    Some(*schema_ref)
                } else {
                    None
                }
            })
            .collect();
        changes.retain(|c| match c {
            Change::DeleteSchema { schema_ref } => !created_schemas.contains(schema_ref),
            Change::CreateSchema { schema_ref, .. } => !deleted_schemas.contains(schema_ref),
            _ => true,
        });

        Self { changes }
    }

    /// Whether this change set is empty.
    pub(crate) fn is_empty(&self) -> bool {
        self.changes.is_empty()
    }

    /// Compute the applied from the changes in this change set.
    pub(crate) fn applied_change_set(&self, state: &mut CommitState<'_>) -> AppliedChangeSet {
        let applied_changes = self
            .changes
            .iter()
            .map(|c| c.applied_change(state))
            .collect();
        AppliedChangeSet::new(applied_changes)
    }

    /// Collect the catalog mutations for this change set.
    ///
    /// The state is used to obtain IDs for newly created objects as well as other metadata such
    /// as the current snapshot ID.
    pub(crate) async fn apply(
        &self,
        changes: &mut TransactionChanges,
        state: &mut CommitState<'_>,
        dialect: db::Dialect,
    ) -> DucklakeResult<()> {
        // The schema may have changed after inline data was queued. Validate its final schema
        // against the catalog backend before applying any changes.
        for change in &self.changes {
            if let Change::WriteTableInlineData { table_ref, .. } = change
                && !dialect
                    .supports_data_inlining(&state.table_schema(*table_ref), state.spec_version())
            {
                return Err(DucklakeError::InvalidChanges(
                    "cannot inline data for this table; write Parquet files instead".into(),
                ));
            }
        }

        for change in &self.changes {
            change.apply(changes, state).await?;
        }

        for table_ref in self.table_refs_with_schema_changes() {
            changes
                .schema_changed_tables
                .insert(state.table_id(table_ref));
            executors::create_inlined_data_table(changes, state, &table_ref, dialect);
        }

        // Finally, we need to check whether we wrote inline data without writing any data files.
        // In this case, we need to bump the next file ID as table stats are cached by file ID
        // (both in this SDK and the official DuckDB DuckLake extension).
        if self.contains_inline_data_writes_and_no_file_writes() {
            // Advance the file ID by generating and discarding a new one.
            let _ = state.file_id();
        }

        Ok(())
    }

    /// Whether there is at least one inline data write in this change set but no file write.
    fn contains_inline_data_writes_and_no_file_writes(&self) -> bool {
        self.changes
            .iter()
            .any(|c| matches!(c, Change::WriteTableInlineData { .. }))
            && !self
                .changes
                .iter()
                .any(|c| matches!(c, Change::WriteTableDataFiles { .. }))
    }

    /// Whether any of the changes in this change set affects the schema of the DuckLake. This
    /// essentially applies to all changes that do not insert or re-arrange data.
    pub(crate) fn changes_schema(&self) -> bool {
        self.changes.iter().any(|c| c.changes_schema())
    }

    fn table_refs_with_schema_changes(&self) -> Vec<TableRef> {
        self.changes
            .iter()
            .filter_map(|c| c.table_ref_with_schema_change())
            .unique()
            .collect()
    }

    /// Whether any of the changes in this change set requires to read or write table stats.
    pub(crate) fn requires_table_stats(&self) -> bool {
        self.changes.iter().any(|c| c.requires_table_stats())
    }
}

/* ------------------------------------------- CHANGE ------------------------------------------ */

/// A change to be applied within a transaction.
#[derive(Debug, Clone)]
pub(crate) enum Change {
    // --- SCHEMA CHANGES ---
    CreateSchema {
        schema_ref: SchemaRef,
        parent_ref: Option<SchemaRef>,
        name: crate::SchemaName,
        uuid: db::UuidText,
        path: io::DucklakePath,
    },
    DeleteSchema {
        schema_ref: SchemaRef,
    },
    // --- TABLE CHANGES ---
    CreateTable {
        schema_ref: SchemaRef,
        table_ref: TableRef,
        column_refs: Vec<Vec<ColumnRef>>,
        partition_column_refs: Option<Vec<ColumnRef>>,
        name: crate::QualifiedName,
        columns: Vec<crate::Column>,
        retired_columns: Vec<crate::spec::DucklakeColumn>,
        partition_columns: Option<Vec<crate::PartitionColumn>>,
        sort_info: Option<Vec<crate::SortExpression>>,
        path: io::DucklakePath,
        tags: crate::Tags,
    },
    WriteTableDataFiles {
        table_ref: TableRef,
        data_files: Vec<CommitDataFile>,
    },
    WriteTableInlineData {
        table_ref: TableRef,
        data: Vec<CommitInlineData>,
    },
    RenameTable {
        table_ref: TableRef,
        name: crate::QualifiedName,
    },
    UpdateTablePartitioning {
        table_ref: TableRef,
        partition_column_refs: Option<Vec<ColumnRef>>,
        partition_columns: Option<Vec<crate::PartitionColumn>>,
    },
    UpdateTableSortInfo {
        table_ref: TableRef,
        expressions: Option<Vec<crate::SortExpression>>,
    },
    DeleteTable {
        table_ref: TableRef,
        detach_files: bool,
    },
    AddTableTag {
        table_ref: TableRef,
        tag: crate::Tag,
    },
    RemoveTableTag {
        table_ref: TableRef,
        key: String,
    },
    // --- VIEW CHANGES ---
    CreateView {
        schema_ref: SchemaRef,
        view_ref: ViewRef,
        name: crate::QualifiedName,
        sql: String,
        dialect: String,
        column_aliases: Option<Vec<String>>,
        tags: crate::Tags,
    },
    DeleteView {
        view_ref: ViewRef,
    },
    AddViewColumnTag {
        view_ref: ViewRef,
        column: String,
        tag: crate::Tag,
    },
    RemoveViewColumnTag {
        view_ref: ViewRef,
        column: String,
        key: String,
    },
    // --- MACRO CHANGES ---
    CreateMacro {
        schema_ref: SchemaRef,
        macro_ref: MacroRef,
        name: crate::QualifiedName,
        macro_type: crate::MacroType,
        implementations: Vec<crate::MacroImplementation>,
    },
    DeleteMacro {
        macro_ref: MacroRef,
        macro_type: crate::MacroType,
    },
    // --- COLUMN CHANGES ---
    AddTableColumn {
        parent_column_ref: Option<ColumnRef>,
        column_refs: Vec<ColumnRef>,
        column: crate::Column,
    },
    UpdateTableColumn {
        parent_column_ref: Option<ColumnRef>,
        column_ref: ColumnRef,
        column: crate::Column,
    },
    RemoveTableColumn {
        column_ref: ColumnRef,
    },
    AddTableColumnTag {
        column_ref: ColumnRef,
        tag: crate::Tag,
    },
    RemoveTableColumnTag {
        column_ref: ColumnRef,
        key: String,
    },
}

impl Change {
    fn applied_change<'a>(&self, state: &mut CommitState<'a>) -> AppliedChange {
        use Change::*;
        match self {
            CreateSchema { name, .. } => AppliedChange::CreatedSchema { name: name.clone() },
            DeleteSchema { schema_ref } => AppliedChange::DroppedSchema {
                id: state.schema_id(*schema_ref),
            },
            CreateTable { name, .. } | RenameTable { name, .. } => AppliedChange::CreatedTable {
                name: name.to_owned(),
            },
            UpdateTablePartitioning { table_ref, .. }
            | UpdateTableSortInfo { table_ref, .. }
            | AddTableTag { table_ref, .. }
            | RemoveTableTag { table_ref, .. } => AppliedChange::AlteredTable {
                id: state.table_id(*table_ref),
            },
            AddTableColumn { column_refs, .. } => AppliedChange::AlteredTable {
                id: state.table_id(column_refs[0].table_ref),
            },
            UpdateTableColumn { column_ref, .. }
            | RemoveTableColumn { column_ref }
            | AddTableColumnTag { column_ref, .. }
            | RemoveTableColumnTag { column_ref, .. } => AppliedChange::AlteredTable {
                id: state.table_id(column_ref.table_ref),
            },
            DeleteTable { table_ref, .. } => AppliedChange::DroppedTable {
                id: state.table_id(*table_ref),
            },
            CreateView { name, .. } => AppliedChange::CreatedView {
                name: name.to_owned(),
            },
            DeleteView { view_ref } => AppliedChange::DroppedView {
                id: state.view_id(*view_ref),
            },
            AddViewColumnTag { view_ref, .. } | RemoveViewColumnTag { view_ref, .. } => {
                AppliedChange::AlteredView {
                    id: state.view_id(*view_ref),
                }
            }
            CreateMacro {
                name, macro_type, ..
            } => match macro_type {
                crate::MacroType::Scalar => AppliedChange::CreatedScalarMacro {
                    name: name.to_string(),
                },
                crate::MacroType::Table => AppliedChange::CreatedTableMacro {
                    name: name.to_string(),
                },
            },
            DeleteMacro {
                macro_ref,
                macro_type,
            } => match macro_type {
                crate::MacroType::Scalar => AppliedChange::DroppedScalarMacro {
                    id: state.macro_id(*macro_ref),
                },
                crate::MacroType::Table => AppliedChange::DroppedTableMacro {
                    id: state.macro_id(*macro_ref),
                },
            },
            WriteTableDataFiles { table_ref, .. } => AppliedChange::InsertedIntoTable {
                id: state.table_id(*table_ref),
            },
            WriteTableInlineData { table_ref, .. } => AppliedChange::InlinedInsert {
                id: state.table_id(*table_ref),
            },
        }
    }

    async fn apply<'a>(
        &self,
        changes: &mut TransactionChanges,
        state: &mut CommitState<'a>,
    ) -> DucklakeResult<()> {
        use Change::*;
        match self {
            // --- SCHEMA CHANGES ---
            CreateSchema {
                schema_ref,
                parent_ref,
                name,
                uuid,
                path,
            } => executors::create_schema(
                changes,
                state,
                schema_ref,
                parent_ref.as_ref(),
                name.leaf(),
                *uuid,
                path,
            ),
            DeleteSchema { schema_ref } => executors::delete_schema(changes, state, schema_ref),
            // --- TABLE CHANGES ---
            CreateTable {
                schema_ref,
                table_ref,
                column_refs,
                partition_column_refs,
                name,
                columns,
                retired_columns,
                partition_columns,
                sort_info,
                path,
                tags,
            } => executors::create_table(
                changes,
                state,
                schema_ref,
                table_ref,
                column_refs,
                partition_column_refs,
                name,
                columns,
                retired_columns,
                partition_columns,
                sort_info,
                path,
                tags,
            ),
            WriteTableDataFiles {
                table_ref,
                data_files,
            } => executors::write_table_data(changes, state, table_ref, data_files).await,
            WriteTableInlineData { table_ref, data } => {
                executors::write_table_inline_data(changes, state, table_ref, data).await
            }
            RenameTable { table_ref, name } => {
                executors::rename_table(changes, state, table_ref, name)
            }
            UpdateTablePartitioning {
                table_ref,
                partition_column_refs,
                partition_columns,
            } => executors::update_table_partitioning(
                changes,
                state,
                table_ref,
                partition_column_refs,
                partition_columns,
            ),
            UpdateTableSortInfo {
                table_ref,
                expressions,
            } => executors::update_table_sort_info(changes, state, table_ref, expressions),
            DeleteTable {
                table_ref,
                detach_files,
            } => executors::delete_table(changes, state, table_ref, *detach_files),
            AddTableTag { table_ref, tag } => {
                executors::add_table_tag(changes, state, table_ref, tag)
            }
            RemoveTableTag { table_ref, key } => {
                executors::remove_table_tag(changes, state, table_ref, key)
            }
            // --- VIEW CHANGES ---
            CreateView {
                schema_ref,
                view_ref,
                name,
                sql,
                dialect,
                column_aliases,
                tags,
            } => executors::create_view(
                changes,
                state,
                schema_ref,
                view_ref,
                name,
                sql,
                dialect,
                column_aliases,
                tags,
            ),
            DeleteView { view_ref } => executors::delete_view(changes, state, view_ref),
            AddViewColumnTag {
                view_ref,
                column,
                tag,
            } => executors::add_view_column_tag(changes, state, view_ref, column, tag),
            RemoveViewColumnTag {
                view_ref,
                column,
                key,
            } => executors::remove_view_column_tag(changes, state, view_ref, column, key),
            // --- MACRO CHANGES ---
            CreateMacro {
                schema_ref,
                macro_ref,
                name,
                macro_type,
                implementations,
            } => executors::create_macro(
                changes,
                state,
                schema_ref,
                macro_ref,
                name,
                *macro_type,
                implementations,
            ),
            DeleteMacro { macro_ref, .. } => executors::delete_macro(changes, state, macro_ref),
            // --- COLUMN CHANGES ---
            AddTableColumn {
                parent_column_ref,
                column_refs,
                column,
            } => {
                executors::add_table_column(changes, state, parent_column_ref, column_refs, column)
                    .await
            }
            UpdateTableColumn {
                parent_column_ref,
                column_ref,
                column,
            } => executors::update_table_column(
                changes,
                state,
                parent_column_ref,
                column_ref,
                column,
            ),
            RemoveTableColumn { column_ref } => {
                executors::remove_table_column(changes, state, column_ref)
            }
            AddTableColumnTag { column_ref, tag } => {
                executors::add_table_column_tag(changes, state, column_ref, tag)
            }
            RemoveTableColumnTag { column_ref, key } => {
                executors::remove_table_column_tag(changes, state, column_ref, key)
            }
        }
    }

    /// Whether this change affects the schema of the DuckLake.
    fn changes_schema(&self) -> bool {
        use Change::*;
        match self {
            CreateSchema { .. }
            | DeleteSchema { .. }
            | CreateTable { .. }
            | RenameTable { .. }
            | UpdateTablePartitioning { .. }
            | UpdateTableSortInfo { .. }
            | DeleteTable { .. }
            | AddTableTag { .. }
            | RemoveTableTag { .. }
            | CreateView { .. }
            | DeleteView { .. }
            | AddViewColumnTag { .. }
            | RemoveViewColumnTag { .. }
            | CreateMacro { .. }
            | DeleteMacro { .. }
            | AddTableColumn { .. }
            | UpdateTableColumn { .. }
            | RemoveTableColumn { .. }
            | AddTableColumnTag { .. }
            | RemoveTableColumnTag { .. } => true,
            WriteTableDataFiles { .. } | WriteTableInlineData { .. } => false,
        }
    }

    /// The TableRef which is affected by this change, if any.
    fn affected_table_ref(&self) -> Option<TableRef> {
        use Change::*;
        match self {
            CreateTable { table_ref, .. }
            | RenameTable { table_ref, .. }
            | UpdateTablePartitioning { table_ref, .. }
            | UpdateTableSortInfo { table_ref, .. }
            | DeleteTable { table_ref, .. }
            | AddTableTag { table_ref, .. }
            | RemoveTableTag { table_ref, .. }
            | WriteTableDataFiles { table_ref, .. }
            | WriteTableInlineData { table_ref, .. } => Some(*table_ref),
            UpdateTableColumn { column_ref, .. }
            | RemoveTableColumn { column_ref, .. }
            | AddTableColumnTag { column_ref, .. }
            | RemoveTableColumnTag { column_ref, .. } => Some(column_ref.table_ref),
            AddTableColumn { column_refs, .. } => column_refs.first().map(|r| r.table_ref),
            CreateSchema { .. }
            | DeleteSchema { .. }
            | CreateView { .. }
            | DeleteView { .. }
            | AddViewColumnTag { .. }
            | RemoveViewColumnTag { .. }
            | CreateMacro { .. }
            | DeleteMacro { .. } => None,
        }
    }

    /// The ViewRef which is affected by this change (other than its deletion), if any.
    fn affected_view_ref(&self) -> Option<ViewRef> {
        use Change::*;
        match self {
            CreateView { view_ref, .. }
            | AddViewColumnTag { view_ref, .. }
            | RemoveViewColumnTag { view_ref, .. } => Some(*view_ref),
            _ => None,
        }
    }

    /// The TableRef whose schema this change affects, if any.
    fn table_ref_with_schema_change(&self) -> Option<TableRef> {
        use Change::*;
        match self {
            CreateTable { table_ref, .. }
            | RenameTable { table_ref, .. }
            | UpdateTablePartitioning { table_ref, .. } => Some(*table_ref),
            UpdateTableColumn { column_ref, .. } | RemoveTableColumn { column_ref } => {
                Some(column_ref.table_ref)
            }
            AddTableColumn { column_refs, .. } => column_refs.first().map(|r| r.table_ref),
            CreateSchema { .. }
            | DeleteSchema { .. }
            | WriteTableDataFiles { .. }
            | WriteTableInlineData { .. }
            // NOTE: As opposed to `changes_schema` where we have to consider ALL items that
            //  affect caching of the catalog, we do not want to consider changes that do not
            //  affect the schema (i.e. how data is stored) of individual tables here.
            | DeleteTable { .. }
            | UpdateTableSortInfo { .. }
            | AddTableColumnTag { .. }
            | RemoveTableColumnTag { .. }
            | AddTableTag { .. }
            | RemoveTableTag { .. }
            | CreateView { .. }
            | DeleteView { .. }
            | AddViewColumnTag { .. }
            | RemoveViewColumnTag { .. }
            | CreateMacro { .. }
            | DeleteMacro { .. } => None,
        }
    }

    fn requires_table_stats(&self) -> bool {
        use Change::*;
        match self {
            WriteTableDataFiles { .. } | WriteTableInlineData { .. } | AddTableColumn { .. } => {
                true
            }
            CreateSchema { .. }
            | DeleteSchema { .. }
            | CreateTable { .. }
            | RenameTable { .. }
            | UpdateTablePartitioning { .. }
            | UpdateTableSortInfo { .. }
            | DeleteTable { .. }
            | AddTableTag { .. }
            | RemoveTableTag { .. }
            | CreateView { .. }
            | DeleteView { .. }
            | AddViewColumnTag { .. }
            | RemoveViewColumnTag { .. }
            | CreateMacro { .. }
            | DeleteMacro { .. }
            | UpdateTableColumn { .. }
            | RemoveTableColumn { .. }
            | AddTableColumnTag { .. }
            | RemoveTableColumnTag { .. } => false,
        }
    }
}

/* ------------------------------------ CHANGE DEDUPLICATION ----------------------------------- */

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum HashableChange {
    // --- SCHEMA CHANGES ---
    CreateSchema {
        schema_ref: SchemaRef,
    },
    DeleteSchema {
        schema_ref: SchemaRef,
    },
    // --- TABLE CHANGES ---
    CreateTable {
        table_ref: TableRef,
    },
    RenameTable {
        table_ref: TableRef,
    },
    UpdateTablePartitioning {
        table_ref: TableRef,
    },
    UpdateTableSortInfo {
        table_ref: TableRef,
    },
    DeleteTable {
        table_ref: TableRef,
    },
    AddTableTag {
        table_ref: TableRef,
        key: String,
    },
    RemoveTableTag {
        table_ref: TableRef,
        key: String,
    },
    // --- VIEW CHANGES ---
    CreateView {
        view_ref: ViewRef,
    },
    DeleteView {
        view_ref: ViewRef,
    },
    AddViewColumnTag {
        view_ref: ViewRef,
        column: String,
        key: String,
    },
    RemoveViewColumnTag {
        view_ref: ViewRef,
        column: String,
        key: String,
    },
    // --- MACRO CHANGES ---
    CreateMacro {
        macro_ref: MacroRef,
    },
    DeleteMacro {
        macro_ref: MacroRef,
    },
    // --- COLUMN CHANGES ---
    AddTableColumn {
        column_refs: Vec<ColumnRef>,
    },
    UpdateTableColumn {
        column_ref: ColumnRef,
    },
    RemoveTableColumn {
        column_ref: ColumnRef,
    },
    AddTableColumnTag {
        column_ref: ColumnRef,
        key: String,
    },
    RemoveTableColumnTag {
        column_ref: ColumnRef,
        key: String,
    },
    // --- DATA OPERATIONS ---
    WriteTableDataFiles {
        table_ref: TableRef,
        paths: Vec<io::DucklakePath>,
    },
    WriteTableInlineData {
        // Each write must be retained, even when its table and data match another write.
        index: usize,
    },
}

impl HashableChange {
    fn new(change: &Change, index: usize) -> Self {
        use HashableChange::*;
        match change {
            Change::CreateSchema { schema_ref, .. } => CreateSchema {
                schema_ref: *schema_ref,
            },
            Change::DeleteSchema { schema_ref } => DeleteSchema {
                schema_ref: *schema_ref,
            },
            Change::CreateTable { table_ref, .. } => CreateTable {
                table_ref: *table_ref,
            },
            Change::RenameTable { table_ref, .. } => RenameTable {
                table_ref: *table_ref,
            },
            Change::UpdateTablePartitioning { table_ref, .. } => UpdateTablePartitioning {
                table_ref: *table_ref,
            },
            Change::UpdateTableSortInfo { table_ref, .. } => UpdateTableSortInfo {
                table_ref: *table_ref,
            },
            Change::DeleteTable { table_ref, .. } => DeleteTable {
                table_ref: *table_ref,
            },
            Change::AddTableTag { table_ref, tag } => AddTableTag {
                table_ref: *table_ref,
                key: tag.key.clone(),
            },
            Change::RemoveTableTag { table_ref, key } => RemoveTableTag {
                table_ref: *table_ref,
                key: key.clone(),
            },
            Change::CreateView { view_ref, .. } => CreateView {
                view_ref: *view_ref,
            },
            Change::DeleteView { view_ref } => DeleteView {
                view_ref: *view_ref,
            },
            Change::AddViewColumnTag {
                view_ref,
                column,
                tag,
            } => AddViewColumnTag {
                view_ref: *view_ref,
                column: column.clone(),
                key: tag.key.clone(),
            },
            Change::RemoveViewColumnTag {
                view_ref,
                column,
                key,
            } => RemoveViewColumnTag {
                view_ref: *view_ref,
                column: column.clone(),
                key: key.clone(),
            },
            Change::CreateMacro { macro_ref, .. } => CreateMacro {
                macro_ref: *macro_ref,
            },
            Change::DeleteMacro { macro_ref, .. } => DeleteMacro {
                macro_ref: *macro_ref,
            },
            Change::AddTableColumn { column_refs, .. } => AddTableColumn {
                column_refs: column_refs.clone(),
            },
            Change::UpdateTableColumn { column_ref, .. } => UpdateTableColumn {
                column_ref: *column_ref,
            },
            Change::RemoveTableColumn { column_ref } => RemoveTableColumn {
                column_ref: *column_ref,
            },
            Change::AddTableColumnTag { column_ref, tag } => AddTableColumnTag {
                column_ref: *column_ref,
                key: tag.key.clone(),
            },
            Change::RemoveTableColumnTag { column_ref, key } => RemoveTableColumnTag {
                column_ref: *column_ref,
                key: key.clone(),
            },
            Change::WriteTableDataFiles {
                table_ref,
                data_files,
            } => WriteTableDataFiles {
                table_ref: *table_ref,
                paths: data_files.iter().map(|f| f.path.clone()).collect(),
            },
            Change::WriteTableInlineData { .. } => WriteTableInlineData { index },
        }
    }
}

/* --------------------------------------------------------------------------------------------- */
/*                                             TESTS                                             */
/* --------------------------------------------------------------------------------------------- */

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::Tag;

    fn make_rename(table: usize, name: &str) -> Change {
        Change::RenameTable {
            table_ref: TableRef::mock(table),
            name: name.parse().unwrap(),
        }
    }

    fn make_add_tag(table: usize, key: &str, value: &str) -> Change {
        Change::AddTableTag {
            table_ref: TableRef::mock(table),
            tag: Tag {
                key: key.to_string(),
                value: value.to_string(),
            },
        }
    }

    fn make_create_view(view: usize, name: &str) -> Change {
        Change::CreateView {
            schema_ref: SchemaRef::mock(0),
            view_ref: ViewRef::mock(view),
            name: name.parse().unwrap(),
            sql: "SELECT 1".to_string(),
            dialect: "duckdb".to_string(),
            column_aliases: None,
            tags: Default::default(),
        }
    }

    fn make_delete_view(view: usize) -> Change {
        Change::DeleteView {
            view_ref: ViewRef::mock(view),
        }
    }

    fn make_create_macro(macro_id: usize, name: &str) -> Change {
        Change::CreateMacro {
            schema_ref: SchemaRef::mock(0),
            macro_ref: MacroRef::mock(macro_id),
            name: name.parse().unwrap(),
            macro_type: crate::MacroType::Scalar,
            implementations: vec![crate::MacroImplementation::new("42", vec![])],
        }
    }

    fn make_delete_macro(macro_id: usize) -> Change {
        Change::DeleteMacro {
            macro_ref: MacroRef::mock(macro_id),
            macro_type: crate::MacroType::Scalar,
        }
    }

    fn changes_of(set: &ChangeSet) -> &[Change] {
        &set.changes
    }

    #[test]
    fn test_change_set_cancels_create_and_delete_view() {
        // Creating and deleting the same view within a transaction cancels both changes.
        let changes = vec![make_create_view(1, "main.v"), make_delete_view(1)];
        let set = ChangeSet::new(changes);
        assert!(changes_of(&set).is_empty());
    }

    #[test]
    fn test_change_set_retains_create_view() {
        let set = ChangeSet::new(vec![make_create_view(1, "main.v")]);
        assert_eq!(changes_of(&set).len(), 1);
    }

    #[test]
    fn test_change_set_cancels_create_and_delete_macro() {
        let changes = vec![make_create_macro(1, "main.m"), make_delete_macro(1)];
        let set = ChangeSet::new(changes);
        assert!(changes_of(&set).is_empty());
    }

    #[test]
    fn test_change_set_preserves_order_without_duplicates() {
        let changes = vec![
            make_rename(1, "a.foo"),
            make_rename(2, "b.bar"),
            make_add_tag(1, "k", "v"),
        ];
        let set = ChangeSet::new(changes);
        assert_eq!(changes_of(&set).len(), 3);
    }

    #[test]
    fn test_change_set_dedups_keeping_last_rename() {
        // Two renames of the same table collapse to the last one
        let changes = vec![
            make_rename(1, "a.first"),
            make_add_tag(2, "k", "v"),
            make_rename(1, "a.last"),
        ];
        let set = ChangeSet::new(changes);
        let result = changes_of(&set);
        assert_eq!(result.len(), 2);
        // The unique rename must keep the LAST name
        match &result[1] {
            Change::RenameTable { name, .. } => assert_eq!(name.to_string(), "\"a\".\"last\""),
            _ => panic!("expected RenameTable last"),
        }
        match &result[0] {
            Change::AddTableTag { .. } => {}
            _ => panic!("expected AddTableTag first"),
        }
    }

    #[test]
    fn test_change_set_dedups_tag_with_same_key() {
        // Adding the same tag key twice collapses to one; different keys do not
        let changes = vec![
            make_add_tag(1, "k", "v1"),
            make_add_tag(1, "k", "v2"),
            make_add_tag(1, "other", "x"),
        ];
        let set = ChangeSet::new(changes);
        let result = changes_of(&set);
        assert_eq!(result.len(), 2);
        // Last write wins for key "k"
        match &result[0] {
            Change::AddTableTag { tag, .. } => {
                assert_eq!(tag.key, "k");
                assert_eq!(tag.value, "v2");
            }
            _ => panic!("expected AddTableTag first"),
        }
    }

    #[test]
    fn test_change_set_does_not_dedup_different_tables() {
        let changes = vec![make_rename(1, "a.x"), make_rename(2, "b.y")];
        let set = ChangeSet::new(changes);
        assert_eq!(changes_of(&set).len(), 2);
    }

    #[test]
    fn test_changes_schema_true_for_schema_changes() {
        let set = ChangeSet::new(vec![make_rename(1, "a.x")]);
        assert!(set.changes_schema());
    }

    #[test]
    fn test_changes_schema_false_for_pure_data_writes() {
        let set = ChangeSet::new(vec![Change::WriteTableDataFiles {
            table_ref: TableRef::mock(1),
            data_files: vec![],
        }]);
        assert!(!set.changes_schema());
    }

    #[test]
    fn test_requires_table_stats_for_writes() {
        let set = ChangeSet::new(vec![Change::WriteTableDataFiles {
            table_ref: TableRef::mock(1),
            data_files: vec![],
        }]);
        assert!(set.requires_table_stats());
    }

    #[test]
    fn test_requires_table_stats_false_for_rename() {
        let set = ChangeSet::new(vec![make_rename(1, "a.x")]);
        assert!(!set.requires_table_stats());
    }

    #[test]
    fn test_retains_repeated_inline_writes() {
        // Arrange
        let write = Change::WriteTableInlineData {
            table_ref: TableRef::mock(1),
            data: vec![],
        };

        // Act
        let set = ChangeSet::new(vec![write.clone(), write]);

        // Assert
        assert_eq!(set.changes.len(), 2);
    }

    #[test]
    fn test_hashable_change_distinguishes_by_table_ref() {
        let a = HashableChange::new(&make_rename(1, "a.x"), 0);
        let b = HashableChange::new(&make_rename(2, "a.x"), 1);
        assert_ne!(a, b);
    }

    #[test]
    fn test_hashable_change_ignores_rename_name_difference() {
        // Two renames of the same table dedup regardless of the target name
        let a = HashableChange::new(&make_rename(1, "a.x"), 0);
        let b = HashableChange::new(&make_rename(1, "b.y"), 1);
        assert_eq!(a, b);
    }

    #[test]
    fn test_hashable_change_tag_distinguishes_keys() {
        let a = HashableChange::new(&make_add_tag(1, "k1", "v"), 0);
        let b = HashableChange::new(&make_add_tag(1, "k2", "v"), 1);
        assert_ne!(a, b);
    }
}
