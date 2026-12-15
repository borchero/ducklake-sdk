from __future__ import annotations

import warnings
from functools import cached_property
from typing import TYPE_CHECKING, Any, Literal, Unpack, cast, overload

from .macro import Macro, MacroImplementation, MacroParameter, MacroType
from .table import Table
from .transaction import Transaction
from .typedefs import (
    Column,
    DataType,
    GlobalMetadata,
    GlobalMetadataUpdate,
    MaintenanceResult,
    PartitionColumn,
    Partitioning,
    QualifiedName,
    Schema,
    SnapshotMetadata,
    SortColumn,
    SortInfo,
    TableMetadataUpdate,
    TableStatistics,
    _serialize_metadata_value,
)
from .view import View

if TYPE_CHECKING:
    import datetime as dt
    from collections.abc import Mapping, Sequence

    import duckdb
    import sqlalchemy as sa

    from ._native import PyDucklake, PyTable, PyView
    from ._storage import StorageOptionSet
    from .connect import ConnectionArgs


class Ducklake:
    """A connection to a DuckLake instance."""

    _pyducklake: PyDucklake
    _connection_args: ConnectionArgs
    _storage_options: StorageOptionSet

    @classmethod
    def _from_pyducklake(
        cls,
        pyducklake: PyDucklake,
        connection_args: ConnectionArgs,
        storage_options: StorageOptionSet,
    ) -> Ducklake:
        ducklake = cls.__new__(cls)
        ducklake._pyducklake = pyducklake
        ducklake._connection_args = connection_args
        ducklake._storage_options = storage_options
        return ducklake

    @cached_property
    def _duckdb_connection(self) -> duckdb.DuckDBPyConnection:
        return _make_duckdb_connection(
            self._connection_args,
            storage_options=self._storage_options,
            readonly=self._pyducklake.is_readonly(),
            time_zone=self.time_zone,
        )

    @property
    def time_zone(self) -> str:
        """The time zone used to represent timezone-aware timestamps when reading data."""
        return self._pyducklake.time_zone

    # ---------------------------------------- SNAPSHOTS ---------------------------------------- #

    def at(self, at: int | dt.datetime, /) -> Ducklake:
        """Time travel to a specific snapshot in the catalog.

        Args:
            at: The ID of the snapshot to time travel to, or a timestamp to find the latest
                snapshot before that timestamp.

        Returns:
            A new :class:`Ducklake` instance time traveled to the specified snapshot.
        """
        pyducklake = (
            self._pyducklake.at_snapshot_id(at)
            if isinstance(at, int)
            else self._pyducklake.at_snapshot_timestamp(at)
        )
        return Ducklake._from_pyducklake(pyducklake, self._connection_args, self._storage_options)

    def readonly(self) -> Ducklake:
        """Obtain a read-only view of this DuckLake.

        Unlike time travel (see :meth:`at`), the returned instance still follows the latest
        snapshot for reads; it only rejects write operations. Any attempt to make modifications
        raises an exception.

        Returns:
            A new :class:`Ducklake` instance that rejects all write operations.
        """
        return Ducklake._from_pyducklake(
            self._pyducklake.readonly(), self._connection_args, self._storage_options
        )

    def get_latest_snapshot(self) -> SnapshotMetadata:
        """Get metadata for the latest snapshot in the catalog.

        Returns:
            Metadata for the latest snapshot in the catalog.
        """
        return self._pyducklake.get_latest_snapshot()

    def list_snapshots(self) -> list[SnapshotMetadata]:
        """List metadata for all snapshots in the catalog.

        When time-traveling, this returns only the snapshot that was travelled to.

        Returns:
            A list of metadata for all snapshots in the catalog, ordered from newest to oldest.
        """
        return self._pyducklake.list_snapshots()

    # ------------------------------------------- SQL ------------------------------------------- #

    def execute_sql(self, query: str | sa.ClauseElement) -> None:
        """Execute a SQL statement against the DuckLake through DuckDB.

        Supports statements such as `DELETE`, `INSERT`, `UPDATE`, and `CREATE TABLE`.
        Query results are discarded. Read-only and time-traveled connections reject writes.

        Args:
            query: The SQL query to execute. This may either be a raw string or a `sqlalchemy`
                query. If a raw string is provided, it must use the DuckDB SQL dialect. If a
                `sqlalchemy` query is provided, :mod:`duckdb-engine` must be installed. To pass
                bound parameters, use a SQLAlchemy statement with values bound on the statement
                itself, for example with `sqlalchemy.text(...).bindparams(...)`.

        Note:
            This requires :mod:`duckdb` to be installed.
        """
        if isinstance(query, str):
            query_str = query
            query_params = None
        else:
            import duckdb_engine
            from sqlalchemy.sql.compiler import SQLCompiler

            compiler = query.compile(
                dialect=duckdb_engine.Dialect(paramstyle="qmark"),
                compile_kwargs={"render_postcompile": True},
            )
            query_str = compiler.string
            compiled_params = compiler.params
            query_params = (
                [compiled_params[name] for name in cast(SQLCompiler, compiler).positiontup or ()]
                if compiled_params
                else None
            )

        self._duckdb_connection.execute(query_str, query_params)

    # ------------------------------------------------------------------------------------------- #
    #                                          OPERATIONS                                         #
    # ------------------------------------------------------------------------------------------- #

    def transaction(
        self,
        *,
        author: str | None = None,
        message: str | None = None,
        extra_info: str | None = None,
    ) -> Transaction:
        """Start a new transaction against the catalog.

        Args:
            author: Optional author attached to the snapshot created on commit.
            message: Optional commit message attached to the snapshot.
            extra_info: Optional additional structured info attached to the snapshot.

        Returns:
            A new :class:`Transaction`. If used as a context manager, the transaction is
            automatically committed on successful exit.
        """
        pytransaction = self._pyducklake.transaction(author, message, extra_info)
        return Transaction._from_pytransaction(pytransaction, self._storage_options)

    def _transaction_for_migration(
        self,
        migration: str,
        batch: int,
        *,
        author: str | None = None,
        message: str | None = None,
        extra_info: str | None = None,
    ) -> Transaction:
        """Start a new transaction that records the provided migration as applied on commit."""
        pytransaction = self._pyducklake.transaction_for_migration(
            author, message, extra_info, migration, batch
        )
        return Transaction._from_pytransaction(pytransaction, self._storage_options)

    # ----------------------------------------- SCHEMAS ----------------------------------------- #

    def create_schema(
        self,
        name: str,
        *,
        data_path: str | None = None,
        if_exists: Literal["fail", "skip"] = "fail",
    ) -> None:
        """Create a new schema in the catalog.

        Args:
            name: The name of the new schema. A nested schema is created by providing the
                dot-separated path of its parent schema and its own name (e.g.
                "sales.europe"), requiring the parent schema to exist. Components which are
                not plain identifiers must be quoted (e.g. '"my.schema"' or '"my-schema"').
            data_path: Optional data path for the schema. If not provided, it defaults to the
                schema name for top-level schemas and to the schema's UUID for nested schemas.
            if_exists: The strategy to apply if a schema with the same name already exists.
                "fail" raises an :class:`~ducklake.exceptions.AlreadyExistsError`, while "skip"
                leaves the existing schema unchanged.
        """
        self._pyducklake.create_schema(name, data_path=data_path, if_exists=if_exists)

    def list_schemas(self) -> list[str]:
        """List all schema names in the catalog.

        Returns:
            A list of all schema names in the catalog. Nested schemas are given as dot-separated
            paths (e.g. "sales.europe").
        """
        return self._pyducklake.list_schemas()

    def delete_schema(
        self,
        name: str,
        *,
        cascade: bool = False,
        if_not_exists: Literal["fail", "skip"] = "fail",
    ) -> None:
        """Delete an existing schema from the catalog.

        Args:
            name: The name of the schema to delete.
            cascade: Whether to also delete all tables, views, macros, and nested schemas in
                the schema.
            if_not_exists: The strategy to apply if the schema does not exist.
                "fail" raises a :class:`~ducklake.exceptions.NotFoundError`, while "skip"
                leaves the catalog unchanged.

        Raises:
            NotFoundError: If the schema does not exist and `if_not_exists` is "fail".
            ValueError: If the schema is not empty and `cascade` is `False`.
        """
        self._pyducklake.delete_schema(name, cascade, if_not_exists)

    # ------------------------------------------ TABLES ----------------------------------------- #

    def create_table(
        self,
        name: str | tuple[str, str] | QualifiedName,
        schema: Schema | Sequence[Column] | Mapping[str, DataType],
        *,
        partition_by: (
            Partitioning | Sequence[PartitionColumn] | Sequence[str] | PartitionColumn | str | None
        ) = None,
        sort_by: SortInfo | Sequence[SortColumn | str] | SortColumn | str | None = None,
        data_path: str | None = None,
        tags: Mapping[str, str] | None = None,
        if_exists: Literal["fail", "skip"] = "fail",
    ) -> Table:
        """Create a new table in the catalog.

        Args:
            name: The fully qualified name of the new table.
            schema: The schema of the new table.
            partition_by: Optional partitioning for the table.
            sort_by: Optional sort configuration for the table.
            data_path: Optional data path for the table.
            tags: Optional tags to attach to the table.
            if_exists: The strategy to apply if a table with the same name already exists.
                "fail" raises an :class:`~ducklake.exceptions.AlreadyExistsError`, while "skip"
                returns the existing table unchanged.

        Returns:
            The newly created :class:`Table`.
        """
        schema_cls = schema if isinstance(schema, Schema) else Schema(schema)
        partition_cls = (
            partition_by
            if isinstance(partition_by, Partitioning)
            else (Partitioning(partition_by) if partition_by is not None else None)
        )
        sort_cls = (
            sort_by
            if isinstance(sort_by, SortInfo)
            else (SortInfo(sort_by) if sort_by is not None else None)
        )
        pytable = self._pyducklake.create_table(
            name,
            schema_cls.columns,
            partition=(
                [(c.name, c.transform, c.num_buckets) for c in partition_cls.columns]
                if partition_cls
                else None
            ),
            sort_info=(
                [(c.expression, c.dialect, c.direction, c.null_order) for c in sort_cls.columns]
                if sort_cls
                else None
            ),
            data_path=data_path,
            tags=dict(tags) if tags is not None else None,
            if_exists=if_exists,
        )
        return self._wrap_table(pytable)

    def delete_table(
        self,
        name: str | tuple[str, str] | QualifiedName,
        *,
        if_not_exists: Literal["fail", "skip"] = "fail",
    ) -> None:
        """Delete an existing table from the catalog.

        Args:
            name: The name of the table to delete. If a string is provided, the schema is
                optional and defaults to "main".
            if_not_exists: The strategy to apply if the table (or its schema) does not exist.
                "fail" raises a :class:`~ducklake.exceptions.NotFoundError`, while "skip"
                leaves the catalog unchanged.

        Raises:
            NotFoundError: If the table does not exist and `if_not_exists` is "fail".
        """
        self._pyducklake.delete_table(name, if_not_exists)

    def table(self, name: str | tuple[str, str] | QualifiedName) -> Table:
        """Read a table from the catalog.

        Args:
            name: The name of the table. This can either be a string or a QualifiedName tuple. If
                a string is provided, it is parsed just like DuckDB parses table names: it must
                be of the format `<schema>.<table>` where the schema is optional and defaults to
                "main". If either the schema or table name contains special characters, both must
                be quoted using double quotes.

        Returns:
            The Table object.

        Raises:
            NotFoundError: If the table does not exist.

        Note:
            The table is resolved against the latest snapshot. For a time-traveled DuckLake, it is
            resolved against the pinned historical snapshot instead.
        """
        pytable = self._pyducklake.table(name)
        return self._wrap_table(pytable)

    def has_table(self, name: str | tuple[str, str] | QualifiedName) -> bool:
        """Check whether a table exists in the catalog.

        Args:
            name: The name of the table. This can either be a string or a QualifiedName tuple. If
                a string is provided, it is parsed just like DuckDB parses table names: it must
                be of the format `<schema>.<table>` where the schema is optional and defaults to
                "main". If either the schema or table name contains special characters, both must
                be quoted using double quotes.

        Returns:
            Whether a table with the given name exists.
        """
        return self._pyducklake.has_table(name)

    @overload
    def list_tables(
        self, schema: str | None = None, *, statistics: Literal[False] = False
    ) -> list[Table]: ...

    @overload
    def list_tables(
        self, schema: str | None = None, *, statistics: Literal[True]
    ) -> list[tuple[Table, TableStatistics]]: ...

    @overload
    def list_tables(
        self, schema: str | None = None, *, statistics: bool
    ) -> list[Table] | list[tuple[Table, TableStatistics]]: ...

    def list_tables(
        self, schema: str | None = None, *, statistics: bool = False
    ) -> list[Table] | list[tuple[Table, TableStatistics]]:
        """List all tables in the catalog.

        Args:
            schema: Optional schema name to filter tables by. If None, returns all tables
                across all schemas.
            statistics: If True, include aggregate storage statistics. This is much more efficient
                than computing them manually by scanning all data files.


        Returns:
            Table handles by default, or pairs of table handles and :class:`TableStatistics`
            when `statistics=True`.
        """
        if statistics:
            return [
                (self._wrap_table(table), stats)
                for table, stats in self._pyducklake.list_tables_with_statistics(schema)
            ]
        pytables = self._pyducklake.list_tables(schema)
        return [self._wrap_table(pytable) for pytable in pytables]

    def _wrap_table(self, pytable: PyTable) -> Table:
        return Table._from_pytable(
            pytable, lambda: self._duckdb_connection, self._storage_options, self.time_zone
        )

    # ------------------------------------------ VIEWS ------------------------------------------ #

    def create_view(
        self,
        name: str | tuple[str, str] | QualifiedName,
        sql: str,
        *,
        column_aliases: Sequence[str] | None = None,
        tags: Mapping[str, str] | None = None,
        column_tags: Mapping[str, Mapping[str, str]] | None = None,
        if_exists: Literal["fail", "skip"] = "fail",
    ) -> View:
        """Create a new view in the catalog.

        Args:
            name: The fully qualified name of the new view.
            sql: The SQL `SELECT` query defining the view. This must be a single `SELECT`
                query; do not provide a `CREATE VIEW` statement.
            column_aliases: Optional explicit names for the view's output columns.
            tags: Optional tags to attach to the view.
            column_tags: Optional tags to attach to the view's columns, indexed by column name.
                Column names are case-insensitive and are not validated against the view's
                query.
            if_exists: The strategy to apply if a view with the same name already exists.
                "fail" raises an :class:`~ducklake.exceptions.AlreadyExistsError`, while "skip"
                returns the existing view unchanged.

        Returns:
            The newly created :class:`View`.

        Raises:
            ValueError: If the provided SQL is not a single `SELECT` query.
        """
        pyview = self._pyducklake.create_view(
            name,
            sql,
            list(column_aliases) if column_aliases is not None else None,
            dict(tags) if tags is not None else None,
            (
                {column: dict(tags) for column, tags in column_tags.items()}
                if column_tags is not None
                else None
            ),
            if_exists,
        )
        return self._wrap_view(pyview)

    def delete_view(
        self,
        name: str | tuple[str, str] | QualifiedName,
        *,
        if_not_exists: Literal["fail", "skip"] = "fail",
    ) -> None:
        """Delete an existing view from the catalog.

        Args:
            name: The name of the view to delete. If a string is provided, the schema is
                optional and defaults to "main".
            if_not_exists: The strategy to apply if the view (or its schema) does not exist.
                "fail" raises a :class:`~ducklake.exceptions.NotFoundError`, while "skip"
                leaves the catalog unchanged.

        Raises:
            NotFoundError: If the view does not exist and `if_not_exists` is "fail".
        """
        self._pyducklake.delete_view(name, if_not_exists)

    def get_view(self, name: str | tuple[str, str] | QualifiedName) -> View:
        """Read a view from the catalog.

        Args:
            name: The name of the view. This can either be a string or a QualifiedName tuple. If
                a string is provided, it is parsed just like DuckDB parses table names: it must
                be of the format `<schema>.<view>` where the schema is optional and defaults to
                "main".

        Returns:
            The View object.

        Raises:
            NotFoundError: If the view does not exist.
        """
        return self._wrap_view(self._pyducklake.view(name))

    def list_views(self, schema: str | None = None) -> list[View]:
        """List all views in the catalog.

        Args:
            schema: Optional schema name to filter views by. If None, returns all views
                across all schemas.

        Returns:
            A list of all View objects in the catalog, optionally filtered by schema.
        """
        return [self._wrap_view(pyview) for pyview in self._pyducklake.list_views(schema)]

    def _wrap_view(self, pyview: PyView) -> View:
        return View._from_pyview(
            pyview,
            self,
            lambda: self._duckdb_connection,
            self._storage_options,
            self.time_zone,
        )

    def copy_tables(
        self,
        tables: list[Table] | dict[str | tuple[str, str], Table],
        target: Ducklake,
    ) -> list[Table]:
        """Copy tables from this DuckLake into a target DuckLake.

        Each copied table receives newly copied data files and becomes their owner. The whole batch
        is committed as a single snapshot, so it either fully succeeds or leaves the catalog
        unchanged. File copies precede the catalog commit, so a failed copy or commit may leave
        copied files for orphan cleanup.

        Args:
            tables: The tables to copy. A list retains each table's existing name; a dictionary
                maps new target names to source tables. All tables must belong to this DuckLake,
                and no target table may already exist.
            target: The DuckLake to copy the tables into.

        Returns:
            The newly created tables, in the same order as `tables`.
        """
        transfers: list[tuple[str | tuple[str, str] | None, PyTable]] = (
            [(name, table._pytable) for name, table in tables.items()]
            if isinstance(tables, dict)
            else [(None, table._pytable) for table in tables]
        )
        pytables = self._pyducklake.copy_tables(transfers, target._pyducklake)
        return [target._wrap_table(pytable) for pytable in pytables]

    def move_tables(
        self,
        tables: list[Table] | dict[str | tuple[str, str], Table],
        target: Ducklake,
    ) -> list[Table]:
        """Move tables from this DuckLake into a target DuckLake.

        The target stores absolute file paths and takes ownership of the files. The source
        tables are dropped without scheduling those files for maintenance deletion. The target
        creation is atomic; the source drop is committed separately once the target commit succeeds.

        Args:
            tables: The tables to move. A list retains each table's existing name; a dictionary
                maps new target names to source tables. All tables must belong to this DuckLake,
                and no target table may already exist.
            target: The DuckLake to move the tables into.

        Returns:
            The newly created tables, in the same order as `tables`.
        """
        transfers: list[tuple[str | tuple[str, str] | None, PyTable]] = (
            [(name, table._pytable) for name, table in tables.items()]
            if isinstance(tables, dict)
            else [(None, table._pytable) for table in tables]
        )
        pytables = self._pyducklake.move_tables(transfers, target._pyducklake)
        return [target._wrap_table(pytable) for pytable in pytables]

    # ------------------------------------------ MACROS ----------------------------------------- #

    def create_macro(
        self,
        name: str | tuple[str, str] | QualifiedName,
        sql: str | Sequence[MacroImplementation],
        parameters: Sequence[str | MacroParameter] = (),
        *,
        macro_type: MacroType = "scalar",
        if_exists: Literal["fail", "skip"] = "fail",
    ) -> Macro:
        """Create a scalar or table macro in the catalog.

        Args:
            name: The fully qualified name of the new macro.
            sql: A SQL expression/query, or a sequence of implementations for an overloaded macro.
            parameters: Parameters for the convenient single-implementation form. Pass
                :class:`MacroParameter` values for typed or default parameters.
            macro_type: Whether the macro returns a scalar value or a table.
            if_exists: The strategy to apply if a macro with the same name already exists.
                "fail" raises an error, while "skip" leaves the catalog unchanged.

        Returns:
            The newly created :class:`Macro`.
        """
        if isinstance(sql, str):
            implementations = [MacroImplementation(sql, parameters)]
        else:
            if parameters:
                raise ValueError(
                    "parameters must be specified on each implementation for overloaded macros"
                )
            implementations = list(sql)
        native_implementations = [
            (
                implementation.dialect,
                implementation.sql,
                [
                    (
                        parameter.name,
                        parameter.data_type,
                        parameter.default_value,
                        parameter.default_value_type,
                    )
                    for parameter in implementation.parameters
                ],
            )
            for implementation in implementations
        ]
        pymacro = self._pyducklake.create_macro(
            name,
            macro_type,
            native_implementations,
            if_exists,
        )
        return Macro._from_pymacro(pymacro)

    def delete_macro(
        self,
        name: str | tuple[str, str] | QualifiedName,
        *,
        macro_type: MacroType = "scalar",
        if_not_exists: Literal["fail", "skip"] = "fail",
    ) -> None:
        """Delete an existing macro from the catalog.

        Args:
            name: The name of the macro to delete. The schema defaults to "main".
            macro_type: Which macro namespace to delete from: "scalar" or "table".
            if_not_exists: The strategy to apply if the macro or its schema does not exist.
                "fail" raises a :class:`~ducklake.exceptions.NotFoundError`, while "skip"
                leaves the catalog unchanged.

        Raises:
            NotFoundError: If the macro does not exist and `if_not_exists` is "fail".
        """
        self._pyducklake.delete_macro(name, macro_type, if_not_exists)

    def get_macro(
        self,
        name: str | tuple[str, str] | QualifiedName,
        *,
        macro_type: MacroType = "scalar",
    ) -> Macro:
        """Read a scalar or table macro from the catalog.

        Args:
            name: The fully qualified macro name.
            macro_type: Which macro namespace to read. Scalar and table macros may share a name.
        """
        return Macro._from_pymacro(self._pyducklake.macro_(name, macro_type))

    def list_macros(self, schema: str | None = None) -> list[Macro]:
        """List macros in the catalog, optionally restricted to a schema."""
        return [Macro._from_pymacro(macro) for macro in self._pyducklake.list_macros(schema)]

    # ----------------------------------------- METADATA ---------------------------------------- #

    @property
    def metadata(self) -> GlobalMetadata:
        """The metadata associated with the catalog."""
        return self._pyducklake.metadata()

    @overload
    def set_metadata(  # ty: ignore[invalid-overload]
        self, *, schema: str | None = None, **options: Unpack[TableMetadataUpdate]
    ) -> None: ...

    @overload
    def set_metadata(  # ty: ignore[invalid-overload]
        self, **options: Unpack[GlobalMetadataUpdate]
    ) -> None: ...

    def set_metadata(
        self,
        *,
        schema: str | None = None,
        **options: bool | int | float | str | None,
    ) -> None:
        """Set one or more metadata options at the global or schema scope.

        Args:
            schema: Optional schema name to scope the table-level options to. If not provided,
                the options are set globally. Only valid for keys in
                :class:`TableMetadataUpdate`.
            options: Metadata options to set. When passing `None`, the option is removed from the
                metadata, i.e., it is reverted to its default.

        Raises:
            ValueError: If a key is read-only and cannot be set.

        See Also:
            :meth:`Table.set_metadata` for setting metadata options at the table scope.
        """
        for key, value in options.items():
            self._pyducklake.set_metadata(key, _serialize_metadata_value(value), schema)

    # ------------------------------------------------------------------------------------------- #
    #                                         MAINTENANCE                                         #
    # ------------------------------------------------------------------------------------------- #

    def checkpoint(self) -> None:
        """Run all recommended maintenance operations on the catalog.

        Executes the DuckDB `CHECKPOINT` statement which flushes inlined data, expires
        snapshots, merges adjacent files, rewrites files with deletes and cleans up orphaned
        files. The behavior is configured via the `rewrite_delete_threshold`,
        `delete_older_than`, `expire_older_than` and `auto_compact` metadata options.

        Note:
            This requires :mod:`duckdb` to be installed.
        """
        self._duckdb_connection.execute("CHECKPOINT;")

    # ------------------------------------- EXPIRE SNAPSHOTS ------------------------------------ #

    @overload
    def expire_snapshots(self, *, dry_run: bool = False) -> list[SnapshotMetadata]: ...

    @overload
    def expire_snapshots(
        self, *, versions: Sequence[int], dry_run: bool = False
    ) -> list[SnapshotMetadata]: ...

    @overload
    def expire_snapshots(
        self, *, older_than: dt.datetime, dry_run: bool = False
    ) -> list[SnapshotMetadata]: ...

    def expire_snapshots(
        self,
        *,
        versions: Sequence[int] | None = None,
        older_than: dt.datetime | None = None,
        dry_run: bool = False,
    ) -> list[SnapshotMetadata]:
        """Expire snapshots in the catalog so the data they reference can be cleaned up.

        This does not immediately delete the underlying files; call :meth:`cleanup_old_files`
        afterwards (or use :meth:`checkpoint`).

        The latest snapshot is always retained. If neither `versions` nor `older_than` is
        provided, snapshots are expired according to the `"expire_older_than"` metadata option.
        If that option is not set, no snapshots are expired.

        Args:
            versions: A list of snapshot IDs to expire. Versions that do not exist or refer to the
                latest snapshot are silently ignored.
            older_than: If provided, expire all snapshots created before this timestamp.
            dry_run: If `True`, no snapshots are actually expired and the returned snapshots
                merely indicate what would be expired.

        Returns:
            The snapshots that were expired, or would be expired when `dry_run` is `True`.
        """
        return self._pyducklake.expire_snapshots(
            list(versions) if versions is not None else None,
            older_than,
            dry_run,
        )

    # ------------------------------------ CLEANUP OLD FILES ------------------------------------ #

    @overload
    def cleanup_old_files(self, *, dry_run: bool = False) -> list[str]: ...

    @overload
    def cleanup_old_files(self, *, cleanup_all: bool, dry_run: bool = False) -> list[str]: ...

    @overload
    def cleanup_old_files(
        self, *, older_than: dt.datetime, dry_run: bool = False
    ) -> list[str]: ...

    def cleanup_old_files(
        self,
        *,
        cleanup_all: bool = False,
        older_than: dt.datetime | None = None,
        dry_run: bool = False,
    ) -> list[str]:
        """Delete files that have been scheduled for deletion.

        Files are only scheduled for deletion when the snapshots referencing them are expired
        (see :meth:`expire_snapshots`).

        If neither `cleanup_all` nor `older_than` is provided, files are deleted according to the
        `"delete_older_than"` metadata option (which defaults to two days). The reason for this
        "grace period" is to prevent deleting files that are being used by active queries.

        Args:
            cleanup_all: If `True`, delete all files scheduled for deletion regardless of age.
            older_than: If provided, only delete files scheduled for deletion before this
                timestamp.
            dry_run: If `True`, no files are actually deleted and the returned paths merely
                indicate what would be deleted.

        Returns:
            The paths that were deleted, or would be deleted when `dry_run` is `True`.
        """
        return self._pyducklake.cleanup_old_files(cleanup_all, older_than, dry_run)

    # ---------------------------------- DELETE ORPHANED FILES ---------------------------------- #

    @overload
    def delete_orphaned_files(self, *, dry_run: bool = False) -> list[str]: ...

    @overload
    def delete_orphaned_files(self, *, cleanup_all: bool, dry_run: bool = False) -> list[str]: ...

    @overload
    def delete_orphaned_files(
        self, *, older_than: dt.datetime, dry_run: bool = False
    ) -> list[str]: ...

    def delete_orphaned_files(
        self,
        *,
        cleanup_all: bool = False,
        older_than: dt.datetime | None = None,
        dry_run: bool = False,
    ) -> list[str]:
        """Delete files in the data directory that are not tracked in the catalog database.

        This is useful for cleaning up files that were written but never registered (e.g. due to a
        crashed writer).

        If neither `cleanup_all` nor `older_than` is provided, files are deleted according to the
        `"delete_older_than"` metadata option (which defaults to two days). The reason for this
        "grace period" is to prevent deleting files that are currently being written.

        Args:
            cleanup_all: If `True`, delete all orphaned files regardless of age.
            older_than: If provided, only delete orphaned files last modified before this
                timestamp.
            dry_run: If `True`, no files are actually deleted.

        Returns:
            The paths that were deleted, or would be deleted when `dry_run` is `True`.
        """
        return self._pyducklake.delete_orphaned_files(cleanup_all, older_than, dry_run)

    # ------------------------------------------ OTHER ------------------------------------------ #

    def merge_adjacent_files(
        self,
        *,
        max_compacted_files: int | None = None,
        min_file_size: int | None = None,
        max_file_size: int | None = None,
    ) -> list[MaintenanceResult]:
        """Merge small adjacent data files into larger ones across the catalog.

        Dispatches to `ducklake_merge_adjacent_files`. Only tables with `auto_compact`
        enabled are considered.

        Args:
            max_compacted_files: Maximum number of compaction operations produced in a single
                call (per table).
            min_file_size: Excludes files smaller than this many bytes from compaction.
            max_file_size: Excludes files at or larger than this many bytes from compaction.
                Defaults to the `target_file_size` table option.

        Returns:
            A row for each output file created by the operation.

        Note:
            This requires :mod:`duckdb` to be installed.
        """
        from .duckdb.utils import (
            build_named_query_params,
            fetch_result_dicts,
            parse_maintenance_result,
        )

        params, args = build_named_query_params(
            max_compacted_files=max_compacted_files,
            min_file_size=min_file_size,
            max_file_size=max_file_size,
        )
        return parse_maintenance_result(
            fetch_result_dicts(
                self._duckdb_connection,
                f"CALL ducklake_merge_adjacent_files('my_ducklake'{params});",
                args,
            )
        )

    def rewrite_data_files(
        self, *, delete_threshold: float | None = None
    ) -> list[MaintenanceResult]:
        """Rewrite data files with a high fraction of deleted rows across the catalog.

        Dispatches to `ducklake_rewrite_data_files`. Files containing more deletes than
        `delete_threshold` are rewritten without the deleted rows.

        Args:
            delete_threshold: Minimum fraction (0-1) of deleted rows required to trigger a
                rewrite. Defaults to the `rewrite_delete_threshold` metadata option (0.95).

        Returns:
            A row for each output file created by the operation.

        Note:
            This requires :mod:`duckdb` to be installed.
        """
        from .duckdb.utils import (
            build_named_query_params,
            fetch_result_dicts,
            parse_maintenance_result,
        )

        params, args = build_named_query_params(delete_threshold=delete_threshold)
        return parse_maintenance_result(
            fetch_result_dicts(
                self._duckdb_connection,
                f"CALL ducklake_rewrite_data_files('my_ducklake'{params});",
                args,
            )
        )

    # ------------------------------------------------------------------------------------------- #
    #                                          DISCONNECT                                         #
    # ------------------------------------------------------------------------------------------- #

    def delete(self) -> None:
        """Permanently delete this DuckLake's data and catalog contents.

        Recursively deletes files under the data path and drops every table in the metadata
        catalog, including tables not managed by DuckLake. The catalog database itself is
        retained. Local storage follows symlinks and may leave empty directories behind.
        Schema and table paths outside the root data path are not traversed; their files remain.

        Raises:
            ReadonlyDucklakeError: If this connection is read-only or pinned to a snapshot.
        """
        self._pyducklake.delete()
        self.disconnect()

    def disconnect(self) -> None:
        """Disconnect from the catalog database, gracefully closing all underlying connections.

        After calling this method, all subsequent operations on this :class:`Ducklake` instance
        (or any :class:`Table` / :class:`Transaction` derived from it) will fail.

        This is normally not required because connections are released when the instance is garbage
        collected, but it is useful when you need to ensure that all connections are released
        deterministically (e.g. before dropping the catalog database).
        """
        # Close the DuckDB connection first if it has been created. The DuckDB DuckLake extension
        # keeps its own connection to the catalog database alive which would otherwise prevent
        # the catalog database from being dropped.
        if "_duckdb_connection" in self.__dict__:
            self._duckdb_connection.close()
            del self.__dict__["_duckdb_connection"]
        self._pyducklake.disconnect()

    # ------------------------------------------------------------------------------------------- #
    #                                            DUNDER                                           #
    # ------------------------------------------------------------------------------------------- #

    def __repr__(self) -> str:
        return f'Ducklake(url="{str(self._connection_args)}")'

    def __enter__(self) -> Ducklake:
        return self

    def __exit__(self, *args: Any) -> None:  # noqa: ANN401
        self.disconnect()


# -------------------------------------------- UTILS -------------------------------------------- #


def _make_duckdb_connection(
    args: ConnectionArgs,
    *,
    data_path: str | None = None,
    storage_options: StorageOptionSet | None = None,
    readonly: bool = False,
    time_zone: str = "UTC",
    attach_options: Sequence[str] = (),
) -> duckdb.DuckDBPyConnection:
    import duckdb

    con = duckdb.connect(config={"TimeZone": time_zone})
    con.execute("INSTALL ducklake;")

    # Build options based on parameters
    options = []
    if data_path is not None:
        if not data_path.endswith("/"):
            data_path += "/"
        options.append(f"DATA_PATH '{data_path}'")
    if readonly:
        options.append("READ_ONLY")
    options.extend(attach_options)
    init_options = f"({', '.join(options)})" if options else ""

    # Attach based on the URL
    match args.dialect:
        case "postgresql":
            options = []
            if args.database is not None:
                options.append(f"dbname={args.database}")
            if args.username is not None:
                options.append(f"user={args.username}")
            if args.password is not None:
                options.append(f"password={args.password}")
            if args.host is not None:
                options.append(f"host={args.host}")
            if args.port is not None:
                options.append(f"port={args.port}")

            con.execute("INSTALL postgres;")
            con.execute(
                f"ATTACH 'ducklake:postgres:{' '.join(options)}' AS my_ducklake {init_options};"
            )
        case "sqlite":
            con.execute("INSTALL sqlite;")
            con.execute(f"ATTACH 'ducklake:sqlite:{args.database}' AS my_ducklake {init_options};")
        case "mysql":
            warnings.warn(
                "Using the DuckDB DuckLake extension with MySQL is currently not recommended. See also: https://ducklake.select/docs/stable/duckdb/usage/choosing_a_catalog_database#mysql.",
                category=UserWarning,
            )
            options = []
            if args.database is not None:
                options.append(f"database={args.database}")
            if args.username is not None:
                options.append(f"user={args.username}")
            if args.password is not None:
                options.append(f"password={args.password}")
            if args.host is not None:
                options.append(f"host={args.host}")
            if args.port is not None:
                options.append(f"port={args.port}")

            con.execute("INSTALL mysql;")
            con.execute(
                f"ATTACH 'ducklake:mysql:{' '.join(options)}' AS my_ducklake {init_options};"
            )

    # Apply storage options
    if storage_options:
        storage_options.apply_to_duckdb_connection(con)

    con.execute("USE my_ducklake;")
    return con
