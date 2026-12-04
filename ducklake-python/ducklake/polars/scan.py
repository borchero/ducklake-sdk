from __future__ import annotations

import base64
import tempfile
from bisect import bisect_left, bisect_right
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, cast
from uuid import UUID

import polars as pl
import polars.datatypes as pld
import polars.exceptions as plexc
import polars.selectors as cs
from polars.lazyframe.resolver import LazyFrameResolver, ResolvedLazyFrameProps

from ducklake import typedefs
from ducklake.table import Table
from ducklake.view import View

if TYPE_CHECKING:
    from polars.lazyframe.resolver import FilterExpr

    from ducklake.typedefs import Column, NameMapping, ScanDataFile, ScanResult, Schema

DROP_COLUMN_PREFIX = "__ducklake_drop__"

# ------------------------------------------ PUBLIC API ----------------------------------------- #


def scan_ducklake(
    table: Table, *, include_file_paths: str | None = None, time_zone: str | None = None
) -> pl.LazyFrame:
    return DuckLakeScanResolver(
        table=table,
        include_file_paths=include_file_paths,
        time_zone=table._time_zone if time_zone is None else time_zone,
    ).lazy()


def read_ducklake(
    table: Table, *, include_file_paths: str | None = None, time_zone: str | None = None
) -> pl.DataFrame:
    return scan_ducklake(
        table, include_file_paths=include_file_paths, time_zone=time_zone
    ).collect(optimizations=pl.QueryOptFlags._eager())


# ---------------------------------------- SCAN RESOLVER ---------------------------------------- #


@dataclass(kw_only=True)
class DuckLakeScanResolver(LazyFrameResolver):
    table: Table
    include_file_paths: str | None
    time_zone: str
    _schema: Schema | None = field(default=None, init=False, repr=False)

    def schema(self) -> pl.Schema:
        # Cache the schema upon access
        if self._schema is None:
            self._schema = self.table.schema

        # Translate to polars schema
        schema = pl.Schema(
            {
                name: _convert_datetime_time_zone(dtype, self.time_zone)
                for name, dtype in pl.Schema(self._schema).items()
            }
        )
        if self.include_file_paths is not None:
            if self.include_file_paths in schema:
                raise plexc.DuplicateError(
                    f"File path column {self.include_file_paths!r} already exists in the table"
                )
            schema[self.include_file_paths] = pl.String
        return schema

    def resolve_lazyframe(
        self,
        *,
        projection: list[str] | None,
        limit: int | None,
        filters: list[FilterExpr],
        filter_columns: list[str],
        filter_drop_columns_idx: int | None,
        existing_resolved_version_key: str | None,
    ) -> tuple[pl.LazyFrame, ResolvedLazyFrameProps]:
        # Scan and ensure that the schema has not been changed. This reads from the catalog
        # database.
        scan_result = self.table.scan()
        schema = self.table.schema
        if self._schema is not None and schema != self._schema:
            raise plexc.SchemaError(
                "DuckLake table schema changed after the scan was planned; create a new scan"
            )

        # Translate the metadata into parquet scans.
        result = _scan_ducklake(
            self.table,
            scan_result,
            schema,
            include_file_paths=self.include_file_paths,
            time_zone=self.time_zone,
        )
        # NOTE: `version_key=""` disables caching on re-evaluation
        return result, ResolvedLazyFrameProps(version_key="")


def _scan_ducklake(
    table: Table,
    scan_result: ScanResult,
    schema: Schema,
    *,
    include_file_paths: str | None,
    time_zone: str,
) -> pl.LazyFrame:
    frames: list[pl.LazyFrame] = []
    # Unencrypted files that share a name mapping can be scanned together; encrypted files
    # have individual keys.
    unencrypted_files: defaultdict[int | None, list[ScanDataFile]] = defaultdict(list)
    for file in scan_result.data_files:
        if file.encryption_key is not None:
            lf = _scan_encrypted_file(table, file, schema, include_file_paths=include_file_paths)
            frames.append(lf)
        else:
            unencrypted_files[file.mapping_id].append(file)
    for files in unencrypted_files.values():
        lf = _scan_unencrypted_files(table, files, schema, include_file_paths=include_file_paths)
        frames.append(lf)

    for inline_data in scan_result.inline_data:
        frames.append(_scan_inline_data(inline_data, include_file_paths=include_file_paths))

    if frames:
        result = pl.concat(frames)
    else:
        result = pl.LazyFrame(schema=pl.Schema(schema))
        if include_file_paths is not None:
            result = result.with_columns(pl.lit(None, dtype=pl.String).alias(include_file_paths))

    return result.with_columns(
        pl.col(name).cast(_convert_datetime_time_zone(dtype, time_zone))
        for name, dtype in pl.Schema(schema).items()
    )


def _scan_encrypted_file(
    table: Table,
    data_file: ScanDataFile,
    schema: Schema,
    *,
    include_file_paths: str | None,
) -> pl.LazyFrame:
    if not data_file.delete_files and data_file.inline_deletes is None:
        return _scan_data_files(table, [data_file], schema, include_file_paths=include_file_paths)

    # NOTE: The Iceberg deletion-file interface cannot accept decryption keys. Scan exactly one
    #  data file and apply all its deletes together against the original physical positions.
    row_index = "__ducklake_row_index"
    result = _scan_data_files(
        table, [data_file], schema, include_file_paths=include_file_paths, row_index=row_index
    )
    deletes = _scan_delete_positions(table, data_file, row_index=row_index)
    return result.join(deletes, on=row_index, how="anti", maintain_order="left").drop(row_index)


def _scan_unencrypted_files(
    table: Table,
    data_files: list[ScanDataFile],
    schema: Schema,
    *,
    include_file_paths: str | None,
) -> pl.LazyFrame:
    position_deletes, deleted_rows = _prepare_position_deletes(data_files)
    return _scan_data_files(
        table,
        data_files,
        schema,
        include_file_paths=include_file_paths,
        position_deletes=position_deletes,
        deleted_rows=deleted_rows,
    )


def _scan_data_files(
    table: Table,
    data_files: list[ScanDataFile],
    schema: Schema,
    *,
    include_file_paths: str | None,
    row_index: str | None = None,
    position_deletes: dict[int, list[str]] | None = None,
    deleted_rows: int = 0,
) -> pl.LazyFrame:
    target_schema = pl.Schema(schema)
    name_mapping, partition_values = _name_mapping(data_files, schema, target_schema)
    source_sizes = [
        size for file in data_files if (size := file.statistics.file_size_bytes) is not None
    ]
    return pl.scan_parquet(
        # --- Files ---
        [file.path for file in data_files],
        glob=False,
        hive_partitioning=False,
        include_file_paths=include_file_paths,
        storage_options=table._storage_options.to_dict(),
        decryption=_decryption_properties(data_files[0].encryption_key),
        row_index_name=row_index,
        # --- Schema ---
        schema=target_schema,
        missing_columns="insert",
        extra_columns="ignore",
        cast_options=pl.ScanCastOptions(
            integer_cast="upcast",
            float_cast="upcast",
            missing_struct_fields="insert",
            extra_struct_fields="ignore",
            categorical_to_string="allow",
        ),
        # --- Optimization ---
        _column_mapping=("iceberg-column-mapping", schema, name_mapping),
        _deletion_files=("iceberg", (position_deletes or {}, {})),
        _default_values=(
            "iceberg",
            (partition_values, _initial_defaults(schema, target_schema)),
        ),
        _table_statistics=_table_statistics(data_files, schema, target_schema),
        _row_count=(sum(file.statistics.num_rows for file in data_files), deleted_rows),
        _source_sizes=source_sizes if len(source_sizes) == len(data_files) else None,
    )


def _name_mapping(
    data_files: list[ScanDataFile], schema: Schema, target_schema: pl.Schema
) -> tuple[dict[int, list[str]] | None, dict[int, pl.Series | str]]:
    # Files share their name mapping; Hive partition values become one constant per file.
    mapping = data_files[0].name_mapping
    if mapping is None:
        return None, {}

    column_names = {column.field_id: column.name for column in schema.columns}
    values: dict[int, pl.Series | str] = {
        field_id: _value_series(
            [file.hive_partition_values[field_id] for file in data_files],
            target_schema[column_names[field_id]],
        )
        for field_id in data_files[0].hive_partition_values
        if field_id in column_names
    }
    return _name_mapping_by_field_id(mapping), values


def _value_series(
    values: list[typedefs.Value | None], dtype: pl.DataType | pld.DataTypeClass
) -> pl.Series:
    # Polars represents UUIDs as binary.
    return pl.Series(
        [value.bytes if isinstance(value, UUID) else value for value in values], dtype=dtype
    )


def _name_mapping_by_field_id(mapping: list[NameMapping]) -> dict[int, list[str]]:
    names = {}
    for entry in mapping:
        names[entry.target_field_id] = [entry.source_name]
        names.update(_name_mapping_by_field_id(entry.children))
    return names


def _scan_inline_data(
    inline_data: typedefs.ArrowArrayExportable,
    *,
    include_file_paths: str | None,
) -> pl.LazyFrame:
    result = pl.LazyFrame(inline_data)
    if include_file_paths is not None:
        result = result.with_columns(pl.lit(None, dtype=pl.String).alias(include_file_paths))
    return result


def _scan_delete_positions(
    table: Table, data_file: ScanDataFile, *, row_index: str
) -> pl.LazyFrame:
    # Keep decrypted positions in memory, including inline deletes, without temporary files.
    deletes = [
        pl.scan_parquet(
            file.path,
            glob=False,
            storage_options=table._storage_options.to_dict(),
            decryption=_decryption_properties(file.encryption_key),
        ).select(pl.col("pos").cast(pl.get_index_type()).alias(row_index))
        for file in data_file.delete_files
    ]
    if data_file.inline_deletes is not None:
        deletes.append(
            pl.LazyFrame({row_index: data_file.inline_deletes}).select(
                pl.col(row_index).cast(pl.get_index_type())
            )
        )
    return pl.concat(deletes)


def _prepare_position_deletes(data_files: list[ScanDataFile]) -> tuple[dict[int, list[str]], int]:
    # DuckLake's Parquet deletion files use Iceberg's positional-delete format.
    position_deletes: defaultdict[int, list[str]] = defaultdict(list)
    deleted_rows = 0
    for i, data_file in enumerate(data_files):
        for delete_file in data_file.delete_files:
            position_deletes[i].append(delete_file.path)
            deleted_rows += delete_file.num_deletes
        if data_file.inline_deletes is not None:
            # TODO: Polars currently needs inline deletes written to a temporary file.
            df = pl.DataFrame({"file_path": data_file.path, "pos": data_file.inline_deletes})
            write_path = Path(tempfile.mkdtemp()) / f"inline_deletes_{i}.parquet"
            df.write_parquet(write_path)
            position_deletes[i].append(str(write_path))
            deleted_rows += df.height
    return dict(position_deletes), deleted_rows


def _initial_defaults(schema: Schema, target_schema: pl.Schema) -> dict[int, pl.Series]:
    # DuckLake defaults map to Iceberg's initial-default for missing Parquet columns.
    return {
        col.field_id: _value_series([col.initial_default], target_schema[col.name])
        for col in schema.columns
        if col.initial_default is not None and col.field_id is not None
    }


def _table_statistics(
    data_files: list[ScanDataFile], schema: Schema, target_schema: pl.Schema
) -> pl.DataFrame:
    statistics = {
        "len": pl.Series(
            [file.statistics.num_rows for file in data_files], dtype=pl.get_index_type()
        )
    }
    for column in schema.columns:
        if column.field_id is None:
            continue
        minimum, maximum, null_count = _column_statistics(
            column, target_schema[column.name], data_files
        )
        statistics[f"{column.name}_min"] = minimum
        statistics[f"{column.name}_max"] = maximum
        statistics[f"{column.name}_nc"] = null_count
    return pl.DataFrame(statistics)


def _decryption_properties(key: str | None) -> pl.ParquetDecryptionProperties | None:
    if key is None:
        return None
    return pl.ParquetDecryptionProperties(footer_key=base64.b64decode(key, validate=True))


# ----------------------------------------------------------------------------------------------- #
#                                              VIEWS                                              #
# ----------------------------------------------------------------------------------------------- #


def scan_view(view: View) -> pl.LazyFrame:
    """Lazily evaluate a view's query against its referenced DuckLake relations."""
    return _scan_view(view, frozenset())


def _scan_view(view: View, ancestors: frozenset[typedefs.QualifiedName]) -> pl.LazyFrame:
    name = view.name
    if name in ancestors:
        raise ValueError(f"cyclic view reference involving {name}")

    sql, pytables, pyviews = view._pyview.polars_definition()
    frames = {
        alias: Table._from_pytable(
            pytable, view._duckdb_connection_fn, view._storage_options, view._time_zone
        ).scan_polars()
        for alias, pytable in pytables
    }
    for alias, pyview in pyviews:
        nested_view = View._from_pyview(
            pyview,
            view._ducklake,
            view._duckdb_connection_fn,
            view._storage_options,
            view._time_zone,
        )
        frames[alias] = _scan_view(nested_view, ancestors | {name})

    ctx = pl.SQLContext(frames=frames, eager=False)
    result = ctx.execute(sql)
    if aliases := view.column_aliases:
        renamed = [pl.nth(index).alias(alias) for index, alias in enumerate(aliases)]
        remaining = cs.all() - cs.by_index(*range(len(aliases)))
        return result.select(*renamed, remaining)
    return result


def read_view(view: View) -> pl.DataFrame:
    return scan_view(view).collect(optimizations=pl.QueryOptFlags._eager())


# ----------------------------------------------------------------------------------------------- #
#                                              UTILS                                              #
# ----------------------------------------------------------------------------------------------- #


def _column_statistics(
    column: Column, dtype: pl.DataType | pld.DataTypeClass, files: list[ScanDataFile]
) -> tuple[pl.Series, pl.Series, pl.Series]:
    if isinstance(column.data_type, typedefs.Struct):
        # Catalog statistics are keyed by leaf field ID. Polars expects min/max and null
        # counts to follow the struct's field paths, with each enum leaf normalized first.
        field_dtypes = cast(pl.Struct, dtype).to_schema()
        children = {
            field.name: _column_statistics(field, field_dtypes[field.name], files)
            for field in column.data_type.fields
        }
        minimum, maximum, null_count = (
            pl.DataFrame({name: stats[index] for name, stats in children.items()}).to_struct()
            for index in range(3)
        )
        return minimum, maximum, null_count

    stats = [
        file.statistics.column_stats.get(column.field_id) if column.field_id is not None else None
        for file in files
    ]
    bounds_dtype = pl.String if isinstance(dtype, pl.Enum) else dtype
    minimum = _value_series([stat.min_value if stat else None for stat in stats], bounds_dtype)
    maximum = _value_series([stat.max_value if stat else None for stat in stats], bounds_dtype)
    if isinstance(dtype, pl.Enum):
        minimum, maximum = _enum_statistics(minimum, maximum, dtype)
    null_count = pl.Series(
        [stat.null_count if stat else None for stat in stats], dtype=pl.get_index_type()
    )
    return minimum, maximum, null_count


def _enum_statistics(
    minimum: pl.Series, maximum: pl.Series, dtype: pl.Enum
) -> tuple[pl.Series, pl.Series]:
    # DuckLake/Parquet bounds use lexical string order, whereas Polars enums use category
    # order. Every category in the lexical interval may occur in the file, including ones
    # whose enum codes fall outside the codes of the two endpoints. Keep the persisted
    # statistics lexical for other readers; only convert the bounds passed to Polars.
    # Polars can still reject equality with a nonmember string when evaluating its ordered
    # skip predicate, as it does for ordinary Enum statistics.
    categories = dtype.categories.to_list()
    enum_order = {category: index for index, category in enumerate(categories)}
    lexical_categories = sorted(categories)

    def bounds(lower: str | None, upper: str | None) -> tuple[str | None, str | None]:
        if lower is None or upper is None:
            return None, None
        start = bisect_left(lexical_categories, lower)
        stop = bisect_right(lexical_categories, upper)
        candidates = lexical_categories[start:stop]
        if not candidates:
            return None, None
        return (
            min(candidates, key=enum_order.__getitem__),
            max(candidates, key=enum_order.__getitem__),
        )

    converted = [bounds(lower, upper) for lower, upper in zip(minimum, maximum, strict=True)]
    return (
        pl.Series(minimum.name, [lower for lower, _ in converted], dtype=dtype),
        pl.Series(maximum.name, [upper for _, upper in converted], dtype=dtype),
    )


def _convert_datetime_time_zone(
    dtype: pl.DataType | pld.DataTypeClass, time_zone: str
) -> pl.DataType | pld.DataTypeClass:
    match dtype:
        case pl.Datetime(time_unit=time_unit, time_zone=current_time_zone) if (
            current_time_zone is not None
        ):
            return pl.Datetime(time_unit, time_zone)
        case pl.Struct(fields=fields):
            return pl.Struct(
                [
                    pl.Field(field.name, _convert_datetime_time_zone(field.dtype, time_zone))
                    for field in fields
                ]
            )
        case pl.List(inner=inner):
            return pl.List(_convert_datetime_time_zone(inner, time_zone))
        case _:
            return dtype
