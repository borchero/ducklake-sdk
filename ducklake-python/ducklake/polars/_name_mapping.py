from __future__ import annotations

from typing import TYPE_CHECKING, cast
from urllib.parse import urlsplit
from urllib.request import url2pathname

import polars as pl

from ducklake import typedefs

from ._values import polars_value, value_series

if TYPE_CHECKING:
    import polars.datatypes as pld

    from ducklake.typedefs import Column, NameMapping, ScanDataFile, Schema

# Name of a nested field that the files lack, by field ID.
MISSING_FIELD_PREFIX = "__ducklake_missing__"


class NameMappedScan:
    """The scan of files that share the name mapping `mapping`."""

    #: Name of the column that the scan must include the paths of the files as. This cannot be
    #: the name that the caller wants the paths as: Hive partitions are looked up by path even
    #: if the caller wants no paths, and the caller's name may be that of a column in the files.
    FILE_PATH_COLUMN = "__ducklake_file_path"

    def __init__(
        self, data_files: list[ScanDataFile], mapping: list[NameMapping], schema: Schema
    ) -> None:
        self._data_files = data_files
        self._schema = schema
        self._target_schema = pl.Schema(schema)
        self._entries = {
            entry.target_field_id: entry for entry in mapping if not entry.is_hive_partition
        }
        mapped = [
            (column, entry)
            for column in schema.columns
            if (entry := self._entries.get(column.field_id)) is not None
        ]
        #: Columns of the table that the files contain.
        self.columns = [column for column, _ in mapped]
        #: Names and types of `columns` in the files.
        self.file_schema = pl.Schema(
            {
                entry.source_name: _file_dtype(column, self._target_schema[column.name], entry)
                for column, entry in mapped
            }
        )
        #: Paths to scan, which are those that Polars reports in `FILE_PATH_COLUMN`.
        self.paths = [_reported_path(file.path) for file in data_files]

    def to_table(
        self, lf: pl.LazyFrame, *, include_file_paths: str | None, row_index: str | None
    ) -> pl.LazyFrame:
        """Convert a scan of `paths` with `file_schema` to the schema of the table."""
        hive_partition_values = _hive_partition_values(
            self._data_files, self._schema, self._target_schema
        )
        exprs = [] if row_index is None else [pl.col(row_index)]
        for column in self._schema.columns:
            dtype = self._target_schema[column.name]
            if (entry := self._entries.get(column.field_id)) is not None:
                name = entry.source_name
                expr = _rename_fields(pl.col(name), self.file_schema[name], dtype)
            elif (values := hive_partition_values.get(column.name)) is not None:
                # Hive partitions have one value per file.
                expr = pl.col(self.FILE_PATH_COLUMN).replace_strict(
                    self.paths, values, return_dtype=dtype
                )
            else:
                # NOTE: Unlike a series, a scalar does not prevent Polars from pushing filters
                #  and limits into the scan.
                expr = pl.lit(polars_value(column.initial_default), dtype=dtype)
            exprs.append(expr.alias(column.name))
        if include_file_paths is not None:
            exprs.append(pl.col(self.FILE_PATH_COLUMN).alias(include_file_paths))
        return lf.select(exprs)


def _reported_path(path: str) -> str:
    """The path of a file as in Polars' file path column, which has no URLs of local files."""
    url = urlsplit(path)
    return url2pathname(url.path) if url.scheme == "file" else path


def _hive_partition_values(
    data_files: list[ScanDataFile], schema: Schema, target_schema: pl.Schema
) -> dict[str, pl.Series]:
    """The values that files with a shared name mapping read from Hive partitions, by column."""
    names = {column.field_id: column.name for column in schema.columns}
    return {
        name: value_series(
            [file.hive_partition_values[field_id] for file in data_files], target_schema[name]
        )
        for field_id in data_files[0].hive_partition_values
        if (name := names.get(field_id)) is not None
    }


def _file_dtype(
    column: Column, dtype: pl.DataType | pld.DataTypeClass, entry: NameMapping
) -> pl.DataType | pld.DataTypeClass:
    """The type of `column` in files, i.e. with nested fields named as per the name mapping."""
    children = {child.target_field_id: child for child in entry.children}

    def child_field(column: Column, dtype: pl.DataType | pld.DataTypeClass) -> pl.Field:
        child = children.get(column.field_id)
        if child is None:
            # Polars inserts nulls for fields that do not exist in the files.
            return pl.Field(f"{MISSING_FIELD_PREFIX}{column.field_id}", dtype)
        return pl.Field(child.source_name, _file_dtype(column, dtype, child))

    data_type = column.data_type
    if isinstance(data_type, typedefs.Struct):
        fields = zip(data_type.fields, cast(pl.Struct, dtype).fields, strict=True)
        return pl.Struct([child_field(column, target.dtype) for column, target in fields])
    if isinstance(data_type, typedefs.List):
        return pl.List(child_field(data_type.inner, cast(pl.List, dtype).inner).dtype)
    if isinstance(data_type, typedefs.Map):
        map_dtype = cast(pl.Map, dtype)
        return pl.Map(
            child_field(data_type.key, map_dtype.key).dtype,
            child_field(data_type.value, map_dtype.value).dtype,
        )
    return dtype


def _rename_fields(
    expr: pl.Expr,
    file_dtype: pl.DataType | pld.DataTypeClass,
    target: pl.DataType | pld.DataTypeClass,
) -> pl.Expr:
    """Rename the nested fields of `expr` from their names in files to those in the table."""
    if file_dtype == target:
        return expr
    if isinstance(file_dtype, pl.Struct):
        fields = cast(pl.Struct, target).fields
        expr = expr.struct.rename_fields([field.name for field in fields])
        nested = [
            _rename_fields(pl.field(to.name), source.dtype, to.dtype)
            for source, to in zip(file_dtype.fields, fields, strict=True)
            if source.dtype != to.dtype
        ]
        return expr.struct.with_fields(nested) if nested else expr
    if isinstance(file_dtype, pl.List):
        inner = cast(pl.List, target).inner
        return expr.list.eval(_rename_fields(pl.element(), file_dtype.inner, inner))
    if isinstance(file_dtype, pl.Map):
        map_dtype = cast(pl.Map, target)
        entries = pl.element().struct.with_fields(
            _rename_fields(pl.field("key"), file_dtype.key, map_dtype.key),
            _rename_fields(pl.field("value"), file_dtype.value, map_dtype.value),
        )
        return expr.map.entries().list.eval(entries).cast(target)
    return expr
