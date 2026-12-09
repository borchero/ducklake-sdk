"""Workarounds for columns of DuckLake's `NULL` type.

Polars neither reads Parquet's INT32 columns of DuckDB's `NULL` type as `Null` nor exports
`Null` arrays that Arrow-rs can import. Such columns are therefore exchanged as INT32.
"""

from __future__ import annotations

import copy

import polars as pl
import polars.datatypes as pld

from ducklake import typedefs


def without_null_types(schema: typedefs.Schema) -> typedefs.Schema:
    """The schema with all `NULL` types, including nested ones, replaced by INT32.

    The schema itself is returned if it does not contain any `NULL` type.
    """
    columns = [_without_null_type(column) for column in schema.columns]
    if all(new is old for new, old in zip(columns, schema.columns, strict=True)):
        return schema
    return typedefs.Schema(columns)


def restore_null_type(expr: pl.Expr, dtype: pl.DataType | pld.DataTypeClass) -> pl.Expr:
    """Cast `expr` of the type that `without_null_types` yields back to `dtype`."""
    # NOTE: Polars ignores casts to `List(Null)`, hence, nested types are cast field by field.
    if isinstance(dtype, pl.List):
        return expr.list.eval(restore_null_type(pl.element(), dtype.inner))
    if isinstance(dtype, pl.Struct):
        return expr.struct.with_fields(
            restore_null_type(pl.field(field.name), field.dtype)
            for field in dtype.fields
            if contains_null(field.dtype)
        )
    return expr.cast(dtype)


def contains_null(dtype: pl.DataType | pld.DataTypeClass) -> bool:
    """Whether `dtype` is or contains the `Null` type."""
    if isinstance(dtype, pl.List):
        return contains_null(dtype.inner)
    if isinstance(dtype, pl.Struct):
        return any(contains_null(field.dtype) for field in dtype.fields)
    return dtype == pl.Null


def _without_null_type(column: typedefs.Column) -> typedefs.Column:
    dtype = column.data_type
    if isinstance(dtype, typedefs.Null):
        new_dtype: typedefs.DataType = typedefs.Int32()
    elif isinstance(dtype, typedefs.List):
        inner = _without_null_type(dtype.inner)
        new_dtype = dtype if inner is dtype.inner else typedefs.List(inner)
    elif isinstance(dtype, typedefs.Struct):
        fields = [_without_null_type(field) for field in dtype.fields]
        changed = any(new is not old for new, old in zip(fields, dtype.fields, strict=True))
        new_dtype = typedefs.Struct(fields) if changed else dtype
    elif isinstance(dtype, typedefs.Map):
        key, value = _without_null_type(dtype.key), _without_null_type(dtype.value)
        unchanged = key is dtype.key and value is dtype.value
        new_dtype = dtype if unchanged else typedefs.Map(key, value)
    else:
        new_dtype = dtype
    if new_dtype is dtype:
        return column
    result = copy.copy(column)
    result.data_type = new_dtype
    return result
