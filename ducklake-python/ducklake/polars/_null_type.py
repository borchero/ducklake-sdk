"""Workarounds for columns of DuckLake's `NULL` type.

Polars exports `Null` arrays with a validity buffer that the Arrow C Data Interface does not
allow and that Arrow-rs therefore refuses to import. Such columns are therefore exported as INT32.
"""

from __future__ import annotations

import copy

from ducklake import typedefs


def without_null_types(schema: typedefs.Schema) -> typedefs.Schema:
    """The schema with all `NULL` types, including nested ones, replaced by INT32.

    The schema itself is returned if it does not contain any `NULL` type.
    """
    columns = [_without_null_type(column) for column in schema.columns]
    if all(new is old for new, old in zip(columns, schema.columns, strict=True)):
        return schema
    return typedefs.Schema(columns)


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
