from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import UUID

import polars as pl

if TYPE_CHECKING:
    import polars.datatypes as pld

    from ducklake import typedefs


def value_series(
    values: list[typedefs.Value | None], dtype: pl.DataType | pld.DataTypeClass
) -> pl.Series:
    return pl.Series([polars_value(value) for value in values], dtype=dtype)


def polars_value(value: typedefs.Value | None) -> typedefs.Value | None:
    # Polars represents UUIDs as binary.
    return value.bytes if isinstance(value, UUID) else value
