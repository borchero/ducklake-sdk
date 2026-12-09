import base64
import secrets
import warnings
from functools import partial
from typing import Literal, cast, get_args, overload

import polars as pl
import polars.datatypes as pld
from polars._typing import EngineType
from polars.io.partition import FileProviderArgs, SinkedPathsCallbackArgs
from polars.lazyframe.opt_flags import DEFAULT_QUERY_OPT_FLAGS

from ducklake import typedefs
from ducklake._native import PyDataFilePathGenerator
from ducklake.table import Table
from ducklake.transaction import TransactionTable
from ducklake.typedefs import Column, Partitioning, WriteDataFile

from ._null_type import without_null_types

PARTITION_COLUMN_PREFIX = "__ducklake_partition__"
# NOTE: This is taken from the polars Iceberg implementation
ESTIMATED_COMPRESSION_RATIO = 4


@overload
def sink_ducklake(
    lf: pl.LazyFrame,
    table: Table | TransactionTable,
    *,
    engine: EngineType = "auto",
    optimizations: pl.QueryOptFlags | None = None,
    lazy: Literal[False] = False,
) -> None: ...


@overload
def sink_ducklake(
    lf: pl.LazyFrame,
    table: Table | TransactionTable,
    *,
    engine: EngineType = "auto",
    optimizations: pl.QueryOptFlags | None = None,
    lazy: Literal[True],
) -> pl.LazyFrame: ...


def sink_ducklake(
    lf: pl.LazyFrame,
    table: Table | TransactionTable,
    *,
    engine: EngineType = "auto",
    optimizations: pl.QueryOptFlags | None = None,
    lazy: bool = False,
) -> pl.LazyFrame | None:
    # 1) First, we need to read metadata information about the table to know how to write it. This
    #    also makes sure that the table metadata is up-to-date.
    table_metadata, file_generator, _, encrypted = table._get_write_info()
    encryption_key = secrets.token_bytes(32) if encrypted else None
    encryption = (
        pl.ParquetEncryptionProperties(footer_key=encryption_key)
        if encryption_key is not None
        else None
    )
    catalog_key = base64.b64encode(encryption_key).decode("ascii") if encryption_key else None

    # 2) Then, we prepare the lazy frame contents
    lf = lf.pipe(_prepare_frame, table)

    # 3) Then, we need to derive partitions from the table. If a partition applies a transform,
    #    we need to apply the transform to the lazyframe. In order to not include those transformed
    #    columns in the output, we set `include_key=False` below and simply add a new column for
    #    the partitioning for ALL partition columns, regardless of whether they have a transform.
    partition_columns: list[str] | None = None
    if table.partitioning is not None:
        lf, partition_columns = lf.pipe(_prepare_partitions, table.partitioning)

    # 4) Afterwards, we create the partitioning object for the sink. Note that we need to keep a
    #    mapping from the generated file paths to partition values as we cannot read the partition
    #    values in the sink callback but need them to write to DuckLake.
    partition_value_cache: dict[str, pl.DataFrame] = {}
    target = pl.PartitionBy(
        base_path=file_generator.base_path,
        file_path_provider=partial(
            _file_path_provider_callback, partition_value_cache, file_generator
        ),
        key=partition_columns,
        include_key=False if partition_columns else None,
        # NOTE: polars currently uses the in-memory size of the data to determine file splits
        #  instead of the compressed file size. We therefore apply a default compression factor.
        approximate_bytes_per_file=(
            min(table_metadata["target_file_size"] * ESTIMATED_COMPRESSION_RATIO, (1 << 64) - 1)
            if table_metadata["parquet_compression"] != "uncompressed"
            else table_metadata["target_file_size"]
        ),
    )

    # 5) Eventually, we can actually write the data. The callback will take care of actually
    #    committing the new data files to the Ducklake. This allows to perform the entire
    #    operation lazily if requested.
    sinked_paths_callback = partial(
        _sinked_paths_callback, table, file_generator.base_path, partition_value_cache, catalog_key
    )
    return lf.sink_parquet(  # ty: ignore[no-matching-overload]
        target,
        storage_options=table._storage_options.to_dict(),
        mkdir=True,
        compression=table_metadata["parquet_compression"],
        compression_level=table_metadata["parquet_compression_level"],
        row_group_size=table_metadata["parquet_row_group_size"],
        statistics=True,
        engine=engine,
        optimizations=optimizations or DEFAULT_QUERY_OPT_FLAGS,
        lazy=lazy,
        arrow_schema=table.schema,
        encryption=encryption,
        sinked_paths_callback=sinked_paths_callback,
    )


# -------------------------------------------- EAGER -------------------------------------------- #


def write_ducklake(df: pl.DataFrame, table: Table | TransactionTable) -> None:
    if any(
        isinstance(dtype, pl.Categorical) or isinstance(dtype, pl.Enum)
        for dtype in df.schema.values()
    ):
        raise ValueError(
            "Eagerly writing polars data frames with categorical columns is not currently "
            "allowed as inlining of categorical data is not yet supported."
        )

    table_metadata, _, supports_inlining, _ = table._get_write_info()
    inline_limit = table_metadata["data_inlining_row_limit"]
    would_inline = inline_limit > 0 and df.height <= inline_limit
    if would_inline and supports_inlining:
        # Inline the data
        lf = df.lazy().pipe(_prepare_frame, table)
        schema = table.schema
        if (inline_schema := without_null_types(schema)) is not schema:
            lf = lf.cast(pl.Schema(inline_schema))
        table._write_inline_data(lf.collect(optimizations=pl.QueryOptFlags._eager()))
    else:
        # Write data files
        if would_inline and not supports_inlining:
            warnings.warn(
                "Writing DataFrame to Parquet instead of inlining because this schema does not "
                "support inlining in the catalog.",
                UserWarning,
            )
        df.lazy().pipe(
            sink_ducklake,
            table,
            optimizations=pl.QueryOptFlags._eager(),
            lazy=False,
        )


# ----------------------------------------------------------------------------------------------- #
#                                              UTILS                                              #
# ----------------------------------------------------------------------------------------------- #


def _prepare_frame(lf: pl.LazyFrame, table: Table | TransactionTable) -> pl.LazyFrame:
    target_schema = pl.Schema(table.schema)

    # Polars considers datetimes with different time units or timezones to be distinct types, so
    # normalize compatible timestamp inputs before matching schemas.
    lf = lf.pipe_with_schema(partial(_normalize_timestamps, target_schema=target_schema))

    # Ensure that the provided lazy frame aligns with the current schema of the table
    lf = lf.match_to_schema(target_schema)

    # Make sure that we apply the current defaults if there are any
    default_exprs = [
        pl.col(col.name).pipe(_apply_default_value, col).alias(col.name)
        for col in table.schema.columns
        if _has_default_expression(col)
    ]
    if default_exprs:
        lf = lf.with_columns(default_exprs)

    # Make sure that we sort if necessary
    if (sort_info := table.sort_info) is not None:
        lf = lf.sort(
            # NOTE: We currently assume that all expressions are simple column names. Specification
            #  v1.0 restricts expressions as such.
            [pl.col(column.expression) for column in sort_info.columns],
            descending=[column.direction == "descending" for column in sort_info.columns],
            nulls_last=[column.null_order == "nulls_last" for column in sort_info.columns],
        )

    return lf


def _normalize_timestamps(
    lf: pl.LazyFrame, source_schema: pl.Schema, *, target_schema: pl.Schema
) -> pl.LazyFrame:
    return lf.with_columns(
        pl.col(name).cast(
            _normalize_timestamp_dtype(source_dtype, target_schema.get(name, source_dtype))
        )
        for name, source_dtype in source_schema.items()
    )


def _normalize_timestamp_dtype(
    source_dtype: pl.DataType | pld.DataTypeClass,
    target_dtype: pl.DataType | pld.DataTypeClass,
) -> pl.DataType | pld.DataTypeClass:
    match source_dtype, target_dtype:
        case (
            pl.Datetime(time_zone=source_time_zone),
            pl.Datetime(time_zone=target_time_zone),
        ) if (source_time_zone is None) == (target_time_zone is None):
            return target_dtype
        case pl.Struct(fields=source_fields), pl.Struct(fields=target_fields):
            target_fields_by_name = {field.name: field.dtype for field in target_fields}
            return pl.Struct(
                {
                    field.name: _normalize_timestamp_dtype(
                        field.dtype, target_fields_by_name.get(field.name, field.dtype)
                    )
                    for field in source_fields
                }
            )
        case pl.List(inner=source_inner), pl.List(inner=target_inner):
            return pl.List(_normalize_timestamp_dtype(source_inner, target_inner))
        case _:
            return source_dtype


# ------------------------------------------- DEFAULTS ------------------------------------------ #


def _has_default_expression(column: Column) -> bool:
    # Check column itself
    if column.default_value is not None:
        if isinstance(column.default_value, tuple):
            raise ValueError("Default expressions are currently not supported via polars")
        return True

    # Check nested types; omit Map since it's not supported via polars anyway
    if isinstance(column.data_type, typedefs.Struct):
        if column.default_value is not None:
            raise NotImplementedError("Default values for struct columns are not supported")
        return any(_has_default_expression(field) for field in column.data_type.fields)
    elif isinstance(column.data_type, typedefs.List):
        if column.default_value is not None:
            raise NotImplementedError("Default values for list columns are not supported")
        return _has_default_expression(column.data_type.inner)

    return False


def _apply_default_value(expr: pl.Expr, column: Column) -> pl.Expr:
    if isinstance(column.data_type, typedefs.Struct):
        return pl.struct(
            expr.struct[field.name].pipe(_apply_default_value, field).alias(field.name)
            for field in column.data_type.fields
        )
    if isinstance(column.data_type, typedefs.List):
        return expr.list.eval(pl.element().pipe(_apply_default_value, column.data_type.inner))

    # Assume primitive type here.
    # NOTE: While there is some expression in the "root expression" that needs filling defaults,
    #  this particular expression might not. We therefore need to check again if the default is
    #  actually set.
    if column.default_value is not None:
        return expr.fill_null(column.default_value)
    return expr


# ------------------------------------------ PARTITIONS ----------------------------------------- #

_UNITS_PER_HOUR = {"ms": 3_600_000, "us": 3_600_000_000, "ns": 3_600_000_000_000}


def _prepare_partitions(
    lf: pl.LazyFrame, partitioning: Partitioning
) -> tuple[pl.LazyFrame, list[str]]:
    result: list[str] = []

    for partition_col in partitioning.columns:
        partition_name = f"{PARTITION_COLUMN_PREFIX}{partition_col.name}"
        result.append(partition_name)

        if partition_col.transform == "bucket":
            assert partition_col.num_buckets is not None
            lf = lf.pipe_with_schema(
                partial(
                    _apply_bucket_partition,
                    column=partition_col.name,
                    partition_name=partition_name,
                    num_buckets=partition_col.num_buckets,
                )
            )
        elif partition_col.transform == "year":
            lf = lf.with_columns(pl.col(partition_col.name).dt.year().alias(partition_name))
        elif partition_col.transform == "month":
            lf = lf.with_columns(pl.col(partition_col.name).dt.month().alias(partition_name))
        elif partition_col.transform == "day":
            lf = lf.with_columns(pl.col(partition_col.name).dt.day().alias(partition_name))
        elif partition_col.transform == "hour":
            lf = lf.with_columns(pl.col(partition_col.name).dt.hour().alias(partition_name))
        elif partition_col.transform in get_args(typedefs._EpochPartitionTransform):
            lf = lf.pipe_with_schema(
                partial(
                    _apply_epoch_partition,
                    column=partition_col.name,
                    partition_name=partition_name,
                    transform=cast(typedefs._EpochPartitionTransform, partition_col.transform),
                )
            )
        else:
            lf = lf.with_columns(pl.col(partition_col.name).alias(partition_name))

    return lf, result


def _apply_epoch_partition(
    lf: pl.LazyFrame,
    schema: pl.Schema,
    *,
    column: str,
    partition_name: str,
    transform: typedefs._EpochPartitionTransform,
) -> pl.LazyFrame:
    expr = pl.col(column)
    dtype = schema[column]
    if not isinstance(dtype, (pl.Date, pl.Datetime)):
        raise NotImplementedError(
            f"The `{transform}` partition transform is not supported for columns of type "
            f"`{dtype}`. Only date and datetime columns are supported."
        )

    if transform in ("epoch_year", "epoch_month"):
        if isinstance(dtype, pl.Datetime) and dtype.time_zone is not None:
            # NOTE: Like Iceberg, DuckLake computes epoch transforms on the UTC instant.
            expr = expr.dt.convert_time_zone("UTC")
        years = expr.dt.year().cast(pl.Int64) - 1970
        if transform == "epoch_month":
            years = years * 12 + expr.dt.month().cast(pl.Int64) - 1
        return lf.with_columns(years.alias(partition_name))

    # NOTE: Dates and datetimes (also time zone-aware ones) are stored relative to the UTC epoch.
    #  Floor division yields the number of units since the epoch, also for earlier values.
    if isinstance(dtype, pl.Date):
        hours = expr.cast(pl.Int64) * 24
    else:
        hours = expr.cast(pl.Int64) // _UNITS_PER_HOUR[dtype.time_unit]
    if transform == "epoch_day":
        hours = hours // 24
    return lf.with_columns(hours.alias(partition_name))


def _apply_bucket_partition(
    lf: pl.LazyFrame,
    schema: pl.Schema,
    *,
    column: str,
    partition_name: str,
    num_buckets: int,
) -> pl.LazyFrame:
    return lf.with_columns(
        _create_bucket_partition(pl.col(column), schema[column], num_buckets).alias(partition_name)
    )


def _create_bucket_partition(expr: pl.Expr, dtype: pl.DataType, num_buckets: int) -> pl.Expr:
    match dtype:
        case pl.Boolean() | pl.Date() | pl.Datetime():
            # NOTE: DuckLake hashes the physical value, preserving the timestamp's time unit.
            #  `_mm3_hash` otherwise normalizes timestamps to microseconds for Iceberg.
            expr = expr.cast(pl.Int64)
        case pl.Float32() | pl.Float64():
            expr = expr.cast(pl.Float64)
            # Normalize all zeros to +0.0 to get rid of -0.0
            expr = pl.when(expr == 0.0).then(0.0).otherwise(expr)
            # NOTE: `_mm3_hash` does not support floats
            expr = expr.reinterpret(dtype=pl.Int64)
        case pl.Int8() | pl.Int16() | pl.Int32() | pl.Int64() | pl.String() | pl.Binary():
            pass
        case _:
            raise NotImplementedError(
                f"The `bucket` partition transform is not supported for columns of type "
                f"`{dtype}` via polars. Only boolean, signed integer, floating-point, string, "
                "binary, date, and datetime columns are currently supported."
            )

    return (expr._mm3_hash() & 0x7FFFFFFF) % num_buckets


# ------------------------------------------ CALLBACKS ------------------------------------------ #


def _file_path_provider_callback(
    partition_value_cache: dict[str, pl.DataFrame],
    file_generator: PyDataFilePathGenerator,
    args: FileProviderArgs,
) -> str:
    path = file_generator.generate_relative(
        [
            (name.removeprefix(PARTITION_COLUMN_PREFIX), value)
            for name, value in args.partition_keys.row(0, named=True).items()
        ]
    )
    partition_value_cache[path] = args.partition_keys
    return path


def _sinked_paths_callback(
    table: Table | TransactionTable,
    base_path: str,
    partition_value_cache: dict[str, pl.DataFrame],
    encryption_key: str | None,
    args: SinkedPathsCallbackArgs,
) -> None:
    new_data_files: list[WriteDataFile] = []
    for sinked_path in args.paths:
        # TODO: Currently, polars does not directly provide statistics about the written files, so
        #  we derive the statistics by reading the file again. This is obviously not ideal but the
        #  best we can do for now. This should be changed once the appropriate change has been made
        #  in polars. See also: https://github.com/pola-rs/polars/issues/27226
        path = sinked_path if isinstance(sinked_path, str) else sinked_path.path
        relative_path = path.removeprefix(base_path)
        partitions = partition_value_cache[relative_path]
        data_file = WriteDataFile(
            path=relative_path,
            encryption_key=encryption_key,
            partition_values={
                name.removeprefix(PARTITION_COLUMN_PREFIX): value
                for name, value in partitions.row(0, named=True).items()
            },
        )
        new_data_files.append(data_file)

    table.write_data_files(new_data_files)
