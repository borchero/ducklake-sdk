import datetime as dt
from collections.abc import Callable, Mapping, Sequence

import duckdb
import polars as pl
import pytest
from _testutils import assert_ducklake_catalogs_equal
from polars.testing import assert_frame_equal

import ducklake as dl
from ducklake.typedefs import _EpochPartitionTransform


@pytest.mark.differential
def test_match_reference_write_parquet(
    ducklake: dl.Ducklake,
    catalog_url: str,
    reference_catalog_url: str,
    reference_duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    # Act
    ducklake.create_table("test", {"x": dl.Int64()})
    table = ducklake.table("test")
    table.write_polars(pl.DataFrame({"x": range(100)}))

    reference_duckdb_connection.execute("CREATE TABLE test (x BIGINT)")
    reference_duckdb_connection.execute(
        "INSERT INTO test VALUES " + ", ".join(f"({i})" for i in range(100))
    )

    # Assert
    assert_ducklake_catalogs_equal(
        reference_catalog_url,
        catalog_url,
        # TODO: Properly compute `value_count`
        extra_ignored_columns={"ducklake_file_column_stats": ["value_count"]},
    )


# A single bulk insert into a bucket-partitioned table produces one data file per populated
# bucket. `data_file_id` and `row_id_start` are assigned in whatever order each engine happens to
# materialize/finalize those files, which isn't guaranteed to agree between `ducklake-sdk` and the
# reference extension. The values that matter for correctness (`record_count`, per-file min/max
# stats, and `partition_value`) are still compared.
_BUCKET_PARTITION_IGNORED_COLUMNS = {
    "ducklake_data_file": ["data_file_id", "row_id_start"],
    "ducklake_file_partition_value": ["data_file_id"],
    # TODO: Properly compute `value_count`
    "ducklake_file_column_stats": ["value_count", "data_file_id"],
}


_TIMESTAMP_STATS_IGNORED_COLUMNS = {
    "ducklake_table_column_stats": ["min_value", "max_value"],
    "ducklake_file_column_stats": ["min_value", "max_value"],
}


def _merge_ignored_columns(
    *ignored_columns: Mapping[str, Sequence[str]],
) -> dict[str, list[str]]:
    result: dict[str, list[str]] = {}
    for mapping in ignored_columns:
        for table_name, columns in mapping.items():
            result.setdefault(table_name, []).extend(columns)
    return result


@pytest.mark.differential
@pytest.mark.parametrize(
    ("ducklake_dtype", "sql_type", "values", "to_sql_literal", "extra_ignored_columns"),
    [
        pytest.param(dl.Int64(), "BIGINT", list(range(100)), str, {}, id="int64"),
        pytest.param(
            dl.Varchar(),
            "VARCHAR",
            [f"item-{i}" for i in range(100)],
            lambda v: f"'{v}'",
            # NOTE: Polars truncates string statistics without recording whether they are exact,
            #  hence, `ducklake-sdk` must consider them inexact.
            {
                "ducklake_table_column_stats": ["min_is_exact", "max_is_exact"],
                "ducklake_file_column_stats": ["min_is_exact", "max_is_exact"],
            },
            id="varchar",
        ),
        pytest.param(
            dl.Boolean(),
            "BOOLEAN",
            [i % 2 == 0 for i in range(100)],
            lambda v: "TRUE" if v else "FALSE",
            {},
            id="boolean",
        ),
        pytest.param(
            dl.Date(),
            "DATE",
            [dt.date(2020, 1, 1) + dt.timedelta(days=i) for i in range(100)],
            lambda v: f"DATE '{v.isoformat()}'",
            {},
            id="date",
        ),
        pytest.param(
            dl.Timestamp("microseconds"),
            "TIMESTAMP",
            [dt.datetime(2020, 1, 1) + dt.timedelta(minutes=i) for i in range(100)],
            lambda v: f"TIMESTAMP '{v.isoformat(sep=' ')}'",
            # TODO: `ducklake-sdk` formats `Timestamp` stats as RFC3339 (with a `+00:00` offset),
            #  while the reference extension formats them without an offset (`'2020-01-01
            #  00:00:00'`).
            {
                "ducklake_table_column_stats": ["min_value", "max_value"],
                "ducklake_file_column_stats": ["min_value", "max_value"],
            },
            id="timestamp",
        ),
        pytest.param(
            dl.Float64(),
            "DOUBLE",
            [i + 0.5 for i in range(100)],
            repr,
            # TODO: `contains_nan` is never actually computed by `ducklake-sdk` (always `None`),
            #  in both the in-memory-Arrow and read-Parquet-footer statistics paths.
            {
                "ducklake_table_column_stats": ["contains_nan"],
                "ducklake_file_column_stats": ["contains_nan"],
            },
            id="float64",
        ),
    ],
)
def test_match_reference_write_bucket_partition(
    ducklake: dl.Ducklake,
    catalog_url: str,
    reference_catalog_url: str,
    reference_duckdb_connection: duckdb.DuckDBPyConnection,
    ducklake_dtype: dl.DataType,
    sql_type: str,
    values: list,
    to_sql_literal: Callable[[object], str],
    extra_ignored_columns: dict[str, list[str]],
) -> None:
    # Arrange
    # No hand-picked bucket ids here: both sides hash the *same* values with their own
    # implementation, so any mismatch in `ducklake-sdk`'s bucket hash shows up as a difference in
    # the resulting partition values/file layout, without us needing to precompute anything.
    table = ducklake.create_table("test", {"x": ducklake_dtype})
    table.update_partitioning(
        dl.Partitioning(dl.PartitionColumn("x", transform="bucket", num_buckets=8))
    )
    reference_duckdb_connection.execute(f"CREATE TABLE test (x {sql_type})")
    reference_duckdb_connection.execute("ALTER TABLE test SET PARTITIONED BY (bucket(8, x))")

    # Act
    pl_dtype = pl.Schema(dl.Schema({"x": ducklake_dtype}))["x"]
    table.sink_polars(pl.LazyFrame({"x": values}, schema={"x": pl_dtype}))
    reference_duckdb_connection.execute(
        "INSERT INTO test VALUES " + ", ".join(f"({to_sql_literal(v)})" for v in values)
    )

    # Assert
    assert_ducklake_catalogs_equal(
        reference_catalog_url,
        catalog_url,
        extra_ignored_columns=_merge_ignored_columns(
            _BUCKET_PARTITION_IGNORED_COLUMNS, extra_ignored_columns
        ),
    )


@pytest.mark.differential
def test_match_reference_write_inline(
    ducklake: dl.Ducklake,
    catalog_url: str,
    reference_catalog_url: str,
    reference_duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    # Act
    ducklake.create_table("test", {"x": dl.Int64()})
    table = ducklake.table("test")
    table.write_polars(pl.DataFrame({"x": [1, 2, 3]}))

    reference_duckdb_connection.execute("CREATE TABLE test (x BIGINT)")
    reference_duckdb_connection.execute("INSERT INTO test VALUES (1), (2), (3)")

    # Assert
    assert_ducklake_catalogs_equal(reference_catalog_url, catalog_url)


@pytest.mark.differential
@pytest.mark.requires_spec(">=1.1")
@pytest.mark.parametrize("transform", ["epoch_year", "epoch_month", "epoch_day", "epoch_hour"])
def test_match_reference_write_epoch_partition(
    ducklake: dl.Ducklake,
    catalog_url: str,
    reference_catalog_url: str,
    reference_duckdb_connection: duckdb.DuckDBPyConnection,
    transform: _EpochPartitionTransform,
) -> None:
    # Arrange
    values = [dt.date(1969, 12, 31), dt.date(1970, 1, 1), dt.date(2024, 2, 29)]
    ducklake.set_metadata(data_inlining_row_limit=0)
    table = ducklake.create_table("test", {"x": dl.Date()})
    table.update_partitioning(dl.Partitioning(dl.PartitionColumn("x", transform=transform)))
    reference_duckdb_connection.execute(
        "CALL my_ducklake.set_option('data_inlining_row_limit', 0)"
    )
    reference_duckdb_connection.execute("CREATE TABLE test (x DATE)")
    reference_duckdb_connection.execute(f"ALTER TABLE test SET PARTITIONED BY ({transform}(x))")

    # Act
    table.sink_polars(pl.LazyFrame({"x": values}))
    reference_duckdb_connection.execute(
        "INSERT INTO test VALUES " + ", ".join(f"(DATE '{v.isoformat()}')" for v in values)
    )

    # Assert
    assert_ducklake_catalogs_equal(
        reference_catalog_url,
        catalog_url,
        extra_ignored_columns=_BUCKET_PARTITION_IGNORED_COLUMNS,
    )


@pytest.mark.differential
@pytest.mark.requires_spec(">=1.1")
def test_match_reference_write_null_type(
    request: pytest.FixtureRequest,
    ducklake: dl.Ducklake,
    catalog_url: str,
    reference_catalog_url: str,
    reference_duckdb_connection: duckdb.DuckDBPyConnection,
    reference_data_inlining_row_limit: int,
) -> None:
    # Arrange
    reason = (
        "Polars exports null arrays with a buffer that Arrow-rs rejects."
        if reference_data_inlining_row_limit > 0
        else "Polars ignores Parquet's UNKNOWN logical type."
    )
    request.applymarker(pytest.mark.xfail(reason=reason, strict=True))
    ducklake.set_metadata(data_inlining_row_limit=reference_data_inlining_row_limit)
    table = ducklake.create_table("test", {"n": dl.Null()})
    reference_duckdb_connection.execute('CREATE TABLE test (n "NULL")')
    data = pl.DataFrame({"n": [None] * 3})

    # Act
    table.write_polars(data)
    reference_duckdb_connection.execute("INSERT INTO test VALUES (NULL), (NULL), (NULL)")

    # Assert
    assert_ducklake_catalogs_equal(
        reference_catalog_url,
        catalog_url,
        # TODO: Properly compute `value_count`
        extra_ignored_columns={"ducklake_file_column_stats": ["value_count"]},
    )
    with dl.connect(reference_catalog_url) as reference_ducklake:
        assert_frame_equal(reference_ducklake.table("test").read_polars(), data)


@pytest.mark.differential
@pytest.mark.requires_spec(">=1.1")
@pytest.mark.parametrize(
    ("ducklake_dtype", "sql_type", "values", "sql_values", "extra_ignored_columns"),
    [
        pytest.param(
            dl.Time("nanoseconds"),
            "TIME_NS",
            [45_296_123_456_789, 3_723_000_000_001],
            "('12:34:56.123456789', ['12:34:56.123456789', '01:02:03.000000001']), "
            "('01:02:03.000000001', [NULL]), (NULL, NULL)",
            {},
            id="time_ns",
        ),
        pytest.param(
            dl.TimestampTz("nanoseconds"),
            "TIMESTAMPTZ_NS",
            [1_704_164_645_123_456_789, 1],
            "('2024-01-02 03:04:05.123456789+00', "
            "['2024-01-02 03:04:05.123456789+00', '1970-01-01 00:00:00.000000001+00']), "
            "('1970-01-01 00:00:00.000000001+00', [NULL]), (NULL, NULL)",
            # TODO: Format timestamps like DuckDB rather than as RFC 3339 strings
            {**_TIMESTAMP_STATS_IGNORED_COLUMNS, "ducklake_inlined_data_1_1": ["x", "l"]},
            id="timestamptz_ns",
        ),
    ],
)
def test_match_reference_write_nanosecond_types(
    ducklake: dl.Ducklake,
    catalog_url: str,
    reference_catalog_url: str,
    reference_duckdb_connection: duckdb.DuckDBPyConnection,
    reference_data_inlining_row_limit: int,
    ducklake_dtype: dl.DataType,
    sql_type: str,
    values: list[int],
    sql_values: str,
    extra_ignored_columns: dict[str, list[str]],
) -> None:
    # Arrange
    ducklake.set_metadata(data_inlining_row_limit=reference_data_inlining_row_limit)
    table = ducklake.create_table("test", {"x": ducklake_dtype, "l": dl.List(ducklake_dtype)})
    reference_duckdb_connection.execute(f"CREATE TABLE test (x {sql_type}, l {sql_type}[])")

    data = pl.DataFrame({"x": [*values, None], "l": [values, [None], None]}).cast(
        pl.Schema(table.schema)
    )

    # Act
    table.write_polars(data)
    reference_duckdb_connection.execute(f"INSERT INTO test VALUES {sql_values}")

    # Assert
    assert_ducklake_catalogs_equal(
        reference_catalog_url,
        catalog_url,
        extra_ignored_columns=_merge_ignored_columns(
            # TODO: Properly compute `value_count`
            {"ducklake_file_column_stats": ["value_count"]},
            extra_ignored_columns,
        ),
    )
    with dl.connect(reference_catalog_url) as reference_ducklake:
        assert_frame_equal(reference_ducklake.table("test").read_polars(), data)


@pytest.mark.differential
def test_match_reference_write_skip_stats_columns(
    ducklake: dl.Ducklake,
    catalog_url: str,
    reference_catalog_url: str,
    reference_duckdb_connection: duckdb.DuckDBPyConnection,
    reference_data_inlining_row_limit: int,
) -> None:
    # Arrange
    ducklake.set_metadata(data_inlining_row_limit=reference_data_inlining_row_limit)
    table = ducklake.create_table(
        "test",
        {
            "x": dl.Int64(),
            "y": dl.Float64(),
            "s": dl.Struct({"a": dl.Int64(), "b": dl.Int64()}),
        },
    )
    table.write_polars(pl.DataFrame({"x": [1], "y": [1.5], "s": [{"a": 1, "b": 2}]}))
    table.set_metadata(skip_stats_columns=["y", "s"])

    reference_duckdb_connection.execute(
        "CREATE TABLE test (x BIGINT, y DOUBLE, s STRUCT(a BIGINT, b BIGINT))"
    )
    reference_duckdb_connection.execute("INSERT INTO test VALUES (1, 1.5, {'a': 1, 'b': 2})")
    reference_duckdb_connection.execute(
        "CALL my_ducklake.set_option('skip_stats_columns', ['y', 's'], table_name => 'test')"
    )

    # Act
    table.write_polars(
        pl.DataFrame({"x": [2, 3], "y": [float("nan"), None], "s": [{"a": 5, "b": 6}, None]})
    )
    reference_duckdb_connection.execute(
        "INSERT INTO test VALUES (2, 'nan'::DOUBLE, {'a': 5, 'b': 6}), (3, NULL, NULL)"
    )

    # Assert
    assert_ducklake_catalogs_equal(
        reference_catalog_url,
        catalog_url,
        extra_ignored_columns={
            # TODO: Properly compute `value_count` and `contains_nan` for data files
            "ducklake_file_column_stats": ["value_count", "contains_nan"],
        },
    )


@pytest.mark.differential
@pytest.mark.skip_config(catalog="mysql", reason="Data inlining is not yet supported for MySQL.")
@pytest.mark.parametrize(
    ("columns", "values"),
    [
        pytest.param(
            "v VARIANT, l VARIANT[]",
            "(42::VARIANT, [1::VARIANT, 'a'::VARIANT]), (NULL, NULL), "
            "({'k': [1, 2], 'z': 'a'}::VARIANT, [])",
            marks=pytest.mark.requires_spec(">=1.1"),
            id="variant",
        ),
        pytest.param(
            "s STRUCT(a VARIANT, b BIGINT), m MAP(VARCHAR, VARIANT)",
            "({'a': {'k': 1}::VARIANT, 'b': 1}, MAP {'x': 'y'::VARIANT}), (NULL, NULL), "
            "({'a': NULL, 'b': 2}, MAP {})",
            marks=pytest.mark.requires_spec(">=1.1"),
            id="nested-variant",
        ),
        pytest.param(
            "b BLOB[], s VARCHAR[], m MAP(VARCHAR, BLOB)",
            "(['[a'::BLOB, ' b ', 'NULL', '', '\\x00it''s\\x5C', NULL], "
            "['[a', ' b ', 'NULL', '', 'it''s', NULL], MAP {'NULL': 'x', '{k}': NULL}), "
            "(NULL, NULL, NULL), ([], [], MAP {})",
            id="nested-special-values",
        ),
        pytest.param(
            "s VARCHAR, d DOUBLE",
            "('NULL', NULL), (NULL, 'nan'), ('x', 1.5)",
            id="special-values",
        ),
    ],
)
def test_match_reference_write_inline_reference_data(
    ducklake: dl.Ducklake,
    catalog_url: str,
    reference_catalog_url: str,
    reference_duckdb_connection: duckdb.DuckDBPyConnection,
    columns: str,
    values: str,
) -> None:
    # Arrange
    reference_duckdb_connection.execute(f"CREATE TABLE test ({columns})")
    reference_duckdb_connection.execute(f"INSERT INTO test VALUES {values}")
    with dl.connect(reference_catalog_url) as reference_ducklake:
        reference_table = reference_ducklake.table("test")
        data = reference_table.read_polars()
        table = ducklake.create_table("test", reference_table.schema)

    # Act
    table.write_polars(data)

    # Assert
    assert_ducklake_catalogs_equal(
        reference_catalog_url,
        catalog_url,
        # NOTE: DuckLake no longer records bounds of variants but the reference extension still
        #  records bounds of their text representation.
        extra_ignored_columns={
            "ducklake_table_column_stats": [
                "min_value",
                "max_value",
                "min_is_exact",
                "max_is_exact",
            ]
        },
    )
    assert table.scan().inline_data
    assert table.read_polars().equals(data)
