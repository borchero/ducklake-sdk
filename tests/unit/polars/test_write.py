import datetime as dt
from typing import Any
from zoneinfo import ZoneInfo

import polars as pl
import polars.exceptions as plexc
import pytest
import sqlalchemy as sa
from polars.testing import assert_frame_equal

import ducklake as dl
from ducklake.typedefs import _ParamLessPartitionTransform


def test_sink_parquet(
    shared_ducklake: dl.Ducklake, random_table_name: str, shared_catalog_engine: sa.Engine
) -> None:
    # Arrange
    table = shared_ducklake.create_table(random_table_name, {"x": dl.Int64(), "y": dl.Varchar()})
    lf = pl.LazyFrame({"x": range(100), "y": ["foo"] * 100})

    # Act
    table.sink_polars(lf)

    # Assert
    # -- Basics
    scan_result = table.scan()
    assert len(scan_result.data_files) == 1
    assert len(scan_result.inline_data) == 0

    # -- Data file stats
    data_file = scan_result.data_files[0]
    assert len(data_file.delete_files) == 0
    assert data_file.inline_deletes is None
    assert data_file.statistics.num_rows == 100
    assert data_file.statistics.column_stats[1].min_value == 0
    assert data_file.statistics.column_stats[1].max_value == 99
    assert data_file.statistics.column_stats[1].null_count == 0
    assert data_file.statistics.column_stats[2].min_value == "foo"
    assert data_file.statistics.column_stats[2].max_value == "foo"
    assert data_file.statistics.column_stats[2].null_count == 0
    assert data_file.statistics.file_size_bytes is not None
    assert data_file.statistics.footer_size_bytes is not None
    assert data_file.statistics.file_size_bytes > data_file.statistics.footer_size_bytes > 0

    # -- Data itself
    assert_frame_equal(
        lf,
        pl.scan_parquet(
            data_file.path, storage_options=shared_ducklake._storage_options.to_dict()
        ),
    )

    # -- Table stats
    table_stats = read_table_stats(shared_catalog_engine, random_table_name)
    assert table_stats["record_count"] == 100
    assert table_stats["next_row_id"] == 100
    assert table_stats["file_size_bytes"] == data_file.statistics.file_size_bytes

    # -- Table column stats
    table_column_stats = read_table_column_stats(shared_catalog_engine, random_table_name)
    assert table_column_stats[1]["min_value"] == "0"
    assert table_column_stats[1]["max_value"] == "99"
    assert not table_column_stats[1]["contains_null"]
    assert table_column_stats[2]["min_value"] == "foo"
    assert table_column_stats[2]["max_value"] == "foo"
    assert not table_column_stats[2]["contains_null"]


def test_write_parquet(shared_ducklake: dl.Ducklake, random_table_name: str) -> None:
    # Arrange
    table = shared_ducklake.create_table(random_table_name, {"x": dl.Int64(), "y": dl.Varchar()})
    num_rows = table.metadata["data_inlining_row_limit"] * 2
    df = pl.DataFrame({"x": range(num_rows), "y": ["foo"] * num_rows})

    # Act
    table.write_polars(df)

    # Assert
    roundtrip_df = table.read_polars()
    assert_frame_equal(df, roundtrip_df)


@pytest.mark.parametrize(
    "eager",
    [
        pytest.param(False, id="lazy"),
        pytest.param(
            True,
            marks=pytest.mark.skip_config(
                catalog="mysql", reason="Data inlining is not yet supported for MySQL."
            ),
            id="eager",
        ),
    ],
)
@pytest.mark.parametrize(
    ("ducklake_dtype", "source_dtype", "expected_dtype"),
    [
        pytest.param(
            dl.TimestampTz(),
            pl.Datetime("us", "Europe/Berlin"),
            pl.Datetime("us", "UTC"),
            id="timezone",
        ),
        pytest.param(
            dl.TimestampTz(),
            pl.Datetime("ms", "UTC"),
            pl.Datetime("us", "UTC"),
            id="timezone-aware-precision",
        ),
        pytest.param(
            dl.Timestamp("microseconds"),
            pl.Datetime("ms"),
            pl.Datetime("us"),
            id="timezone-naive-precision",
        ),
        pytest.param(
            dl.TimestampTz(),
            pl.Datetime("ms"),
            None,
            id="missing-timezone",
        ),
    ],
)
def test_write_matches_timestamp_schema(
    shared_ducklake: dl.Ducklake,
    random_table_name: str,
    eager: bool,
    ducklake_dtype: dl.DataType,
    source_dtype: pl.Datetime,
    expected_dtype: pl.Datetime | None,
) -> None:
    # Arrange
    table = shared_ducklake.create_table(random_table_name, {"x": ducklake_dtype})
    df = pl.DataFrame(
        {
            "x": pl.datetime_range(
                dt.datetime(2024, 3, 31, 1),
                dt.datetime(2024, 3, 31, 4),
                interval="1h",
                time_unit=source_dtype.time_unit,
                time_zone=source_dtype.time_zone,
                eager=True,
            )
        }
    )

    # Act
    error: plexc.SchemaError | None = None
    try:
        if eager:
            table.write_polars(df)
        else:
            table.sink_polars(df.lazy())
    except plexc.SchemaError as exc:
        error = exc

    # Assert
    if expected_dtype is None:
        assert error is not None
    else:
        assert error is None
        expected = df.with_columns(pl.col("x").cast(expected_dtype))
        assert_frame_equal(expected, table.read_polars())


@pytest.mark.parametrize(
    "eager",
    [
        pytest.param(False, id="lazy"),
        pytest.param(
            True,
            marks=pytest.mark.skip_config(
                catalog="mysql", reason="Data inlining is not yet supported for MySQL."
            ),
            id="eager",
        ),
    ],
)
def test_write_matches_nested_timestamp_schema(
    shared_ducklake: dl.Ducklake, random_table_name: str, eager: bool
) -> None:
    # Arrange
    ducklake_dtype = dl.Struct(
        {"events": dl.List(dl.Struct({"at": dl.TimestampTz(), "value": dl.Int64()}))}
    )
    table = shared_ducklake.create_table(
        random_table_name,
        {"x": ducklake_dtype},
    )
    source_dtype = pl.Struct(
        {
            "events": pl.List(
                pl.Struct(
                    {
                        "at": pl.Datetime("ms", "Europe/Berlin"),
                        "value": pl.Int64,
                    }
                )
            )
        }
    )
    df = pl.DataFrame(
        {
            "x": pl.Series(
                [
                    {
                        "events": [
                            {
                                "at": dt.datetime(
                                    2024, 3, 31, 1, tzinfo=ZoneInfo("Europe/Berlin")
                                ),
                                "value": 1,
                            }
                        ]
                    },
                    {"events": []},
                ],
                dtype=source_dtype,
            )
        }
    )

    # Act
    if eager:
        table.write_polars(df)
    else:
        table.sink_polars(df.lazy())

    # Assert
    expected_dtype = pl.Schema(table.schema)["x"]
    expected = df.with_columns(pl.col("x").cast(expected_dtype))
    assert_frame_equal(expected, table.read_polars())


@pytest.mark.skip_config(catalog="mysql", reason="Data inlining is not yet supported for MySQL.")
def test_write_parquet_inline(
    shared_ducklake: dl.Ducklake, random_table_name: str, shared_catalog_engine: sa.Engine
) -> None:
    # Arrange
    table = shared_ducklake.create_table(random_table_name, {"x": dl.Int64(), "y": dl.Varchar()})
    num_rows = table.metadata["data_inlining_row_limit"]
    df = pl.DataFrame({"x": range(num_rows), "y": ["foo"] * num_rows})

    # Act
    table.write_polars(df)

    # Assert
    # -- Basics
    scan_result = table.scan()
    assert len(scan_result.data_files) == 0
    assert len(scan_result.inline_data) == 1

    # -- Data itself
    assert_frame_equal(df, pl.DataFrame(scan_result.inline_data[0]))

    # -- Table stats
    table_stats = read_table_stats(shared_catalog_engine, random_table_name)
    assert table_stats["record_count"] == num_rows
    assert table_stats["next_row_id"] == num_rows
    assert table_stats["file_size_bytes"] == 0

    # -- Table column stats
    table_column_stats = read_table_column_stats(shared_catalog_engine, random_table_name)
    assert table_column_stats[1]["min_value"] == "0"
    assert table_column_stats[1]["max_value"] == f"{num_rows - 1}"
    assert not table_column_stats[1]["contains_null"]
    assert table_column_stats[2]["min_value"] == "foo"
    assert table_column_stats[2]["max_value"] == "foo"
    assert not table_column_stats[2]["contains_null"]


@pytest.fixture(
    params=[
        0,
        pytest.param(
            10,
            marks=pytest.mark.skip_config(
                catalog="mysql", reason="Data inlining is not yet supported for MySQL."
            ),
        ),
    ],
    ids=["inlining-disabled", "inlining-enabled"],
)
def data_inlining_row_limit(request: pytest.FixtureRequest) -> int:
    return request.param


_POLARS_NULL_EXPORT_XFAIL = pytest.mark.xfail(
    reason="Polars exports null arrays with a buffer that Arrow-rs rejects.", strict=True
)


@pytest.mark.requires_spec(">=1.1")
@pytest.mark.parametrize(
    ("schema", "data", "xfail_inlined"),
    [
        pytest.param(
            {
                "x": dl.Int64(),
                "n": dl.Null(),
                "l": dl.List(dl.Null()),
                "s": dl.Struct({"n": dl.Null(), "i": dl.Int64()}),
            },
            {
                "x": [1, 2],
                "n": [None, None],
                "l": [[None, None], None],
                "s": [{"n": None, "i": 1}, None],
            },
            True,
            id="null",
        ),
        pytest.param(
            {
                "x": dl.Int64(),
                "t": dl.Time("nanoseconds"),
                "tz": dl.TimestampTz("nanoseconds"),
                "l": dl.List(dl.Time("nanoseconds")),
                "s": dl.Struct({"tz": dl.TimestampTz("nanoseconds")}),
            },
            {
                "x": [1, 2],
                "t": [45_296_123_456_789, None],
                "tz": [1_704_164_645_123_456_789, None],
                "l": [[1, None], None],
                "s": [{"tz": 7}, None],
            },
            False,
            id="nanosecond",
        ),
    ],
)
def test_write_polars_v11_types(
    request: pytest.FixtureRequest,
    shared_ducklake: dl.Ducklake,
    random_table_name: str,
    data_inlining_row_limit: int,
    schema: dict[str, dl.DataType],
    data: dict[str, list[Any]],
    xfail_inlined: bool,
) -> None:
    # Arrange
    if xfail_inlined and data_inlining_row_limit > 0:
        request.applymarker(_POLARS_NULL_EXPORT_XFAIL)
    table = shared_ducklake.create_table(random_table_name, schema)
    table.set_metadata(data_inlining_row_limit=data_inlining_row_limit)
    df = pl.DataFrame(data).cast(pl.Schema(table.schema))

    # Act
    table.write_polars(df)

    # Assert
    assert_frame_equal(table.read_polars().sort("x"), df)


def test_write_polars_truncates_nanosecond_times(
    shared_ducklake: dl.Ducklake, random_table_name: str, data_inlining_row_limit: int
) -> None:
    # Arrange
    table = shared_ducklake.create_table(
        random_table_name,
        {
            "x": dl.Int64(),
            "t": dl.Time(),
            "l": dl.List(dl.Time()),
            "s": dl.Struct({"t": dl.Time()}),
        },
    )
    table.set_metadata(data_inlining_row_limit=data_inlining_row_limit)
    schema = pl.Schema(table.schema)
    df = pl.DataFrame(
        {
            "x": [1, 2],
            "t": [45_296_123_456_789, None],
            "l": [[1_999], None],
            "s": [{"t": 2_999}, {"t": None}],
        }
    ).cast(schema)

    # Act
    table.write_polars(df)

    # Assert
    expected = pl.DataFrame(
        {
            "x": [1, 2],
            "t": [45_296_123_456_000, None],
            "l": [[1_000], None],
            "s": [{"t": 2_000}, {"t": None}],
        }
    ).cast(schema)
    assert_frame_equal(table.read_polars().sort("x"), expected)


@pytest.mark.requires_spec(">=1.1")
def test_read_polars_promoted_null_type(
    request: pytest.FixtureRequest,
    shared_ducklake: dl.Ducklake,
    random_table_name: str,
    data_inlining_row_limit: int,
) -> None:
    # Arrange
    if data_inlining_row_limit > 0:
        request.applymarker(_POLARS_NULL_EXPORT_XFAIL)
    table = shared_ducklake.create_table(random_table_name, {"n": dl.Null()})
    table.set_metadata(data_inlining_row_limit=data_inlining_row_limit)
    table.write_polars(pl.DataFrame({"n": [None, None]}))
    table.update_column_dtype("n", dl.Varchar())

    # Act
    df = table.read_polars()

    # Assert
    assert_frame_equal(df, pl.DataFrame({"n": [None, None]}, schema={"n": pl.String}))


# ------------------------------------------ PARTITIONS ----------------------------------------- #


def test_sink_parquet_partition(shared_ducklake: dl.Ducklake, random_table_name: str) -> None:
    # Arrange
    table = shared_ducklake.create_table(
        random_table_name, {"x": dl.Int64(), "y": dl.Varchar()}, partition_by="x"
    )
    lf = pl.LazyFrame({"x": [1, 1, 1, 2, 2, 3], "y": ["foo"] * 6})

    # Act
    table.sink_polars(lf)
    lf_roundtrip = table.scan_polars()

    # Assert
    scan_result = table.scan()
    assert len(scan_result.data_files) == 3

    data_file_1 = [f for f in scan_result.data_files if f.statistics.num_rows == 3][0]
    assert data_file_1.statistics.column_stats[1].min_value == 1
    assert data_file_1.statistics.column_stats[1].max_value == 1

    data_file_2 = [f for f in scan_result.data_files if f.statistics.num_rows == 2][0]
    assert data_file_2.statistics.column_stats[1].min_value == 2
    assert data_file_2.statistics.column_stats[1].max_value == 2

    data_file_3 = [f for f in scan_result.data_files if f.statistics.num_rows == 1][0]
    assert data_file_3.statistics.column_stats[1].min_value == 3
    assert data_file_3.statistics.column_stats[1].max_value == 3

    assert_frame_equal(lf, lf_roundtrip, check_row_order=False)


@pytest.mark.parametrize(
    ("transform", "num_data_files"),
    [
        ("year", 2),
        ("month", 3),
        ("day", 4),
        ("hour", 1),
        pytest.param(
            "epoch_day",
            4,
            marks=pytest.mark.requires_spec(">=1.1"),
        ),
    ],
)
def test_sink_parquet_partition_temporal(
    shared_ducklake: dl.Ducklake,
    random_table_name: str,
    transform: _ParamLessPartitionTransform,
    num_data_files: int,
) -> None:
    # Arrange
    table = shared_ducklake.create_table(
        random_table_name,
        {"x": dl.Timestamp()},
        partition_by=dl.PartitionColumn("x", transform=transform),
    )
    lf = pl.LazyFrame(
        {
            "x": [
                dt.datetime(2020, 1, 1),
                dt.datetime(2020, 1, 2),
                dt.datetime(2021, 2, 3),
                dt.datetime(2021, 3, 4),
            ]
        }
    )

    # Act
    table.sink_polars(lf)
    lf_roundtrip = table.scan_polars()

    # Assert
    scan_result = table.scan()
    assert len(scan_result.data_files) == num_data_files
    assert_frame_equal(lf, lf_roundtrip, check_row_order=False)


# ------------------------------------------- DEFAULTS ------------------------------------------ #


def test_sink_parquet_default(shared_ducklake: dl.Ducklake, random_table_name: str) -> None:
    # Arrange
    table = shared_ducklake.create_table(
        random_table_name,
        [
            dl.Column("x", dl.Int64(), default_value=10),
            dl.Column("y", dl.Varchar(), default_value="foo"),
        ],
    )
    lf = pl.LazyFrame({"x": [1, 2, None], "y": [None, "3", "4"]})

    # Act
    table.sink_polars(lf)
    actual = table.scan_polars()

    # Assert
    expected = pl.LazyFrame({"x": [1, 2, 10], "y": ["foo", "3", "4"]})
    assert_frame_equal(expected, actual)


def test_sink_parquet_default_struct(shared_ducklake: dl.Ducklake, random_table_name: str) -> None:
    # Arrange
    table = shared_ducklake.create_table(
        random_table_name,
        [
            dl.Column(
                "y",
                dl.Struct(
                    [
                        dl.Column("a", dl.Varchar()),
                        dl.Column("b", dl.Int64(), default_value=20),
                    ]
                ),
            ),
        ],
    )
    lf = pl.LazyFrame({"y": [{"a": "a1", "b": 1}, {"a": "a2", "b": None}, {"a": None, "b": 10}]})

    # Act
    table.sink_polars(lf)
    actual = table.scan_polars()

    # Assert
    expected = pl.LazyFrame(
        {"y": [{"a": "a1", "b": 1}, {"a": "a2", "b": 20}, {"a": None, "b": 10}]}
    )
    assert_frame_equal(expected, actual)


def test_sink_parquet_default_list(shared_ducklake: dl.Ducklake, random_table_name: str) -> None:
    # Arrange
    table = shared_ducklake.create_table(
        random_table_name,
        [dl.Column("y", dl.List(dl.Column("element", dl.Int64(), default_value=5)))],
    )
    lf = pl.LazyFrame({"y": [[1, 2, None], [None, 3, 4], None]})

    # Act
    table.sink_polars(lf)
    actual = table.scan_polars()

    # Assert
    expected = pl.LazyFrame({"y": [[1, 2, 5], [5, 3, 4], None]})
    assert_frame_equal(expected, actual)


@pytest.mark.skip_config(catalog="mysql", reason="Data inlining is not yet supported for MySQL.")
def test_write_parquet_default_list(shared_ducklake: dl.Ducklake, random_table_name: str) -> None:
    # Arrange
    table = shared_ducklake.create_table(
        random_table_name,
        [dl.Column("y", dl.List(dl.Column("element", dl.Int64(), default_value=5)))],
    )
    df = pl.DataFrame({"y": [[1, 2, None], [None, 3, 4], None]})

    # Act
    table.write_polars(df)
    actual = table.scan_polars()

    # Assert
    expected = pl.LazyFrame({"y": [[1, 2, 5], [5, 3, 4], None]})
    assert_frame_equal(expected, actual)


# --------------------------------------- ENUM / CATEGORICAL ------------------------------------ #


def test_sink_parquet_enum(shared_ducklake: dl.Ducklake, random_table_name: str) -> None:
    # Arrange
    schema = pl.Schema({"x": pl.Enum(["a", "b", "c"]), "y": pl.Int64()})
    table = shared_ducklake.create_table(random_table_name, dl.Schema(schema))
    lf = pl.LazyFrame({"x": ["a", "b", "c", "a"], "y": [1, 2, 3, 4]}, schema=schema)

    # Act
    table.sink_polars(lf)
    actual = table.scan_polars()

    # Assert
    assert actual.collect_schema()["x"] == pl.Enum(["a", "b", "c"])
    assert_frame_equal(lf, actual)


@pytest.mark.parametrize("physical_dtype", [pl.UInt8(), pl.UInt16(), pl.UInt32()])
def test_sink_parquet_categorical(
    shared_ducklake: dl.Ducklake,
    random_table_name: str,
    physical_dtype: pl.DataType,
    request: pytest.FixtureRequest,
) -> None:
    # Arrange
    dtype = pl.Categorical(pl.Categories(request.node.name, physical=physical_dtype))
    schema = pl.Schema({"x": dtype, "y": pl.Int64()})
    table = shared_ducklake.create_table(random_table_name, dl.Schema(schema))
    lf = pl.LazyFrame({"x": ["a", "b", "c", "a"], "y": [1, 2, 3, 4]}, schema=schema)

    # Act
    table.sink_polars(lf)
    actual = table.scan_polars()

    # Assert
    assert actual.collect_schema()["x"] == dtype
    assert_frame_equal(lf, actual)


@pytest.mark.parametrize("dtype", [pl.Enum(["a", "b", "c"]), pl.Categorical()])
def test_write_parquet_inline_panics(
    shared_ducklake: dl.Ducklake, random_table_name: str, dtype: pl.DataType
) -> None:
    # Arrange
    schema = pl.Schema({"x": dtype, "y": pl.Int64()})
    table = shared_ducklake.create_table(random_table_name, dl.Schema(schema))
    df = pl.DataFrame({"x": ["a", "b", "c"], "y": range(3)}, schema=schema)

    # Act
    with pytest.raises(ValueError, match="not yet supported"):
        table.write_polars(df)


# ------------------------------------------ MANY FILES ----------------------------------------- #


def test_sink_many_tiny_files(shared_ducklake: dl.Ducklake, random_table_name: str) -> None:
    """This test is meant to verify that inserting into a table succeeds when the number of file
    column stats causes a naïve query to fail due to exceeding the maximum number of bind
    parameters.
    """
    # Arrange
    num_columns = 100
    num_files = 100_000 // num_columns
    table = shared_ducklake.create_table(
        random_table_name, {f"c{i}": dl.Int64() for i in range(num_columns)}
    )
    # Force one tiny file per row by minimizing the row group size and the target file size.
    table.set_metadata(parquet_row_group_size=1, target_file_size=1)
    lf = pl.LazyFrame({f"c{i}": range(num_files) for i in range(num_columns)})

    # Act
    table.sink_polars(lf)

    # Assert
    scan_result = table.scan()
    assert len(scan_result.data_files) == num_files
    assert_frame_equal(lf, table.scan_polars(), check_row_order=False)


# ----------------------------------------------------------------------------------------------- #
#                                              UTILS                                              #
# ----------------------------------------------------------------------------------------------- #


def read_table_stats(engine: sa.Engine, table: str) -> dict[str, Any]:
    query = f"""
        SELECT ducklake_table_stats.*
        FROM ducklake_table_stats
        JOIN ducklake_table
            ON ducklake_table_stats.table_id = ducklake_table.table_id
        WHERE ducklake_table.table_name = '{table}'
    """
    with engine.connect() as conn:
        row = conn.execute(sa.text(query)).mappings().first()
        assert row is not None
        return dict(row)


def read_table_column_stats(engine: sa.Engine, table: str) -> dict[int, dict[str, Any]]:
    query = f"""
        SELECT ducklake_table_column_stats.*
        FROM ducklake_table_column_stats
        JOIN ducklake_table
            ON ducklake_table_column_stats.table_id = ducklake_table.table_id
        WHERE ducklake_table.table_name = '{table}'
    """
    with engine.connect() as conn:
        rows = conn.execute(sa.text(query)).mappings().all()
        return {
            row["column_id"]: {k: v for k, v in row.items() if k != "column_id"} for row in rows
        }
