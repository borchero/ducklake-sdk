from pathlib import Path

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from polars.testing import assert_frame_equal

import ducklake as dl
from ducklake._native import format_qualified_name

pytestmark = pytest.mark.skip_config(
    catalog="mysql", reason="The DuckDB MySQL connector is unreliable."
)


@pytest.fixture()
def table_name(random_schema_name: str, random_table_name: str) -> dl.QualifiedName:
    return (random_schema_name, random_table_name)


@pytest.fixture()
def table_sql(table_name: dl.QualifiedName) -> str:
    return format_qualified_name(table_name)


@pytest.fixture()
def conn(shared_ducklake: dl.Ducklake, table_name: dl.QualifiedName) -> duckdb.DuckDBPyConnection:
    """DuckDB connection to `shared_ducklake` that writes all data of the (newly created) schema
    of `table_name` to files.

    The option is set via DuckDB as its connection does not observe options set via the SDK
    after it has been opened.
    """
    conn = shared_ducklake._duckdb_connection
    schema = table_name[0]
    conn.execute(f"CREATE SCHEMA {format_qualified_name((schema,))}")
    conn.execute(
        "CALL my_ducklake.set_option('data_inlining_row_limit', 0, schema => ?)", [schema]
    )
    return conn


def _add_data_files(
    conn: duckdb.DuckDBPyConnection, table_name: dl.QualifiedName, path: Path
) -> None:
    conn.execute(
        "CALL ducklake_add_data_files('my_ducklake', ?, ?, schema => ?)",
        [table_name[-1], str(path), table_name[0]],
    )


@pytest.fixture()
def hive_files(
    conn: duckdb.DuckDBPyConnection,
    table_name: dl.QualifiedName,
    tmp_path: Path,
    request: pytest.FixtureRequest,
    table_sql: str,
) -> list[Path]:
    """Files of the table `table_name` that share a name mapping but differ in the Hive
    partition `part`.

    The type of `part` and the names of its directories may be given as parameter.
    """
    dtype, values = getattr(request, "param", ("VARCHAR", ["a", "b", "NULL"]))
    conn.execute(f"CREATE TABLE {table_sql} (id BIGINT, part {dtype})")
    conn.execute(f"ALTER TABLE {table_sql} SET PARTITIONED BY (part)")
    paths = []
    for i, value in enumerate(values):
        path = tmp_path / f"part={value}" / "data.parquet"
        path.parent.mkdir()
        conn.execute(f"COPY (SELECT {i}::BIGINT AS id) TO '{path}' (FORMAT PARQUET)")
        _add_data_files(conn, table_name, path)
        paths.append(path)
    return paths


def test_read_name_mapping(
    shared_ducklake: dl.Ducklake,
    conn: duckdb.DuckDBPyConnection,
    table_name: dl.QualifiedName,
    tmp_path: Path,
    table_sql: str,
) -> None:
    # Arrange
    path = tmp_path / "region=a%20b" / "data.parquet"
    path.parent.mkdir()
    conn.execute(
        f"CREATE TABLE {table_sql} "
        "(id BIGINT, payload STRUCT(x BIGINT, items BIGINT[]), region VARCHAR)"
    )
    conn.execute(f"ALTER TABLE {table_sql} SET PARTITIONED BY (region)")
    conn.execute(f"""
        COPY (
            SELECT i AS ID,
                {{'x': i, 'items': [i]}} AS payload
            FROM range(3) t(i)
        ) TO '{path}' (FORMAT PARQUET)
    """)
    _add_data_files(conn, table_name, path)
    conn.execute(f"ALTER TABLE {table_sql} RENAME id TO key")
    conn.execute(f"ALTER TABLE {table_sql} RENAME payload.x TO value")
    conn.execute(f"ALTER TABLE {table_sql} RENAME region TO area")
    conn.execute(f"ALTER TABLE {table_sql} ADD added BIGINT DEFAULT 42")
    conn.execute(f"DELETE FROM {table_sql} WHERE key = 1")
    table = shared_ducklake.table(table_name)
    expected = conn.sql(f"SELECT * FROM {table_sql} ORDER BY key").pl()

    # Act
    actual = table.read_polars(include_file_paths="path").sort("key")
    constants = table.scan_polars().select("area", "added").collect()

    # Assert
    assert_frame_equal(actual.drop("path"), expected)
    assert_frame_equal(constants, expected.select("area", "added"))
    assert actual["path"].n_unique() == 1
    assert table.scan().data_files[0].name_mapping is not None


@pytest.mark.parametrize(
    ("columns", "directory", "data"),
    [
        # Field IDs in the file must not take precedence over the name mapping.
        (
            "id BIGINT, b BIGINT, a BIGINT",
            "",
            pa.table(
                [pa.array([10]), pa.array([20]), pa.array([30])],
                schema=pa.schema(
                    [
                        pa.field(name, pa.int64(), metadata={b"PARQUET:field_id": field_id})
                        for name, field_id in [("a", b"1"), ("b", b"2"), ("id", b"3")]
                    ]
                ),
            ),
        ),
        # Hive partitions take precedence over columns of the same name in the file.
        ("id BIGINT, region VARCHAR", "region=hive", pa.table({"id": [1], "region": ["file"]})),
        # Fields are renamed at any level of nesting.
        (
            "id BIGINT, s STRUCT(x BIGINT, l STRUCT(y BIGINT)[]), m MAP(VARCHAR, STRUCT(z BIGINT))",
            "",
            pa.table(
                {
                    "ID": [1, 2],
                    "S": [{"X": 1, "L": [{"Y": 2}, None]}, None],
                    "M": pa.array(
                        [[("k", {"Z": 3})], None],
                        type=pa.map_(pa.string(), pa.struct([("Z", pa.int64())])),
                    ),
                }
            ),
        ),
    ],
    ids=["field_ids", "hive_partition_in_file", "nested"],
)
def test_read_by_name(
    shared_ducklake: dl.Ducklake,
    conn: duckdb.DuckDBPyConnection,
    table_name: dl.QualifiedName,
    tmp_path: Path,
    columns: str,
    directory: str,
    data: pa.Table,
    table_sql: str,
) -> None:
    # Arrange
    conn.execute(f"CREATE TABLE {table_sql} ({columns})")
    path = tmp_path / directory / "data.parquet"
    path.parent.mkdir(exist_ok=True)
    pq.write_table(data, path)
    _add_data_files(conn, table_name, path)
    expected = conn.sql(f"SELECT * FROM {table_sql} ORDER BY id").pl()

    # Act
    actual = shared_ducklake.table(table_name).read_polars().sort("id")

    # Assert
    assert_frame_equal(actual, expected)


@pytest.mark.parametrize(
    "hive_files",
    [
        ("BOOLEAN", ["true", "false"]),
        ("BIGINT", ["1", "-2"]),
        ("TIMESTAMP", ["2024-01-31%2012%3A34%3A56", "2025-12-01%2001%3A02%3A03"]),
        ("VARCHAR", ["a%20b", "__HIVE_DEFAULT_PARTITION__", "%4EULL", "NULL"]),
    ],
    indirect=True,
    ids=lambda param: param[0],
)
@pytest.mark.usefixtures("hive_files")
def test_read_typed_hive_partitions(
    shared_ducklake: dl.Ducklake,
    conn: duckdb.DuckDBPyConnection,
    table_name: dl.QualifiedName,
    table_sql: str,
) -> None:
    # Arrange
    expected = conn.sql(f"SELECT * FROM {table_sql} ORDER BY id").pl()

    # Act
    actual = shared_ducklake.table(table_name).read_polars().sort("id")

    # Assert
    assert_frame_equal(actual, expected)


@pytest.mark.parametrize(
    ("predicate", "condition"),
    [
        (pl.col("part").is_null(), "part IS NULL"),
        ((pl.col("part") != "a") & (pl.col("id") > 1), "part != 'a' AND id > 1"),
    ],
)
@pytest.mark.usefixtures("hive_files")
def test_filter_hive_partitions(
    shared_ducklake: dl.Ducklake,
    conn: duckdb.DuckDBPyConnection,
    table_name: dl.QualifiedName,
    predicate: pl.Expr,
    condition: str,
    table_sql: str,
) -> None:
    # Arrange
    expected = conn.sql(f"SELECT * FROM {table_sql} WHERE {condition} ORDER BY id").pl()

    # Act
    actual = shared_ducklake.table(table_name).scan_polars().filter(predicate).sort("id").collect()

    # Assert
    assert_frame_equal(actual, expected)
