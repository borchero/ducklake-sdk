from pathlib import Path

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from polars.testing import assert_frame_equal

import ducklake as dl

pytestmark = pytest.mark.differential


@pytest.fixture()
def conn(ducklake: dl.Ducklake) -> duckdb.DuckDBPyConnection:
    """DuckDB connection to `ducklake` that writes all data to files."""
    ducklake.set_metadata(data_inlining_row_limit=0)
    return ducklake._duckdb_connection


@pytest.fixture()
def hive_files(
    conn: duckdb.DuckDBPyConnection, tmp_path: Path, request: pytest.FixtureRequest
) -> list[Path]:
    """Files of a table `test` that share a name mapping but differ in the Hive partition `part`.

    The type of `part` and the names of its directories may be given as parameter.
    """
    dtype, values = getattr(request, "param", ("VARCHAR", ["a", "b", "NULL"]))
    conn.execute(f"CREATE TABLE test (id BIGINT, part {dtype})")
    conn.execute("ALTER TABLE test SET PARTITIONED BY (part)")
    paths = []
    for i, value in enumerate(values):
        path = tmp_path / f"part={value}" / "data.parquet"
        path.parent.mkdir()
        conn.execute(f"COPY (SELECT {i}::BIGINT AS id) TO '{path}' (FORMAT PARQUET)")
        conn.execute(f"CALL ducklake_add_data_files('my_ducklake', 'test', '{path}')")
        paths.append(path)
    return paths


def test_read_name_mapping(
    ducklake: dl.Ducklake, conn: duckdb.DuckDBPyConnection, hive_data_path: Path
) -> None:
    # Arrange
    conn.execute(
        "CREATE TABLE test (id BIGINT, payload STRUCT(x BIGINT, items BIGINT[]), region VARCHAR)"
    )
    conn.execute("ALTER TABLE test SET PARTITIONED BY (region)")
    conn.execute(f"""
        COPY (
            SELECT i AS ID,
                {{'x': i, 'items': [i]}} AS payload
            FROM range(3) t(i)
        ) TO '{hive_data_path}' (FORMAT PARQUET)
    """)
    conn.execute(f"CALL ducklake_add_data_files('my_ducklake', 'test', '{hive_data_path}')")
    conn.execute("ALTER TABLE test RENAME id TO key")
    conn.execute("ALTER TABLE test RENAME payload.x TO value")
    conn.execute("ALTER TABLE test RENAME region TO area")
    conn.execute("ALTER TABLE test ADD added BIGINT DEFAULT 42")
    conn.execute("DELETE FROM test WHERE key = 1")
    table = ducklake.table("test")
    expected = conn.execute("SELECT * FROM test ORDER BY key").pl()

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
    ducklake: dl.Ducklake,
    conn: duckdb.DuckDBPyConnection,
    tmp_path: Path,
    columns: str,
    directory: str,
    data: pa.Table,
) -> None:
    # Arrange
    conn.execute(f"CREATE TABLE test ({columns})")
    path = tmp_path / directory / "data.parquet"
    path.parent.mkdir(exist_ok=True)
    pq.write_table(data, path)
    conn.execute(f"CALL ducklake_add_data_files('my_ducklake', 'test', '{path}')")
    expected = conn.execute("SELECT * FROM test ORDER BY id").pl()

    # Act
    actual = ducklake.table("test").read_polars().sort("id")

    # Assert
    assert_frame_equal(actual, expected)


@pytest.mark.parametrize(
    "hive_files",
    [
        ("BOOLEAN", ["true", "f"]),
        ("BIGINT", ["1.0", "-2"]),
        ("DOUBLE", ["1.5", "1e3"]),
        ("DATE", ["2024-01-31", "2025-12-01"]),
        ("TIME", ["12%3A34%3A56", "01%3A02%3A03"]),
        ("TIMESTAMP", ["2024-01-31%2012%3A34%3A56", "2025-12-01%2001%3A02%3A03"]),
        ("VARCHAR", ["a%20b", "__HIVE_DEFAULT_PARTITION__", "%4EULL", "NULL"]),
        ("BLOB", ["ab", "abc"]),
    ],
    indirect=True,
    ids=lambda param: param[0],
)
@pytest.mark.usefixtures("hive_files")
def test_read_typed_hive_partitions(
    ducklake: dl.Ducklake, conn: duckdb.DuckDBPyConnection
) -> None:
    # Arrange
    expected = conn.execute("SELECT * FROM test ORDER BY id").pl()

    # Act
    actual = ducklake.table("test").read_polars().sort("id")

    # Assert
    assert_frame_equal(actual, expected)


@pytest.mark.parametrize(
    ("predicate", "condition"),
    [
        (pl.col("part") == "b", "part = 'b'"),
        (pl.col("part") != "b", "part != 'b'"),
        (pl.col("part").is_null(), "part IS NULL"),
        (pl.col("part") == "c", "part = 'c'"),
        ((pl.col("part") == "a") | (pl.col("id") == 1), "part = 'a' OR id = 1"),
        ((pl.col("part") != "a") & (pl.col("id") > 1), "part != 'a' AND id > 1"),
    ],
)
@pytest.mark.usefixtures("hive_files")
def test_filter_hive_partitions(
    ducklake: dl.Ducklake, conn: duckdb.DuckDBPyConnection, predicate: pl.Expr, condition: str
) -> None:
    # Arrange
    expected = conn.execute(f"SELECT * FROM test WHERE {condition} ORDER BY id").pl()

    # Act
    actual = ducklake.table("test").scan_polars().filter(predicate).sort("id").collect()

    # Assert
    assert_frame_equal(actual, expected)


def test_filter_prunes_hive_partitions(ducklake: dl.Ducklake, hive_files: list[Path]) -> None:
    # Arrange
    # NOTE: The scan only succeeds if it does not read the files of other partitions.
    for path in hive_files[1:]:
        path.unlink()

    # Act
    actual = ducklake.table("test").scan_polars().filter(pl.col("part") == "a").collect()

    # Assert
    assert actual.to_dicts() == [{"id": 0, "part": "a"}]
