from pathlib import Path
from urllib.parse import quote

import duckdb
import pytest
from polars.testing import assert_frame_equal

import ducklake as dl

pytestmark = pytest.mark.differential


@pytest.fixture()
def conn(ducklake: dl.Ducklake) -> duckdb.DuckDBPyConnection:
    """DuckDB connection to `ducklake` that writes all data to files."""
    ducklake.set_metadata(data_inlining_row_limit=0)
    return ducklake._duckdb_connection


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
    ("dtype", "values"),
    [
        ("BOOLEAN", ["true", "false"]),
        ("DATE", ["2024-01-31", "2025-12-01"]),
        ("TIME", ["12:34:56", "01:02:03"]),
        ("TIMESTAMP", ["2024-01-31 12:34:56", "2025-12-01 01:02:03"]),
        ("VARCHAR", ["a b", "__HIVE_DEFAULT_PARTITION__"]),
    ],
)
def test_read_typed_hive_partitions(
    ducklake: dl.Ducklake,
    conn: duckdb.DuckDBPyConnection,
    tmp_path: Path,
    dtype: str,
    values: list[str],
) -> None:
    # Arrange
    conn.execute(f"CREATE TABLE test (id BIGINT, part {dtype})")
    conn.execute("ALTER TABLE test SET PARTITIONED BY (part)")
    for i, value in enumerate(values):
        # NOTE: Both files share a name mapping but differ in their Hive partition values.
        path = tmp_path / f"part={quote(value)}" / "data.parquet"
        path.parent.mkdir()
        conn.execute(f"COPY (SELECT {i}::BIGINT AS id) TO '{path}' (FORMAT PARQUET)")
        conn.execute(f"CALL ducklake_add_data_files('my_ducklake', 'test', '{path}')")
    expected = conn.execute("SELECT * FROM test ORDER BY id").pl()

    # Act
    actual = ducklake.table("test").read_polars().sort("id")

    # Assert
    assert_frame_equal(actual, expected)
