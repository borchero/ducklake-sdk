from pathlib import Path

import pytest
from polars.testing import assert_frame_equal

import ducklake as dl

pytestmark = pytest.mark.differential


def test_read_name_mapping(ducklake: dl.Ducklake, tmp_path: Path) -> None:
    # Arrange
    conn = ducklake._duckdb_connection
    conn.execute("CALL ducklake_set_option('my_ducklake', 'data_inlining_row_limit', 0)")
    conn.execute(
        "CREATE TABLE test (id BIGINT, payload STRUCT(x BIGINT, items BIGINT[]), region VARCHAR)"
    )
    conn.execute("ALTER TABLE test SET PARTITIONED BY (region)")
    path = tmp_path / "region=a%20b" / "data.parquet"
    path.parent.mkdir()
    conn.execute(f"""
        COPY (
            SELECT i AS ID,
                {{'x': i, 'items': [i]}} AS payload
            FROM range(3) t(i)
        ) TO '{path}' (FORMAT PARQUET)
    """)
    conn.execute(f"CALL ducklake_add_data_files('my_ducklake', 'test', '{path}')")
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
