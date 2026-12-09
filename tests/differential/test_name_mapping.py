from pathlib import Path

import duckdb
import polars as pl
import pytest
from _testutils import assert_ducklake_catalogs_equal

import ducklake as dl


@pytest.mark.differential
@pytest.mark.parametrize(
    "directory",
    [
        pytest.param(
            "",
            id="plain",
            marks=pytest.mark.xfail(
                reason="Statistics of columns missing from a file are not yet recorded.",
                strict=True,
            ),
        ),
        pytest.param("part=a%20b", id="hive_partition"),
    ],
)
def test_match_reference_add_data_files(
    ducklake: dl.Ducklake,
    catalog_url: str,
    reference_catalog_url: str,
    reference_duckdb_connection: duckdb.DuckDBPyConnection,
    tmp_path: Path,
    directory: str,
) -> None:
    # Arrange
    path = tmp_path / directory / "data.parquet"
    path.parent.mkdir(exist_ok=True)
    pl.DataFrame({"ID": [1, 2], "payload": [{"x": 3, "items": [4]}, None]}).write_parquet(path)

    # Act
    ducklake.create_table(
        "test",
        {
            "id": dl.Int64(),
            "payload": dl.Struct({"x": dl.Int64(), "items": dl.List(dl.Int64())}),
            "part": dl.Varchar(),
        },
    )
    ducklake.table("test").write_data_files(str(path))

    reference_duckdb_connection.execute(
        "CREATE TABLE test (id BIGINT, payload STRUCT(x BIGINT, items BIGINT[]), part VARCHAR)"
    )
    reference_duckdb_connection.execute(
        f"CALL ducklake_add_data_files('my_ducklake', 'test', '{path}', allow_missing => true)"
    )

    # Assert
    assert_ducklake_catalogs_equal(reference_catalog_url, catalog_url)
