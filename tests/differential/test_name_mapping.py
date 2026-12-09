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
        pytest.param("", id="plain"),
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


@pytest.mark.differential
def test_match_reference_add_data_files_missing_columns(
    ducklake: dl.Ducklake,
    catalog_url: str,
    reference_catalog_url: str,
    reference_duckdb_connection: duckdb.DuckDBPyConnection,
    reference_data_inlining_row_limit: int,
    tmp_path: Path,
) -> None:
    # Arrange
    path = tmp_path / "data.parquet"
    pl.DataFrame({"id": [1, 2], "l": [[{"a": 1}, {"a": 2}], []]}).write_parquet(path)
    ducklake.set_metadata(data_inlining_row_limit=reference_data_inlining_row_limit)
    table = ducklake.create_table(
        "test",
        {
            "id": dl.Int64(),
            "s": dl.Struct({"a": dl.Int64(), "b": dl.Varchar()}),
            "l": dl.List(dl.Struct({"a": dl.Int64(), "b": dl.Int64()})),
        },
    )
    table.add_column(dl.Column("k", dl.Int32(), initial_default=42, default_value=42))

    reference_duckdb_connection.execute(
        "CREATE TABLE test (id BIGINT, s STRUCT(a BIGINT, b VARCHAR), l STRUCT(a BIGINT, b BIGINT)[])"
    )
    reference_duckdb_connection.execute("ALTER TABLE test ADD COLUMN k INTEGER DEFAULT 42")

    # Act
    table.write_data_files(str(path))
    table.write_polars(
        pl.DataFrame(
            {"id": [3], "s": [{"a": 1, "b": "x"}], "l": [[{"a": 3, "b": 4}]], "k": [7]},
            schema={
                "id": pl.Int64,
                "s": pl.Struct({"a": pl.Int64, "b": pl.String}),
                "l": pl.List(pl.Struct({"a": pl.Int64, "b": pl.Int64})),
                "k": pl.Int32,
            },
        )
    )

    reference_duckdb_connection.execute(
        f"CALL ducklake_add_data_files('my_ducklake', 'test', '{path}', allow_missing => true)"
    )
    reference_duckdb_connection.execute(
        "INSERT INTO test VALUES (3, {'a': 1, 'b': 'x'}, [{'a': 3, 'b': 4}], 7)"
    )

    # Assert
    assert_ducklake_catalogs_equal(
        reference_catalog_url,
        catalog_url,
        extra_ignored_columns={
            # NOTE: Polars computes inexact bounds of strings
            "ducklake_file_column_stats": ["min_is_exact", "max_is_exact"],
            # NOTE: The fields of `s` only contain nulls after the first commit. DuckDB records
            #  bounds for them with the second commit while `ducklake-sdk` cannot distinguish
            #  absent bounds of a column without values from unknown bounds after a reload.
            "ducklake_table_column_stats": [
                "min_value",
                "max_value",
                "min_is_exact",
                "max_is_exact",
            ],
        },
    )
