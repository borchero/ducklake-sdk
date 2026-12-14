import os
from collections import Counter
from collections.abc import Callable
from pathlib import Path

import polars as pl
import pyarrow as pa
import pytest
import sqlalchemy as sa
from polars.testing import assert_frame_equal

import ducklake as dl

pytestmark = pytest.mark.skip_config(
    storage="s3", reason="Local Parquet files are written to the storage path."
)


def _write_parquet(table: dl.Table, name: str, data: dict) -> str:
    _, generator, _, _ = table._get_write_info()
    path = os.path.join(generator.base_path, name)
    pl.DataFrame(data).write_parquet(
        path,
        arrow_schema=table.schema,
        storage_options=table._storage_options.to_dict(),
        mkdir=True,
    )
    return name


def test_write_data_files_from_paths(shared_ducklake: dl.Ducklake, random_table_name: str) -> None:
    # Arrange
    table = shared_ducklake.create_table(random_table_name, {"x": dl.Int64()})
    path = _write_parquet(table, "file.parquet", {"x": [1, 2, 3]})

    # Act
    table.write_data_files([path])

    # Assert
    assert table.scan().data_files[0].statistics.num_rows == 3
    assert_frame_equal(
        table.scan_polars().sort("x"),
        pl.LazyFrame({"x": [1, 2, 3]}, schema={"x": pl.Int64}),
    )


@pytest.mark.parametrize(
    ("is_exact", "expected_is_exact"),
    [
        pytest.param(None, True, id="inferred"),
        pytest.param(True, True, id="exact"),
        pytest.param(
            False,
            False,
            marks=pytest.mark.requires_spec(">=1.1"),
            id="inexact",
        ),
    ],
)
def test_write_data_files_with_statistics(
    shared_ducklake: dl.Ducklake,
    random_table_name: str,
    is_exact: bool | None,
    expected_is_exact: bool,
) -> None:
    # Arrange
    table = shared_ducklake.create_table(random_table_name, {"x": dl.Int64()})
    path = _write_parquet(table, "file.parquet", {"x": [1, 2, 3]})

    # Act
    table.write_data_files(
        [
            dl.WriteDataFile(
                path,
                statistics=dl.DataFileStatistics(
                    num_rows=3,
                    column_stats={
                        1: dl.ColumnStats(
                            min_value=1,
                            max_value=3,
                            min_is_exact=is_exact,
                            max_is_exact=is_exact,
                            null_count=0,
                        )
                    },
                ),
            )
        ]
    )

    # Assert
    stats = table.scan().data_files[0].statistics
    assert stats.num_rows == 3
    assert stats.column_stats[1].min_value == 1
    assert stats.column_stats[1].max_value == 3
    assert stats.column_stats[1].min_is_exact == expected_is_exact
    assert stats.column_stats[1].max_is_exact == expected_is_exact


def test_write_data_files_forgets_bounds_of_skipped_columns(
    shared_ducklake: dl.Ducklake, shared_catalog_engine: sa.Engine, random_table_name: str
) -> None:
    # Arrange
    table = shared_ducklake.create_table(random_table_name, {"x": dl.Int64()})
    statistics = dl.DataFileStatistics(
        1, column_stats={1: dl.ColumnStats(min_value=1, max_value=1, null_count=0)}
    )
    table.write_data_files([dl.WriteDataFile("a.parquet", statistics=statistics)])
    table.set_metadata(skip_stats_columns=["x"])

    # Act
    table.write_data_files(
        [dl.WriteDataFile("b.parquet", statistics=dl.DataFileStatistics(num_rows=1))]
    )

    # Assert
    with shared_catalog_engine.connect() as connection:
        bounds = connection.execute(
            sa.text(
                "SELECT s.min_value, s.max_value FROM ducklake_table_column_stats s "
                "JOIN ducklake_table t ON s.table_id = t.table_id "
                "WHERE t.table_name = :name AND t.end_snapshot IS NULL"
            ),
            {"name": random_table_name},
        ).one()
    assert tuple(bounds) == (None, None)


def test_write_data_files_mixed(shared_ducklake: dl.Ducklake, random_table_name: str) -> None:
    # Arrange
    table = shared_ducklake.create_table(random_table_name, {"x": dl.Int64()})
    path_a = _write_parquet(table, "a.parquet", {"x": [1, 2, 3]})
    path_b = _write_parquet(table, "b.parquet", {"x": [4, 5, 6]})

    # Act
    table.write_data_files([path_a, dl.WriteDataFile(path_b)])

    # Assert
    assert_frame_equal(
        table.scan_polars().sort("x"),
        pl.LazyFrame({"x": [1, 2, 3, 4, 5, 6]}, schema={"x": pl.Int64}),
    )


def test_write_data_files_in_transaction(
    shared_ducklake: dl.Ducklake, random_table_name: str
) -> None:
    # Arrange
    table = shared_ducklake.create_table(random_table_name, {"x": dl.Int64()})
    path = _write_parquet(table, "file.parquet", {"x": [1, 2, 3]})

    # Act
    with shared_ducklake.transaction() as tx:
        tx.table(random_table_name).write_data_files([path])

    # Assert
    assert_frame_equal(
        shared_ducklake.table(random_table_name).scan_polars().sort("x"),
        pl.LazyFrame({"x": [1, 2, 3]}, schema={"x": pl.Int64}),
    )


@pytest.mark.skip_config(catalog="mysql", reason="The DuckDB MySQL connector is unreliable.")
@pytest.mark.parametrize(
    ("file_schema", "mapped_by_name"),
    [
        (lambda schema: None, True),
        (lambda schema: schema, False),
        # Field IDs are ignored unless all top-level columns have one.
        (lambda schema: schema.set(0, schema.field(0).remove_metadata()), True),
    ],
    ids=["no_field_ids", "field_ids", "partial_field_ids"],
)
def test_register_name_mapping(
    shared_ducklake: dl.Ducklake,
    random_table_name: str,
    tmp_path: Path,
    file_schema: Callable[[pa.Schema], pa.Schema | None],
    mapped_by_name: bool,
) -> None:
    # Arrange
    table = shared_ducklake.create_table(
        random_table_name, {"id": dl.Int64(), "value": dl.Struct({"x": dl.Int64()})}
    )
    data = pl.DataFrame({"id": [1, 2], "value": [{"x": 3}, None]})
    path = tmp_path / "data.parquet"
    data.write_parquet(path, arrow_schema=file_schema(pa.schema(table.schema)))

    # Act
    table.write_data_files(str(path))

    # Assert
    (file,) = table.scan().data_files
    assert (file.name_mapping is not None) is mapped_by_name
    assert file.statistics.column_stats[1].min_value == 1
    assert file.statistics.column_stats[1].max_value == 2
    assert_frame_equal(table.read_polars().sort("id"), data)
    assert_frame_equal(table.scan_duckdb().pl().sort("id"), data)


@pytest.mark.skip_config(catalog="mysql", reason="The DuckDB MySQL connector is unreliable.")
@pytest.mark.parametrize("committed", [False, True])
def test_reuse_name_mapping(
    shared_ducklake: dl.Ducklake, random_table_name: str, tmp_path: Path, committed: bool
) -> None:
    # Arrange
    schema = {"id": dl.Int64(), "payload": dl.Struct({"x": dl.Int64(), "y": dl.Int64()})}
    first_name = random_table_name + "_first"
    second_name = random_table_name + "_second"
    table = shared_ducklake.create_table(first_name, schema)
    shared_ducklake.create_table(second_name, schema)
    original = pl.DataFrame({"id": [1], "payload": [{"x": 2, "y": 3}]})
    reordered = pl.DataFrame({"payload": [{"y": 3, "x": 2}], "id": [1]})
    paths = [str(tmp_path / f"{i}.parquet") for i in range(5)]
    for path, data in zip(
        paths, [original, reordered, reordered, original, original.rename({"id": "ID"})]
    ):
        data.write_parquet(path)
    if committed:
        table.write_data_files(paths[0])

    # Act
    with shared_ducklake.transaction() as tx:
        first = tx.table(first_name)
        if not committed:
            first.write_data_files(paths[0])
        first.write_data_files(paths[1])
        first.write_data_files(paths[2])
        tx.table(second_name).write_data_files(paths[3])
        first.write_data_files(paths[4])

    # Assert
    first_ids = Counter(file.mapping_id for file in table.scan().data_files)
    second_ids = {file.mapping_id for file in shared_ducklake.table(second_name).scan().data_files}
    assert sorted(first_ids.values()) == [1, 3]
    assert len(second_ids) == 1
    assert second_ids.isdisjoint(first_ids)
    assert_frame_equal(table.read_polars(), pl.concat([original] * 4))


@pytest.mark.skip_config(catalog="mysql", reason="The DuckDB MySQL connector is unreliable.")
@pytest.mark.parametrize(
    ("hive_partitioning", "expected"),
    [(True, ["a b", None, "c"]), (False, [None, None, "file"])],
)
def test_register_hive_partitions(
    shared_ducklake: dl.Ducklake,
    random_table_name: str,
    tmp_path: Path,
    hive_partitioning: bool,
    expected: list[str | None],
) -> None:
    # Arrange
    table = shared_ducklake.create_table(
        random_table_name, {"id": dl.Int64(), "part": dl.Varchar()}
    )
    files = []
    for i, directory in enumerate(["part=a%20b", "part=__HIVE_DEFAULT_PARTITION__", "part=c"]):
        path = tmp_path / directory / "data.parquet"
        path.parent.mkdir()
        data = pl.DataFrame({"id": [i]})
        if directory == "part=c":
            # A Hive partition takes precedence over the column in the file.
            data = data.with_columns(part=pl.lit("file"))
        data.write_parquet(path)
        files.append(dl.WriteDataFile(str(path), hive_partitioning=hive_partitioning))

    # Act
    table.write_data_files(files)

    # Assert
    bounds = {
        (stat.min_value, stat.max_value)
        for file in table.scan().data_files
        if (stat := file.statistics.column_stats.get(2)) is not None
    }
    assert bounds - {(None, None)} == {(value, value) for value in expected if value is not None}
    expected_data = pl.DataFrame({"id": [0, 1, 2], "part": expected})
    assert_frame_equal(table.read_polars().sort("id"), expected_data)
    assert_frame_equal(table.scan_duckdb().pl().sort("id"), expected_data)


@pytest.mark.parametrize(
    ("dtype", "match"),
    [
        (dl.Int64(), "cannot cast Hive partition value 'x' to int64"),
        (dl.Blob(), "Hive partitions of type blob are not supported"),
    ],
    ids=["value", "type"],
)
def test_write_data_files_rejects_hive_partition(
    shared_ducklake: dl.Ducklake,
    random_table_name: str,
    tmp_path: Path,
    dtype: dl.DataType,
    match: str,
) -> None:
    # Arrange
    table = shared_ducklake.create_table(random_table_name, {"id": dl.Int64(), "part": dtype})
    path = tmp_path / "part=x" / "data.parquet"
    path.parent.mkdir()
    pl.DataFrame({"id": [1]}).write_parquet(path)

    # Act & Assert
    with pytest.raises(RuntimeError, match=match):
        table.write_data_files(str(path))
