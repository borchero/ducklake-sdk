from __future__ import annotations

import polars as pl
import pytest
import sqlalchemy as sa
from polars.testing import assert_frame_equal

import ducklake as dl


@pytest.mark.parametrize("rename", [False, True])
def test_alter_pending_columns(ducklake: dl.Ducklake, catalog_url: str, rename: bool) -> None:
    # Arrange
    name = "renamed" if rename else "table"

    # Act
    with ducklake.transaction() as tx:
        table = tx.create_table("table", {"x": dl.Int64()})
        table.add_column(dl.Column("y", dl.Int64()))
        table.rename_column("y", "z")
        if rename:
            table.rename(name)

    # Assert
    with dl.connect(catalog_url) as reopened:
        assert reopened.table(name).schema.columns == [
            dl.Column("x", dl.Int64(), field_id=1),
            dl.Column("z", dl.Int64(), field_id=2),
        ]


def test_edit_pending_tags(ducklake: dl.Ducklake, catalog_url: str) -> None:
    # Arrange
    tags = {"env": "old"}

    # Act
    with ducklake.transaction() as tx:
        table = tx.create_table("table", {"x": dl.Int64()}, tags=tags)
        initial_tags = table.tags
        table.add_tag("env", "new")
        table.add_tag("temporary", "value")
        table.remove_tag("temporary")
        pending_tags = table.tags
        env = table.get_tag("env")
        missing = table.get_tag("temporary")

    # Assert
    assert initial_tags == tags
    assert env == "new"
    assert missing is None
    with dl.connect(catalog_url) as reopened:
        assert reopened.table("table").tags == pending_tags == {"env": "new"}


@pytest.fixture(params=[False, True], ids=["new-statistics", "existing-statistics"])
def statistics_tables(
    shared_ducklake: dl.Ducklake, random_table_name: str, request: pytest.FixtureRequest
) -> tuple[list[str], int]:
    names = [f"{random_table_name}_first", f"{random_table_name}_second"]
    with shared_ducklake.transaction() as tx:
        for name in names:
            tx.create_table(name, {"x": dl.Int64(), "y": dl.Int64()})
    if request.param:
        _write_files(shared_ducklake, names, [0])
    return names, int(request.param)


def test_table_statistics_across_multiple_writes(
    shared_ducklake: dl.Ducklake,
    shared_catalog_engine: sa.Engine,
    statistics_tables: tuple[list[str], int],
) -> None:
    # Arrange
    names, seeded_files = statistics_tables
    files_per_table = seeded_files + 2
    table_ids = _table_ids(shared_catalog_engine, names)

    # Act
    _write_files(shared_ducklake, names, [1, 2])

    # Assert
    with shared_catalog_engine.connect() as connection:
        rows = connection.execute(
            _in_tables(
                "SELECT record_count, next_row_id, file_size_bytes FROM ducklake_table_stats "
                "WHERE table_id IN :table_ids ORDER BY table_id"
            ),
            {"table_ids": table_ids},
        ).all()
    assert rows == [
        (
            files_per_table * (10 + index),
            files_per_table * (10 + index),
            files_per_table * (100 + index),
        )
        for index in range(2)
    ]


def test_column_statistics_across_multiple_writes(
    shared_ducklake: dl.Ducklake,
    shared_catalog_engine: sa.Engine,
    statistics_tables: tuple[list[str], int],
) -> None:
    # Arrange
    names, _ = statistics_tables
    table_ids = _table_ids(shared_catalog_engine, names)

    # Act
    _write_files(shared_ducklake, names, [1, 2])

    # Assert
    with shared_catalog_engine.connect() as connection:
        rows = connection.execute(
            _in_tables(
                "SELECT min_value, max_value, contains_null FROM ducklake_table_column_stats "
                "WHERE table_id IN :table_ids ORDER BY table_id, column_id"
            ),
            {"table_ids": table_ids},
        ).all()
    assert rows == [
        ("-3", "3", True),
        ("-4", "4", False),
        ("-13", "13", True),
        ("-14", "14", False),
    ]


@pytest.mark.parametrize("seeded", [False, True])
@pytest.mark.parametrize("column_tag", [False, True], ids=["table-tag", "column-tag"])
def test_tag_retirement_uses_database_collation(
    ducklake: dl.Ducklake,
    catalog_engine: sa.Engine,
    catalog_url: str,
    seeded: bool,
    column_tag: bool,
) -> None:
    # Arrange
    with catalog_engine.connect() as connection:
        keys_equal = connection.scalar(sa.select(sa.literal("Owner") == sa.literal("owner")))
    columns = [dl.Column("x", dl.Int64(), tags={"Owner": "old"} if column_tag else {})]
    tags = {} if column_tag else {"Owner": "old"}
    if seeded:
        ducklake.create_table("table", columns, tags=tags)

    # Act
    with ducklake.transaction() as tx:
        table = tx.table("table") if seeded else tx.create_table("table", columns, tags=tags)
        if column_tag:
            table.add_column_tag("x", "owner", "new")
        else:
            table.add_tag("owner", "new")

    # Assert
    with dl.connect(catalog_url) as reopened:
        table = reopened.table("table")
        actual = table.schema.columns[0].tags if column_tag else table.tags
    assert actual == ({"owner": "new"} if keys_equal else {"Owner": "old", "owner": "new"})


@pytest.fixture(params=[False, True], ids=["new-table", "existing-table"])
def existing_table(ducklake: dl.Ducklake, request: pytest.FixtureRequest) -> bool:
    if request.param:
        ducklake.create_table("table", {"x": dl.Int64()})
    return request.param


@pytest.fixture(params=[0, 10], ids=["inlining-disabled", "inlining-enabled"])
def data_inlining_row_limit(ducklake: dl.Ducklake, request: pytest.FixtureRequest) -> int:
    ducklake.set_metadata(data_inlining_row_limit=request.param)
    return request.param


@pytest.mark.skip_config(catalog="mysql", reason="Data inlining is not yet supported for MySQL.")
@pytest.mark.parametrize("write_first", [False, True])
@pytest.mark.usefixtures("data_inlining_row_limit")
def test_inline_write_and_schema_change(ducklake: dl.Ducklake, write_first: bool) -> None:
    # Arrange
    ducklake.create_table("table", {"x": dl.Int32()})
    data = pl.DataFrame({"x": [7]}, schema={"x": pl.Int32})

    # Act
    with ducklake.transaction() as tx:
        table = tx.table("table")
        if write_first:
            table._write_inline_data(data)
        table.rename_column("x", "y")
        table.update_column_dtype("y", dl.Int64())
        if not write_first:
            table._write_inline_data(pl.DataFrame({"y": [7]}))

    # Assert
    table = ducklake.table("table")
    assert not table.scan().data_files
    assert_frame_equal(table.read_polars(), pl.DataFrame({"y": [7]}, schema={"y": pl.Int64}))


@pytest.mark.skip_config(catalog="mysql", reason="Data inlining is not yet supported for MySQL.")
@pytest.mark.parametrize(
    "dtype",
    [
        pytest.param(
            dl.Variant(),
            marks=pytest.mark.requires_spec("<1.1"),
        ),
        pytest.param(
            dl.List(dl.Variant()),
            marks=pytest.mark.requires_spec("<1.1"),
        ),
        dl.Geometry(),
        dl.List(dl.Geometry()),
    ],
)
def test_inline_write_then_add_unsupported_type_rejects_commit(
    ducklake: dl.Ducklake, catalog_url: str, existing_table: bool, dtype: dl.DataType
) -> None:
    # Arrange
    data = pl.DataFrame({"x": [1, 2]})
    snapshot_id = ducklake.get_latest_snapshot().id

    # Act
    with pytest.raises(ValueError, match="cannot inline data"):
        with ducklake.transaction() as tx:
            table = (
                tx.table("table")
                if existing_table
                else tx.create_table("table", {"x": dl.Int64()})
            )
            table._write_inline_data(data)
            table.add_column(dl.Column("payload", dtype))

    # Assert
    with dl.connect(catalog_url) as reopened:
        assert reopened.get_latest_snapshot().id == snapshot_id
        assert reopened.has_table("table") == existing_table
        if existing_table:
            table = reopened.table("table")
            assert table.schema.columns == [dl.Column("x", dl.Int64(), field_id=1)]
            assert table.scan_polars().collect().is_empty()


@pytest.mark.skip_config(catalog="mysql", reason="Data inlining is not yet supported for MySQL.")
@pytest.mark.parametrize("inline_first", [False, True], ids=["file-first", "inline-first"])
@pytest.mark.parametrize("existing_table", [False, True], ids=["new-table", "existing-table"])
def test_mixed_writes_allocate_row_ids_in_request_order(
    shared_ducklake: dl.Ducklake,
    shared_catalog_engine: sa.Engine,
    random_table_name: str,
    spec_version: str,
    existing_table: bool,
    inline_first: bool,
) -> None:
    # Arrange
    if existing_table:
        shared_ducklake.create_table(random_table_name, {"x": dl.Int64()})
    inline_data = pl.DataFrame({"x": [1, 2]})
    file = dl.WriteDataFile(
        "file.parquet",
        statistics=dl.DataFileStatistics(num_rows=3),
    )

    # Act
    with shared_ducklake.transaction() as tx:
        table = (
            tx.table(random_table_name)
            if existing_table
            else tx.create_table(random_table_name, {"x": dl.Int64()})
        )
        if inline_first:
            table.write_polars(inline_data)
        table.write_data_files([file])
        if not inline_first:
            table.write_polars(inline_data)

    # Assert
    [table_id] = _table_ids(shared_catalog_engine, [random_table_name])
    with shared_catalog_engine.connect() as connection:
        file_start = connection.scalar(
            sa.text("SELECT row_id_start FROM ducklake_data_file WHERE table_id = :table_id"),
            {"table_id": table_id},
        )
        inline_name = connection.scalar(
            sa.text(
                "SELECT table_name FROM ducklake_inlined_data_tables WHERE table_id = :table_id"
            ),
            {"table_id": table_id},
        )
        row_id_name = "row_id" if spec_version == "1.0" else "_ducklake_row_id"
        row_id = sa.table(inline_name, sa.column(row_id_name)).c[row_id_name]
        inline_ids = connection.execute(sa.select(row_id).order_by(row_id)).scalars().all()
    assert file_start == (2 if inline_first else 0)
    assert inline_ids == ([0, 1] if inline_first else [3, 4])


def test_removed_pending_column_reserves_field_id(
    ducklake: dl.Ducklake, catalog_url: str, existing_table: bool
) -> None:
    # Arrange
    next_column = dl.Column("next", dl.Int64())

    # Act
    with ducklake.transaction() as tx:
        table = (
            tx.table("table") if existing_table else tx.create_table("table", {"x": dl.Int64()})
        )
        table.add_column(dl.Column("temporary", dl.Int64()))
        table.remove_column("temporary")
    with dl.connect(catalog_url) as reopened:
        table = reopened.table("table")
        table.add_column(next_column)
        columns = table.schema.columns

    # Assert
    assert columns == [
        dl.Column("x", dl.Int64(), field_id=1),
        dl.Column("next", dl.Int64(), field_id=3),
    ]


@pytest.fixture()
def tables_with_history(shared_ducklake: dl.Ducklake, random_table_name: str) -> list[str]:
    names = [f"{random_table_name}_first", f"{random_table_name}_second"]
    with shared_ducklake.transaction() as tx:
        for name in names:
            tx.create_table(name, {"x": dl.Int64()})
    _rename_tables(shared_ducklake, names, "_previous")
    return [f"{name}_previous" for name in names]


def test_renames_preserve_table_metadata(
    shared_ducklake: dl.Ducklake, shared_catalog_engine: sa.Engine, tables_with_history: list[str]
) -> None:
    # Arrange
    metadata = _in_tables(
        "SELECT table_id, table_uuid, schema_id, path, path_is_relative FROM ducklake_table "
        "WHERE end_snapshot IS NULL AND table_id IN :table_ids ORDER BY table_id"
    )
    parameters = {"table_ids": _table_ids(shared_catalog_engine, tables_with_history)}
    with shared_catalog_engine.connect() as connection:
        before = connection.execute(metadata, parameters).all()

    # Act
    _rename_tables(shared_ducklake, tables_with_history, "_renamed")

    # Assert
    with shared_catalog_engine.connect() as connection:
        assert connection.execute(metadata, parameters).all() == before


def test_renames_preserve_table_history(
    shared_ducklake: dl.Ducklake,
    shared_catalog_engine: sa.Engine,
    random_table_name: str,
    tables_with_history: list[str],
) -> None:
    # Arrange
    names = tables_with_history
    table_ids = _table_ids(shared_catalog_engine, names)

    # Act
    _rename_tables(shared_ducklake, names, "_renamed")

    # Assert
    with shared_catalog_engine.connect() as connection:
        history = (
            connection.execute(
                _in_tables(
                    "SELECT table_name FROM ducklake_table WHERE table_id IN :table_ids "
                    "ORDER BY table_id, begin_snapshot"
                ),
                {"table_ids": table_ids},
            )
            .scalars()
            .all()
        )
    assert history == [
        f"{random_table_name}_{suffix}"
        for suffix in [
            "first",
            "first_previous",
            "first_previous_renamed",
            "second",
            "second_previous",
            "second_previous_renamed",
        ]
    ]


@pytest.mark.skip_config(catalog="mysql", reason="Data inlining is not yet supported for MySQL.")
def test_inline_write_uses_latest_schema_registration(
    shared_ducklake: dl.Ducklake, shared_catalog_engine: sa.Engine, random_table_name: str
) -> None:
    # Arrange
    with shared_ducklake.transaction() as tx:
        tx.create_table(random_table_name, {"x": dl.Int64()})
    with shared_ducklake.transaction() as tx:
        tx.table(random_table_name).add_column(dl.Column("y", dl.Int64()))
    [table_id] = _table_ids(shared_catalog_engine, [random_table_name])
    registrations = sa.table(
        "ducklake_inlined_data_tables",
        sa.column("table_id"),
        sa.column("table_name"),
        sa.column("schema_version"),
    )
    own_registrations = registrations.c.table_id == table_id
    with shared_catalog_engine.begin() as connection:
        rows = (
            connection.execute(
                sa.select(registrations)
                .where(own_registrations)
                .order_by(registrations.c.schema_version.desc())
            )
            .mappings()
            .all()
        )
        latest_name = rows[0]["table_name"]
        connection.execute(sa.delete(registrations).where(own_registrations))
        connection.execute(sa.insert(registrations), [dict(row) for row in rows])

    # Act
    with shared_ducklake.transaction() as tx:
        tx.table(random_table_name).write_polars(pl.DataFrame({"x": [1], "y": [2]}))

    # Assert
    latest = sa.table(latest_name, sa.column("x"), sa.column("y"))
    with shared_catalog_engine.connect() as connection:
        assert connection.execute(sa.select(latest)).all() == [(1, 2)]


@pytest.fixture()
def column_stats_update_log(ducklake: dl.Ducklake, catalog_engine: sa.Engine) -> None:
    table = ducklake.create_table("table", {"x": dl.Float64(), "y": dl.Float64()})
    statistics = dl.DataFileStatistics(
        num_rows=10,
        column_stats={
            column_id: dl.ColumnStats(
                min_value=0.0, max_value=10.0, null_count=0, contains_nan=False
            )
            for column_id in [1, 2]
        },
    )
    table.write_data_files([dl.WriteDataFile("seed.parquet", statistics=statistics)])
    with catalog_engine.begin() as connection:
        connection.execute(sa.text("CREATE TABLE column_stats_updates (column_id BIGINT)"))
        connection.execute(
            sa.text(
                "CREATE TRIGGER log_column_stats_update AFTER UPDATE ON ducklake_table_column_stats "
                "FOR EACH ROW BEGIN INSERT INTO column_stats_updates VALUES (NEW.column_id); END"
            )
        )


@pytest.mark.usefixtures("column_stats_update_log")
@pytest.mark.skip_config(
    catalog="postgres", reason="Backend-independent filtering tested on SQLite."
)
@pytest.mark.skip_config(catalog="mysql", reason="Backend-independent filtering tested on SQLite.")
def test_only_changed_column_statistics_are_updated(
    ducklake: dl.Ducklake, catalog_engine: sa.Engine
) -> None:
    # Arrange
    statistics = dl.DataFileStatistics(
        num_rows=10,
        column_stats={
            1: dl.ColumnStats(min_value=-1.0, max_value=9.0, null_count=0, contains_nan=False),
            2: dl.ColumnStats(min_value=1.0, max_value=9.0, null_count=0, contains_nan=False),
        },
    )

    # Act
    with ducklake.transaction() as tx:
        for name in ["first.parquet", "second.parquet"]:
            tx.table("table").write_data_files([dl.WriteDataFile(name, statistics=statistics)])

    # Assert
    with catalog_engine.connect() as connection:
        updates = (
            connection.execute(sa.text("SELECT column_id FROM column_stats_updates"))
            .scalars()
            .all()
        )
    assert updates == [1]


@pytest.fixture()
def file_metadata_tables(shared_ducklake: dl.Ducklake, random_table_name: str) -> list[str]:
    names = [f"{random_table_name}_first", f"{random_table_name}_second"]
    with shared_ducklake.transaction() as tx:
        for name in names:
            tx.create_table(name, {"x": dl.Int64(), "y": dl.Int64()})
    return names


def test_file_column_statistics_across_multiple_writes(
    shared_ducklake: dl.Ducklake, shared_catalog_engine: sa.Engine, file_metadata_tables: list[str]
) -> None:
    # Arrange
    names = file_metadata_tables
    table_ids = _table_ids(shared_catalog_engine, names)

    # Act
    _write_files(shared_ducklake, names, [1, 2])

    # Assert
    with shared_catalog_engine.connect() as connection:
        rows = connection.execute(
            _in_tables(
                "SELECT t.table_name, d.path, f.column_id, f.min_value, f.max_value "
                "FROM ducklake_file_column_stats f JOIN ducklake_data_file d "
                "ON f.data_file_id = d.data_file_id AND f.table_id = d.table_id "
                "JOIN ducklake_table t ON f.table_id = t.table_id "
                "WHERE f.table_id IN :table_ids "
                "ORDER BY t.table_name, d.path, f.column_id"
            ),
            {"table_ids": table_ids},
        ).all()
    assert rows == [
        (
            name,
            f"file_{write}.parquet",
            column_id,
            str(-(2 if write == 1 else 1) - table_index * 10 - column_id),
            str(write + table_index * 10 + column_id),
        )
        for table_index, name in enumerate(names)
        for write in [1, 2]
        for column_id in [1, 2]
    ]


@pytest.mark.skip_config(catalog="sqlite", reason="Exercises PostgreSQL COPY.")
@pytest.mark.skip_config(catalog="mysql", reason="Exercises PostgreSQL COPY.")
def test_postgres_copy_preserves_metadata(
    shared_ducklake: dl.Ducklake, shared_catalog_engine: sa.Engine, random_table_name: str
) -> None:
    # Arrange: ten columns per statistics row require COPY above 6,553 rows.
    table = shared_ducklake.create_table(random_table_name, {"x": dl.Varchar()})
    [table_id] = _table_ids(shared_catalog_engine, [random_table_name])
    values = [None, "", "\\N", "tab\tline\nreturn\rslash\\雪'\""]
    values = [values[index % len(values)] for index in range(6554)]
    files = [
        dl.WriteDataFile(
            f"{index}.parquet",
            statistics=dl.DataFileStatistics(
                num_rows=1,
                column_stats={1: dl.ColumnStats(min_value=value, max_value=value)},
            ),
        )
        for index, value in enumerate(values)
    ]

    # Act
    table.write_data_files(files)

    # Assert
    with shared_catalog_engine.connect() as connection:
        rows = connection.execute(
            sa.text(
                "SELECT min_value, max_value FROM ducklake_file_column_stats "
                "WHERE table_id = :table_id ORDER BY data_file_id"
            ),
            {"table_id": table_id},
        ).all()
    assert rows == [(value, value) for value in values]


@pytest.mark.parametrize("scope", ["global", "schema", "table"])
@pytest.mark.parametrize("limit", [0, 10])
@pytest.mark.skip_config(catalog="mysql", reason="Data inlining is not yet supported for MySQL.")
def test_eager_inline_tables_respect_metadata(
    ducklake: dl.Ducklake, catalog_engine: sa.Engine, scope: str, limit: int
) -> None:
    # Arrange
    inherited = 10 if limit == 0 else 0
    ducklake.set_metadata(data_inlining_row_limit=inherited)
    if scope == "global":
        ducklake.set_metadata(data_inlining_row_limit=limit)
    elif scope == "schema":
        ducklake.set_metadata(data_inlining_row_limit=limit, schema="main")
    table = ducklake.create_table("example", {"x": dl.Int64()})
    if scope == "table":
        table.set_metadata(data_inlining_row_limit=limit)
    initial = len(_inline_table_names(catalog_engine))

    # Act
    table.add_column(dl.Column("y", dl.Int64()))

    # Assert
    assert len(_inline_table_names(catalog_engine)) == initial + int(limit > 0)


@pytest.mark.parametrize("reenable", [False, True])
@pytest.mark.skip_config(catalog="mysql", reason="Data inlining is not yet supported for MySQL.")
def test_inline_write_after_disabled_table_creation(
    ducklake: dl.Ducklake, catalog_url: str, catalog_engine: sa.Engine, reenable: bool
) -> None:
    # Arrange
    ducklake.set_metadata(data_inlining_row_limit=0)
    table = ducklake.create_table("example", {"x": dl.Int64()})
    data = pl.DataFrame({"x": [1, 2]})
    if reenable:
        ducklake.set_metadata(data_inlining_row_limit=10)
    write = table.write_polars if reenable else table._write_inline_data

    # Act
    for _ in range(2):
        write(data)
    ducklake.set_metadata(data_inlining_row_limit=0)

    # Assert
    assert len(_inline_table_names(catalog_engine)) == 1
    with dl.connect(catalog_url) as reopened:
        assert sorted(reopened.table("example").scan_duckdb().fetchall()) == [
            (1,),
            (1,),
            (2,),
            (2,),
        ]


@pytest.mark.skip_config(catalog="mysql", reason="Data inlining is not yet supported for MySQL.")
def test_inline_write_after_schema_changed_while_disabled(
    ducklake: dl.Ducklake, catalog_url: str, catalog_engine: sa.Engine
) -> None:
    # Arrange
    table = ducklake.create_table("example", {"x": dl.Int64()})
    table._write_inline_data(pl.DataFrame({"x": [1]}))
    original_names = _inline_table_names(catalog_engine)
    ducklake.set_metadata(data_inlining_row_limit=0)
    table.add_column(dl.Column("y", dl.Int64()))
    ducklake.set_metadata(data_inlining_row_limit=10)

    # Act
    table._write_inline_data(pl.DataFrame({"x": [2], "y": [3]}))

    # Assert
    names = _inline_table_names(catalog_engine)
    assert len(names) == 2
    assert original_names < names
    with dl.connect(catalog_url) as reopened:
        assert sorted(reopened.table("example").scan_duckdb().fetchall()) == [(1, None), (2, 3)]


# -------------------------------------------- UTILS -------------------------------------------- #


def _write_files(ducklake: dl.Ducklake, names: list[str], writes: list[int]) -> None:
    with ducklake.transaction() as tx:
        for write in writes:
            for table_index, name in enumerate(names):
                statistics = dl.DataFileStatistics(
                    num_rows=10 + table_index,
                    file_size_bytes=100 + table_index,
                    column_stats={
                        column_id: dl.ColumnStats(
                            min_value=-(2 if write == 1 else 1) - table_index * 10 - column_id,
                            max_value=write + table_index * 10 + column_id,
                            null_count=int(write == 1 and column_id == 1),
                        )
                        for column_id in [1, 2]
                    },
                )
                tx.table(name).write_data_files(
                    [dl.WriteDataFile(f"file_{write}.parquet", statistics=statistics)]
                )


def _rename_tables(ducklake: dl.Ducklake, names: list[str], suffix: str) -> None:
    with ducklake.transaction() as tx:
        for name in names:
            tx.table(name).rename(f"{name}{suffix}")


def _in_tables(query: str) -> sa.TextClause:
    return sa.text(query).bindparams(sa.bindparam("table_ids", expanding=True))


def _table_ids(engine: sa.Engine, names: list[str]) -> list[int]:
    query = sa.text(
        "SELECT DISTINCT table_id FROM ducklake_table WHERE table_name IN :names ORDER BY table_id"
    ).bindparams(sa.bindparam("names", expanding=True))
    with engine.connect() as connection:
        return list(connection.scalars(query, {"names": names}))


def _inline_table_names(engine: sa.Engine) -> set[str]:
    with engine.connect() as connection:
        names = set(
            connection.scalars(sa.text("SELECT table_name FROM ducklake_inlined_data_tables"))
        )
    physical = {
        name
        for name in sa.inspect(engine).get_table_names()
        if name.startswith("ducklake_inlined_data_") and name != "ducklake_inlined_data_tables"
    }
    assert physical == names
    return names
