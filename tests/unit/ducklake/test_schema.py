from collections.abc import Iterator

import polars as pl
import pytest
import sqlalchemy as sa
from polars.testing import assert_frame_equal

import ducklake as dl
import ducklake.exceptions as dlexc


def test_create_delete_schema(shared_ducklake: dl.Ducklake, random_schema_name: str) -> None:
    # Act
    shared_ducklake.create_schema(random_schema_name)

    # Assert
    assert (random_schema_name,) in shared_ducklake.list_schemas()

    # Act
    shared_ducklake.delete_schema(random_schema_name)

    # Assert
    assert (random_schema_name,) not in shared_ducklake.list_schemas()


def test_list_schemas_includes_default(shared_ducklake: dl.Ducklake) -> None:
    # Act
    schemas = shared_ducklake.list_schemas()

    # Assert
    assert ("main",) in schemas


def test_create_existing_schema_raises(
    shared_ducklake: dl.Ducklake, random_schema_name: str
) -> None:
    # Arrange
    shared_ducklake.create_schema(random_schema_name)

    # Act & Assert
    with pytest.raises(dlexc.AlreadyExistsError):
        shared_ducklake.create_schema(random_schema_name)


def test_create_existing_schema_skip(
    shared_ducklake: dl.Ducklake, random_schema_name: str
) -> None:
    # Arrange
    shared_ducklake.create_schema(random_schema_name)

    # Act
    shared_ducklake.create_schema(random_schema_name, if_exists="skip")

    # Assert
    assert (random_schema_name,) in shared_ducklake.list_schemas()


def test_create_schema_skip_when_missing(
    shared_ducklake: dl.Ducklake, random_schema_name: str
) -> None:
    # Act
    shared_ducklake.create_schema(random_schema_name, if_exists="skip")

    # Assert
    assert (random_schema_name,) in shared_ducklake.list_schemas()


@pytest.mark.parametrize("use_transaction", [False, True])
def test_delete_missing_schema_raises(
    shared_ducklake: dl.Ducklake, random_schema_name: str, use_transaction: bool
) -> None:
    # Act & Assert
    if use_transaction:
        with shared_ducklake.transaction() as tx:
            with pytest.raises(dlexc.NotFoundError):
                tx.delete_schema(random_schema_name)
    else:
        with pytest.raises(dlexc.NotFoundError):
            shared_ducklake.delete_schema(random_schema_name)


@pytest.mark.parametrize("use_transaction", [False, True])
def test_delete_missing_schema_skip(
    shared_ducklake: dl.Ducklake, random_schema_name: str, use_transaction: bool
) -> None:
    # Arrange
    snapshot = shared_ducklake.get_latest_snapshot()

    # Act
    if use_transaction:
        with shared_ducklake.transaction() as tx:
            tx.delete_schema(random_schema_name, if_not_exists="skip")
    else:
        shared_ducklake.delete_schema(random_schema_name, if_not_exists="skip")

    # Assert
    assert (random_schema_name,) not in shared_ducklake.list_schemas()
    assert shared_ducklake.get_latest_snapshot().id == snapshot.id


@pytest.mark.parametrize("use_transaction", [False, True])
def test_delete_existing_schema_skip(
    shared_ducklake: dl.Ducklake, random_schema_name: str, use_transaction: bool
) -> None:
    # Arrange
    shared_ducklake.create_schema(random_schema_name)

    # Act
    if use_transaction:
        with shared_ducklake.transaction() as tx:
            tx.delete_schema(random_schema_name, if_not_exists="skip")
    else:
        shared_ducklake.delete_schema(random_schema_name, if_not_exists="skip")

    # Assert
    assert (random_schema_name,) not in shared_ducklake.list_schemas()


def test_delete_nonempty_schema_without_cascade_raises(
    shared_ducklake: dl.Ducklake, random_schema_name: str, random_table_name: str
) -> None:
    # Arrange
    shared_ducklake.create_schema(random_schema_name)
    shared_ducklake.create_table((random_schema_name, random_table_name), {"x": dl.Int64()})

    # Act
    with pytest.raises(ValueError, match="not empty"):
        shared_ducklake.delete_schema(random_schema_name)

    # Assert
    assert (random_schema_name,) in shared_ducklake.list_schemas()
    assert shared_ducklake.has_table((random_schema_name, random_table_name))


def test_delete_schema_with_view_without_cascade_raises(
    shared_ducklake: dl.Ducklake, random_schema_name: str, random_view_name: str
) -> None:
    # Arrange
    shared_ducklake.create_schema(random_schema_name)
    shared_ducklake.create_view((random_schema_name, random_view_name), "SELECT 1 AS x")

    # Act
    with pytest.raises(ValueError, match="not empty"):
        shared_ducklake.delete_schema(random_schema_name)

    # Assert
    assert (random_schema_name,) in shared_ducklake.list_schemas()
    assert shared_ducklake.get_view((random_schema_name, random_view_name)).name == (
        random_schema_name,
        random_view_name,
    )


@pytest.mark.parametrize("use_transaction", [False, True])
def test_delete_schema_cascade(
    shared_ducklake: dl.Ducklake,
    random_schema_name: str,
    random_table_name: str,
    use_transaction: bool,
) -> None:
    # Arrange
    table_names = [random_table_name, random_table_name + "_other"]
    shared_ducklake.create_schema(random_schema_name)
    for table_name in table_names:
        shared_ducklake.create_table((random_schema_name, table_name), {"x": dl.Int64()})
    snapshot = shared_ducklake.get_latest_snapshot()

    # Act
    if use_transaction:
        with shared_ducklake.transaction() as tx:
            tx.delete_schema(random_schema_name, cascade=True)
    else:
        shared_ducklake.delete_schema(random_schema_name, cascade=True)

    # Assert
    assert shared_ducklake.get_latest_snapshot().id == snapshot.id + 1
    assert (random_schema_name,) not in shared_ducklake.list_schemas()
    assert all(
        not shared_ducklake.has_table((random_schema_name, table_name))
        for table_name in table_names
    )


def test_delete_schema_cascade_deletes_views(
    shared_ducklake: dl.Ducklake, random_schema_name: str, random_view_name: str
) -> None:
    # Arrange
    shared_ducklake.create_schema(random_schema_name)
    shared_ducklake.create_view((random_schema_name, random_view_name), "SELECT 1 AS x")

    # Act
    shared_ducklake.delete_schema(random_schema_name, cascade=True)

    # Assert
    assert (random_schema_name,) not in shared_ducklake.list_schemas()
    assert all(
        view.name != (random_schema_name, random_view_name)
        for view in shared_ducklake.list_views()
    )


def test_create_schema_with_data_path(
    ducklake: dl.Ducklake,
    random_schema_name: str,
    random_table_name: str,
    storage_path: str,
) -> None:
    # Arrange
    schema_data_path = storage_path.rstrip("/") + "/custom_schema/"

    # Act
    ducklake.create_schema(random_schema_name, data_path=schema_data_path)
    ducklake.create_table(
        (random_schema_name, random_table_name),
        {"x": dl.Int64()},
    )

    # Assert
    assert (random_schema_name,) in ducklake.list_schemas()


# --------------------------------------- NESTED SCHEMAS ---------------------------------------- #


@pytest.fixture()
def nested_schema_name(shared_ducklake: dl.Ducklake, random_schema_name: str) -> dl.QualifiedName:
    shared_ducklake.create_schema(random_schema_name)
    shared_ducklake.create_schema((random_schema_name, "child"))
    return (random_schema_name, "child")


@pytest.fixture()
def duckdb_nested_schema_ducklake(
    catalog_url: str, ducklake: dl.Ducklake
) -> Iterator[dl.Ducklake]:
    ducklake.execute_sql("CREATE SCHEMA parent")
    ducklake.execute_sql("CREATE SCHEMA parent.child")
    ducklake.execute_sql("CREATE TABLE parent.child.test AS SELECT 1 AS x")
    with dl.connect(catalog_url) as duckdb_nested_schema_ducklake:
        yield duckdb_nested_schema_ducklake


@pytest.mark.requires_spec(">=1.1")
def test_create_nested_schema(
    shared_ducklake: dl.Ducklake, nested_schema_name: dl.QualifiedName
) -> None:
    # Act
    schemas = shared_ducklake.list_schemas()

    # Assert
    assert nested_schema_name in schemas


@pytest.mark.requires_spec(">=1.1")
def test_create_nested_schema_without_parent_raises(
    shared_ducklake: dl.Ducklake, random_schema_name: str
) -> None:
    # Act & Assert
    with pytest.raises(dlexc.NotFoundError):
        shared_ducklake.create_schema(f"{random_schema_name}.child")


@pytest.mark.requires_spec(">=1.1")
def test_create_nested_schema_default_data_path(
    shared_ducklake: dl.Ducklake, shared_catalog_engine: sa.Engine, random_schema_name: str
) -> None:
    # Act
    shared_ducklake.create_schema(random_schema_name)
    shared_ducklake.create_schema(f"{random_schema_name}.child")

    # Assert
    with shared_catalog_engine.connect() as conn:
        parent = conn.execute(
            sa.text(
                "SELECT schema_id, path, parent_schema_id FROM ducklake_schema "
                "WHERE schema_name = :name"
            ),
            {"name": random_schema_name},
        ).one()
        child = conn.execute(
            sa.text(
                "SELECT schema_uuid, schema_name, path FROM ducklake_schema "
                "WHERE parent_schema_id = :parent_id"
            ),
            {"parent_id": parent.schema_id},
        ).one()
    assert parent.path == f"{random_schema_name}/"
    assert parent.parent_schema_id is None
    assert child.schema_name == "child"
    assert child.path == f"{child.schema_uuid}/"


@pytest.mark.parametrize("suffix", [".child", "-child", " child"])
def test_create_schema_with_special_characters(
    shared_ducklake: dl.Ducklake, random_schema_name: str, suffix: str
) -> None:
    # Arrange
    name = (random_schema_name + suffix,)

    # Act
    shared_ducklake.create_schema(name)

    # Assert
    schemas = shared_ducklake.list_schemas()
    assert name in schemas
    assert (random_schema_name,) not in schemas


@pytest.mark.requires_spec(">=1.1")
@pytest.mark.skip_config(catalog="mysql", reason="Data inlining is not yet supported for MySQL.")
def test_nested_schema_table_roundtrip(
    shared_ducklake: dl.Ducklake, nested_schema_name: dl.QualifiedName, random_table_name: str
) -> None:
    # Arrange
    data = pl.DataFrame({"x": [1, 2, 3]})
    name = (*nested_schema_name, random_table_name)

    # Act
    shared_ducklake.create_table(name, {"x": dl.Int64()}).write_polars(data)

    # Assert
    assert [table.name for table in shared_ducklake.list_tables(nested_schema_name)] == [name]
    assert_frame_equal(shared_ducklake.table(name).read_polars().sort("x"), data)


@pytest.mark.requires_spec(">=1.1")
def test_delete_schema_with_nested_schema_without_cascade_raises(
    shared_ducklake: dl.Ducklake, random_schema_name: str, nested_schema_name: dl.QualifiedName
) -> None:
    # Act
    with pytest.raises(ValueError, match="not empty"):
        shared_ducklake.delete_schema(random_schema_name)

    # Assert
    assert nested_schema_name in shared_ducklake.list_schemas()


@pytest.mark.requires_spec(">=1.1")
@pytest.mark.parametrize("use_transaction", [False, True])
def test_delete_schema_cascade_deletes_nested_schemas(
    shared_ducklake: dl.Ducklake,
    random_schema_name: str,
    nested_schema_name: dl.QualifiedName,
    random_table_name: str,
    use_transaction: bool,
) -> None:
    # Arrange
    shared_ducklake.create_schema((*nested_schema_name, "grandchild"))
    shared_ducklake.create_table((*nested_schema_name, random_table_name), {"x": dl.Int64()})
    shared_ducklake.create_view(
        (*nested_schema_name, "grandchild", random_table_name), "SELECT 1 AS x"
    )
    snapshot = shared_ducklake.get_latest_snapshot()

    # Act
    if use_transaction:
        with shared_ducklake.transaction() as tx:
            tx.delete_schema(random_schema_name, cascade=True)
    else:
        shared_ducklake.delete_schema(random_schema_name, cascade=True)

    # Assert
    assert shared_ducklake.get_latest_snapshot().id == snapshot.id + 1
    assert all(schema[0] != random_schema_name for schema in shared_ducklake.list_schemas())


@pytest.mark.differential
@pytest.mark.requires_spec(">=1.1")
def test_read_duckdb_nested_schemas(duckdb_nested_schema_ducklake: dl.Ducklake) -> None:
    # Act
    schemas = duckdb_nested_schema_ducklake.list_schemas()
    table = duckdb_nested_schema_ducklake.table(("parent", "child", "test"))

    # Assert
    assert sorted(schemas) == [("main",), ("parent",), ("parent", "child")]
    assert_frame_equal(table.read_polars(), pl.DataFrame({"x": [1]}, schema={"x": pl.Int32}))


@pytest.mark.differential
@pytest.mark.requires_spec(">=1.1")
def test_duckdb_reads_nested_schemas(
    shared_ducklake: dl.Ducklake, nested_schema_name: dl.QualifiedName, random_table_name: str
) -> None:
    # Arrange
    table = shared_ducklake.create_table(
        (*nested_schema_name, random_table_name), {"x": dl.Int64()}
    )
    table.write_polars(pl.DataFrame({"x": [1, 2]}))

    # Act
    result = table.scan_duckdb().pl()

    # Assert
    assert sorted(result["x"].to_list()) == [1, 2]


@pytest.mark.differential
@pytest.mark.requires_spec(">=1.1")
def test_delete_orphaned_files_keeps_nested_schema_files(
    duckdb_nested_schema_ducklake: dl.Ducklake,
) -> None:
    # Arrange
    # NOTE: Enough rows are inserted to exceed the data inlining limit such that DuckDB writes a
    #  Parquet file into the nested schema's directory.
    duckdb_nested_schema_ducklake.execute_sql(
        "INSERT INTO parent.child.test SELECT range::INTEGER FROM range(1000)"
    )

    # Act
    deleted = duckdb_nested_schema_ducklake.delete_orphaned_files(cleanup_all=True)

    # Assert
    assert deleted == []
    table = duckdb_nested_schema_ducklake.table(("parent", "child", "test"))
    assert table.read_polars().height == 1001


@pytest.mark.differential
@pytest.mark.requires_spec(">=1.1")
def test_delete_duckdb_nested_schema_cascade(duckdb_nested_schema_ducklake: dl.Ducklake) -> None:
    # Act
    duckdb_nested_schema_ducklake.delete_schema("parent", cascade=True)

    # Assert
    assert duckdb_nested_schema_ducklake.list_schemas() == [("main",)]
