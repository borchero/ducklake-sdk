import pytest

import ducklake as dl
import ducklake.exceptions as dlexc


def test_list_tables(shared_ducklake: dl.Ducklake, random_table_name: str) -> None:
    # Arrange
    shared_ducklake.create_table(random_table_name, {"x": dl.Int64()})
    shared_ducklake.create_table(random_table_name + "_other", {"y": dl.Varchar()})

    # Act
    tables = shared_ducklake.list_tables()

    # Assert
    table_names = {table.name[-1] for table in tables}
    assert random_table_name in table_names
    assert random_table_name + "_other" in table_names


def test_list_tables_filtered_by_schema(
    shared_ducklake: dl.Ducklake, random_schema_name: str, random_table_name: str
) -> None:
    # Arrange
    shared_ducklake.create_schema(random_schema_name)
    shared_ducklake.create_table((random_schema_name, random_table_name), {"x": dl.Int64()})
    shared_ducklake.create_table(random_table_name + "_main", {"x": dl.Int64()})

    # Act
    tables_in_schema = shared_ducklake.list_tables(schema=random_schema_name)
    tables_in_main = shared_ducklake.list_tables(schema="main")

    # Assert
    schema_names = {t.name for t in tables_in_schema}
    main_names = {t.name for t in tables_in_main}
    assert (random_schema_name, random_table_name) in schema_names
    assert all(name[:-1] == (random_schema_name,) for name in schema_names)
    assert ("main", random_table_name + "_main") in main_names
    assert all(name[:-1] == ("main",) for name in main_names)


def test_table_not_found(shared_ducklake: dl.Ducklake, random_table_name: str) -> None:
    # Act & Assert
    with pytest.raises(dlexc.NotFoundError):
        shared_ducklake.table(random_table_name)


def test_has_table(shared_ducklake: dl.Ducklake, random_table_name: str) -> None:
    # Arrange
    assert not shared_ducklake.has_table(random_table_name)
    shared_ducklake.create_table(random_table_name, {"x": dl.Int64()})

    # Act & Assert
    assert shared_ducklake.has_table(random_table_name)
    assert shared_ducklake.has_table(("main", random_table_name))
    assert not shared_ducklake.has_table(f"nonexistent_schema.{random_table_name}")


def test_table_by_tuple(shared_ducklake: dl.Ducklake, random_table_name: str) -> None:
    # Arrange
    shared_ducklake.create_table(random_table_name, {"x": dl.Int64()})

    # Act
    table = shared_ducklake.table(("main", random_table_name))

    # Assert
    assert table.name == ("main", random_table_name)


def test_table_by_qualified_name(shared_ducklake: dl.Ducklake, random_table_name: str) -> None:
    # Arrange
    shared_ducklake.create_table(random_table_name, {"x": dl.Int64()})

    # Act
    table = shared_ducklake.table(("main", random_table_name))

    # Assert
    assert table.name == ("main", random_table_name)
