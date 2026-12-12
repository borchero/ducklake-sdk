from typing import Literal

import pytest

import ducklake as dl
import ducklake.exceptions as dlexc


@pytest.mark.parametrize("if_not_exists", ["fail", "skip"])
def test_delete_view(
    shared_ducklake: dl.Ducklake,
    random_view_name: str,
    if_not_exists: Literal["fail", "skip"],
) -> None:
    # Arrange
    view = shared_ducklake.create_view(random_view_name, "SELECT 1 AS x")

    # Act
    with shared_ducklake.transaction() as tx:
        tx.delete_view(view.name, if_not_exists=if_not_exists)

    # Assert
    assert ("main", random_view_name) not in {item.name for item in shared_ducklake.list_views()}


def test_view(shared_ducklake: dl.Ducklake, random_view_name: str) -> None:
    # Arrange
    shared_ducklake.create_view(random_view_name, "SELECT 1 AS x", tags={"owner": "me"})

    # Act
    with shared_ducklake.transaction() as tx:
        view = tx.view(random_view_name)

        # Assert
        assert view.name == ("main", random_view_name)
        assert view.tags == {"owner": "me"}
        assert view.get_tag("owner") == "me"


def test_view_missing_raises(shared_ducklake: dl.Ducklake, random_view_name: str) -> None:
    # Act & Assert
    with shared_ducklake.transaction() as tx, pytest.raises(dlexc.NotFoundError):
        tx.view(random_view_name)


def test_list_views_reflects_transaction_changes(
    shared_ducklake: dl.Ducklake, random_schema_name: str, random_view_name: str
) -> None:
    # Arrange
    deleted_view_name = random_view_name + "_deleted"
    shared_ducklake.create_schema(random_schema_name)
    shared_ducklake.create_view(deleted_view_name, "SELECT 1 AS x")
    shared_ducklake.create_view((random_schema_name, random_view_name), "SELECT 1 AS x")

    # Act
    with shared_ducklake.transaction() as tx:
        tx.delete_view(deleted_view_name)
        all_views = tx.list_views()
        schema_views = tx.list_views(schema=random_schema_name)

    # Assert
    all_view_names = {view.name for view in all_views}
    assert dl.QualifiedName("main", deleted_view_name) not in all_view_names
    assert dl.QualifiedName(random_schema_name, random_view_name) in all_view_names
    assert [view.name for view in schema_views] == [
        dl.QualifiedName(random_schema_name, random_view_name)
    ]
