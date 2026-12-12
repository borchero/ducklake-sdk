import pytest

import ducklake as dl
import ducklake.exceptions as dlexc

pytestmark = pytest.mark.requires_spec(">=1.1")


@pytest.fixture()
def view(shared_ducklake: dl.Ducklake, random_table_name: str, random_view_name: str) -> dl.View:
    shared_ducklake.create_table(random_table_name, {"x": dl.Int64(), "y": dl.Int64()})
    return shared_ducklake.create_view(random_view_name, f"SELECT x, y FROM {random_table_name}")


def test_create_view_with_column_tags(
    shared_ducklake: dl.Ducklake, random_table_name: str, random_view_name: str
) -> None:
    # Arrange
    shared_ducklake.create_table(random_table_name, {"x": dl.Int64(), "y": dl.Int64()})

    # Act
    view = shared_ducklake.create_view(
        random_view_name,
        f"SELECT x, y FROM {random_table_name}",
        column_tags={"x": {"comment": "first", "owner": "me"}, "y": {}},
    )

    # Assert
    expected = {"x": {"comment": "first", "owner": "me"}}
    assert view.column_tags == expected
    assert shared_ducklake.get_view(random_view_name).column_tags == expected


def test_create_view_with_duplicate_column_tags_raises(
    shared_ducklake: dl.Ducklake, random_table_name: str, random_view_name: str
) -> None:
    # Arrange
    shared_ducklake.create_table(random_table_name, {"x": dl.Int64()})

    # Act & Assert
    with pytest.raises(ValueError, match="multiple times for column"):
        shared_ducklake.create_view(
            random_view_name,
            f"SELECT x FROM {random_table_name}",
            column_tags={"x": {"comment": "lower"}, "X": {"comment": "upper"}},
        )


def test_add_view_column_tag(shared_ducklake: dl.Ducklake, view: dl.View) -> None:
    # Act
    view.add_column_tag("x", "comment", "first")
    view.add_column_tag("y", "comment", "second")
    view.add_column_tag("X", "comment", "overwritten")

    # Assert
    expected = {"x": {"comment": "overwritten"}, "y": {"comment": "second"}}
    assert view.column_tags == expected
    assert shared_ducklake.get_view(view.name).column_tags == expected


def test_remove_view_column_tag(shared_ducklake: dl.Ducklake, view: dl.View) -> None:
    # Arrange
    view.add_column_tag("x", "comment", "first")
    view.add_column_tag("x", "owner", "me")

    # Act
    view.remove_column_tag("x", "comment")
    view.remove_column_tag("X", "owner")

    # Assert
    assert shared_ducklake.get_view(view.name).column_tags == {}


@pytest.mark.parametrize("column", ["x", "missing"])
def test_remove_missing_view_column_tag_raises(view: dl.View, column: str) -> None:
    # Arrange
    view.add_column_tag("x", "owner", "me")

    # Act & Assert
    with pytest.raises(dlexc.NotFoundError):
        view.remove_column_tag(column, "comment")


def test_add_view_column_tag_in_transaction(shared_ducklake: dl.Ducklake, view: dl.View) -> None:
    # Act
    with shared_ducklake.transaction() as tx:
        tx_view = tx.view(view.name)
        tx_view.add_column_tag("x", "comment", "first")
        tx_view.add_column_tag("y", "comment", "second")
        tx_view.remove_column_tag("y", "comment")
        tx_view.add_column_tag("x", "comment", "overwritten")

    # Assert
    assert shared_ducklake.get_view(view.name).column_tags == {"x": {"comment": "overwritten"}}


def test_transaction_view_column_tags_include_uncommitted_changes(
    shared_ducklake: dl.Ducklake, view: dl.View
) -> None:
    # Arrange
    view.add_column_tag("y", "comment", "committed")

    # Act
    with shared_ducklake.transaction() as tx:
        tx_view = tx.view(view.name)
        tx_view.add_column_tag("x", "comment", "uncommitted")
        column_tags = tx_view.column_tags

    # Assert
    assert column_tags == {"x": {"comment": "uncommitted"}, "y": {"comment": "committed"}}


def test_add_view_column_tag_then_delete_view(shared_ducklake: dl.Ducklake, view: dl.View) -> None:
    # Arrange
    name = view.name

    # Act
    with shared_ducklake.transaction() as tx:
        tx.view(name).add_column_tag("x", "comment", "value")
        tx.delete_view(name)

    # Assert
    with pytest.raises(dlexc.NotFoundError):
        shared_ducklake.get_view(name)
