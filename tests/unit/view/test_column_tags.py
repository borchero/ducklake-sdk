import pytest

import ducklake as dl
import ducklake.exceptions as dlexc

pytestmark = pytest.mark.requires_spec(">=1.1")


@pytest.fixture()
def view(shared_ducklake: dl.Ducklake, random_table_name: str, random_view_name: str) -> dl.View:
    shared_ducklake.create_table(random_table_name, {"x": dl.Int64(), "y": dl.Int64()})
    return shared_ducklake.create_view(random_view_name, f"SELECT x, y FROM {random_table_name}")


def test_create_view_with_duplicate_column_tags_raises(
    shared_ducklake: dl.Ducklake, random_view_name: str
) -> None:
    # Act & Assert
    with pytest.raises(ValueError, match="multiple times for column"):
        shared_ducklake.create_view(
            random_view_name,
            "SELECT 1 AS x",
            column_tags={"x": {"comment": "lower"}, "X": {"comment": "upper"}},
        )


def test_view_column_tags(shared_ducklake: dl.Ducklake, view: dl.View) -> None:
    # Arrange
    view.add_column_tag("x", "comment", "first")
    view.add_column_tag("y", "owner", "me")

    # Act
    with shared_ducklake.transaction() as tx:
        tx_view = tx.view(view.name)
        tx_view.add_column_tag("X", "comment", "overwritten")
        tx_view.remove_column_tag("Y", "owner")
        uncommitted_column_tags = tx_view.column_tags

    # Assert
    expected = {"x": {"comment": "overwritten"}}
    assert uncommitted_column_tags == expected
    assert view.column_tags == expected


@pytest.mark.parametrize("column", ["x", "missing"])
def test_remove_missing_view_column_tag_raises(view: dl.View, column: str) -> None:
    # Arrange
    view.add_column_tag("x", "owner", "me")

    # Act & Assert
    with pytest.raises(dlexc.NotFoundError):
        view.remove_column_tag(column, "comment")
