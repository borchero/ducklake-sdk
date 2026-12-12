import duckdb
import pytest
from _testutils import assert_ducklake_catalogs_equal

import ducklake as dl


@pytest.mark.differential
@pytest.mark.requires_spec(">=1.1")
def test_match_reference_view_column_tags(
    ducklake: dl.Ducklake,
    catalog_url: str,
    reference_catalog_url: str,
    reference_duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    # Arrange
    ducklake.create_table("test", {"x": dl.Int64(), "y": dl.Int64()})
    view = ducklake.create_view("v", "SELECT x, y FROM test")
    reference_duckdb_connection.execute("CREATE TABLE test (x BIGINT, y BIGINT)")
    reference_duckdb_connection.execute("CREATE VIEW v AS SELECT x, y FROM test")

    # Act
    view.add_column_tag("x", "comment", "first")
    view.add_column_tag("y", "comment", "second")
    view.add_column_tag("X", "comment", "overwritten")

    reference_duckdb_connection.execute("COMMENT ON COLUMN v.x IS 'first'")
    reference_duckdb_connection.execute("COMMENT ON COLUMN v.y IS 'second'")
    reference_duckdb_connection.execute("COMMENT ON COLUMN v.X IS 'overwritten'")

    # Assert
    assert_ducklake_catalogs_equal(
        reference_catalog_url,
        catalog_url,
        # NOTE: The SDK normalizes the SQL of views.
        extra_ignored_columns={"ducklake_view": ["sql"]},
    )


@pytest.mark.differential
@pytest.mark.requires_spec(">=1.1")
def test_match_reference_create_view_with_column_tags(
    ducklake: dl.Ducklake,
    catalog_url: str,
    reference_catalog_url: str,
    reference_duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    # Arrange
    ducklake.create_table("test", {"x": dl.Int64(), "y": dl.Int64()})
    reference_duckdb_connection.execute("CREATE TABLE test (x BIGINT, y BIGINT)")

    # Act
    ducklake.create_view(
        "v",
        "SELECT x, y FROM test",
        tags={"comment": "view"},
        column_tags={"x": {"comment": "first"}, "y": {"comment": "second"}},
    )

    reference_duckdb_connection.execute("BEGIN")
    reference_duckdb_connection.execute("CREATE VIEW v AS SELECT x, y FROM test")
    reference_duckdb_connection.execute("COMMENT ON VIEW v IS 'view'")
    reference_duckdb_connection.execute("COMMENT ON COLUMN v.x IS 'first'")
    reference_duckdb_connection.execute("COMMENT ON COLUMN v.y IS 'second'")
    reference_duckdb_connection.execute("COMMIT")

    # Assert
    assert_ducklake_catalogs_equal(
        reference_catalog_url,
        catalog_url,
        extra_ignored_columns={
            # NOTE: The SDK normalizes the SQL of views.
            "ducklake_view": ["sql"],
            # NOTE: DuckDB additionally records the comments as `altered_view` as they are
            #  separate statements.
            "ducklake_snapshot_changes": ["changes_made"],
        },
    )


@pytest.mark.differential
@pytest.mark.requires_spec(">=1.1")
def test_parse_reference_view_column_tags(
    reference_catalog_url: str,
    reference_duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    # Arrange
    reference_duckdb_connection.execute("CREATE TABLE test (x BIGINT, y BIGINT, z BIGINT)")
    reference_duckdb_connection.execute("CREATE VIEW v AS SELECT x, y, z FROM test")
    reference_duckdb_connection.execute("COMMENT ON COLUMN v.x IS 'first'")
    reference_duckdb_connection.execute("COMMENT ON COLUMN v.y IS 'second'")
    reference_duckdb_connection.execute("COMMENT ON COLUMN v.y IS NULL")
    reference_duckdb_connection.execute("COMMENT ON COLUMN v.z IS ''")

    # Act
    with dl.connect(reference_catalog_url) as reference_ducklake:
        column_tags = reference_ducklake.get_view("v").column_tags

    # Assert
    assert column_tags == {"x": {"comment": "first"}, "z": {"comment": ""}}


@pytest.mark.differential
def test_parse_reference_removed_comments(
    reference_catalog_url: str,
    reference_duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    # Arrange
    reference_duckdb_connection.execute("CREATE TABLE test (x BIGINT)")
    reference_duckdb_connection.execute("CREATE VIEW v AS SELECT x FROM test")
    for target in ["TABLE test", "COLUMN test.x", "VIEW v"]:
        reference_duckdb_connection.execute(f"COMMENT ON {target} IS 'comment'")
        reference_duckdb_connection.execute(f"COMMENT ON {target} IS NULL")

    # Act
    with dl.connect(reference_catalog_url) as reference_ducklake:
        table = reference_ducklake.table("test")
        view = reference_ducklake.get_view("v")

    # Assert
    assert table.tags == {}
    assert table.schema.columns[0].tags == {}
    assert view.tags == {}
