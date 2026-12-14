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
    ducklake.create_table("test", {"x": dl.Int64()})
    view = ducklake.create_view("v", "SELECT x FROM test")
    reference_duckdb_connection.execute("CREATE TABLE test (x BIGINT)")
    reference_duckdb_connection.execute("CREATE VIEW v AS SELECT x FROM test")

    # Act
    view.add_column_tag("x", "comment", "value")
    reference_duckdb_connection.execute("COMMENT ON COLUMN v.x IS 'value'")

    # Assert
    assert_ducklake_catalogs_equal(
        reference_catalog_url,
        catalog_url,
        # NOTE: The SDK normalizes the SQL of views.
        extra_ignored_columns={"ducklake_view": ["sql"]},
    )


@pytest.mark.differential
@pytest.mark.requires_spec(">=1.1")
def test_parse_reference_view_column_tags(
    reference_catalog_url: str,
    reference_duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    # Arrange
    reference_duckdb_connection.execute("CREATE TABLE test (x BIGINT, y BIGINT)")
    reference_duckdb_connection.execute("CREATE VIEW v AS SELECT x, y FROM test")
    reference_duckdb_connection.execute("COMMENT ON COLUMN v.x IS 'value'")
    reference_duckdb_connection.execute("COMMENT ON COLUMN v.y IS 'removed'")
    reference_duckdb_connection.execute("COMMENT ON COLUMN v.y IS NULL")

    # Act
    with dl.connect(reference_catalog_url) as reference_ducklake:
        column_tags = reference_ducklake.get_view("v").column_tags

    # Assert
    assert column_tags == {"x": {"comment": "value"}}
