import duckdb
import pytest
from _testutils import assert_ducklake_catalogs_equal

import ducklake as dl


@pytest.mark.differential
def test_match_reference_table_double_rename_and_alter(
    ducklake: dl.Ducklake,
    catalog_url: str,
    reference_catalog_url: str,
    reference_duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    # Act
    ducklake.create_table("test", {"x": dl.Int64()})
    with ducklake.transaction() as tx:
        tx.table("test").rename("test_tmp")
        tx.table("test_tmp").rename("test2")
        tx.table("test2").add_column(dl.Column("y", dl.Varchar()))

    reference_duckdb_connection.execute("CREATE TABLE test (x BIGINT)")
    reference_duckdb_connection.execute(
        """BEGIN;
        ALTER TABLE test RENAME TO test_tmp;
        ALTER TABLE test_tmp RENAME TO test2;
        ALTER TABLE test2 ADD COLUMN y VARCHAR;
        COMMIT;
        """
    )

    # Assert
    # NOTE: DuckDB 2.0 erroneously reports the intermediate table name as created.
    assert_ducklake_catalogs_equal(
        reference_catalog_url,
        catalog_url,
        extra_ignored_columns={"ducklake_snapshot_changes": ["changes_made"]},
    )


@pytest.mark.differential
def test_match_reference_create_and_delete(
    ducklake: dl.Ducklake,
    catalog_url: str,
    reference_catalog_url: str,
    reference_duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    # Act
    with ducklake.transaction() as tx:
        tx.create_table("test", {"x": dl.Int64()})
        tx.table("test").rename("test2")
        tx.delete_table("test2")

    reference_duckdb_connection.execute(
        """BEGIN;
        CREATE TABLE test (x BIGINT);
        ALTER TABLE test RENAME TO test2;
        DROP TABLE test2;
        COMMIT;
        """
    )

    # Assert
    assert_ducklake_catalogs_equal(reference_catalog_url, catalog_url)


@pytest.fixture()
def nested_schemas(
    ducklake: dl.Ducklake, reference_duckdb_connection: duckdb.DuckDBPyConnection
) -> None:
    ducklake.create_schema("sales")
    ducklake.create_schema("sales.europe")
    ducklake.create_table(("sales.europe", "orders"), {"x": dl.Int64()})
    ducklake.create_schema("sales.europe.berlin")

    reference_duckdb_connection.execute("CREATE SCHEMA sales")
    reference_duckdb_connection.execute("CREATE SCHEMA sales.europe")
    reference_duckdb_connection.execute("CREATE TABLE sales.europe.orders (x BIGINT)")
    reference_duckdb_connection.execute("CREATE SCHEMA sales.europe.berlin")


@pytest.mark.differential
@pytest.mark.requires_spec(">=1.1")
@pytest.mark.usefixtures("nested_schemas")
def test_match_reference_create_nested_schemas(
    catalog_url: str, reference_catalog_url: str
) -> None:
    # Act & Assert
    # NOTE: Nested schemas are stored in directories named after their (random) UUIDs.
    assert_ducklake_catalogs_equal(
        reference_catalog_url,
        catalog_url,
        extra_ignored_columns={"ducklake_schema": ["path"]},
    )


@pytest.mark.differential
@pytest.mark.requires_spec(">=1.1")
@pytest.mark.usefixtures("nested_schemas")
def test_match_reference_delete_nested_schemas_cascade(
    ducklake: dl.Ducklake,
    catalog_url: str,
    reference_catalog_url: str,
    reference_duckdb_connection: duckdb.DuckDBPyConnection,
) -> None:
    # Act
    ducklake.delete_schema("sales", cascade=True)
    reference_duckdb_connection.execute("DROP SCHEMA sales CASCADE")

    # Assert
    # NOTE: DuckDB orders the changes of the cascading deletion by type.
    assert_ducklake_catalogs_equal(
        reference_catalog_url,
        catalog_url,
        extra_ignored_columns={
            "ducklake_schema": ["path"],
            "ducklake_snapshot_changes": ["changes_made"],
        },
    )
