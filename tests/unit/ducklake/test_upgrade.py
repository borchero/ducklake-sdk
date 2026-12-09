import os
import subprocess
import tempfile
from collections.abc import Iterator
from pathlib import Path
from typing import cast

import polars as pl
import pytest
import sqlalchemy as sa
from _testutils import (
    assert_ducklake_catalogs_equal,
    make_catalog_url,
    make_storage_path,
)
from polars.testing import assert_frame_equal

import ducklake as dl
from ducklake.connect import _sanitize_url
from ducklake.ducklake import _make_duckdb_connection

SNAPSHOTS_PATH = Path(__file__).parent.parent.parent / "_snapshots"


@pytest.fixture(scope="module")
def catalog_latest(catalog: str, storage: str) -> Iterator[str]:
    with (
        tempfile.TemporaryDirectory() as tmpdir,
        make_catalog_url(catalog, Path(tmpdir)) as catalog_url,
        make_storage_path(storage, Path(tmpdir)) as storage_path,
        dl.create(catalog_url, data_path=storage_path),
    ):
        yield catalog_url


def test_upgrade_v01(catalog: str, catalog_url: str, catalog_latest: str) -> None:
    # Arrange
    _load_snapshot(catalog, catalog_url, version="v0.1")

    # Act
    with dl.connect(catalog_url, upgrade=True):
        # Assert
        assert_ducklake_catalogs_equal(
            catalog_latest,
            catalog_url,
            extra_ignored_columns={
                # The `path` is not set to "[name]/" but an empty string in the official migration
                "ducklake_schema": ["path"],
            },
        )


def test_upgrade_v02(catalog: str, catalog_url: str, catalog_latest: str) -> None:
    # Arrange
    _load_snapshot(catalog, catalog_url, version="v0.2")

    # Act
    with dl.connect(catalog_url, upgrade=True):
        # Assert
        assert_ducklake_catalogs_equal(catalog_latest, catalog_url)


def test_upgrade_v03(catalog: str, catalog_url: str, catalog_latest: str) -> None:
    # Arrange
    _load_snapshot(catalog, catalog_url, version="v0.3")

    # Act
    with dl.connect(catalog_url, upgrade=True):
        # Assert
        assert_ducklake_catalogs_equal(catalog_latest, catalog_url)


@pytest.mark.skip_config(
    catalog="mysql",
    reason="The DuckDB MySQL connector incorrectly uses `DATETIME` instead of `TIMESTAMP`.",
)
def test_upgrade_v04(catalog: str, catalog_url: str, catalog_latest: str) -> None:
    # Arrange
    _load_snapshot(catalog, catalog_url, version="v0.4")

    # Act
    with dl.connect(catalog_url, upgrade=True):
        # Assert
        assert_ducklake_catalogs_equal(catalog_latest, catalog_url)


@pytest.mark.differential
def test_upgrade_v10(catalog: str, catalog_url: str, tmp_path: Path) -> None:
    # Arrange
    _load_snapshot(catalog, catalog_url, version="v1.0")
    with make_catalog_url(catalog, tmp_path) as reference_url:
        _load_snapshot(catalog, reference_url, version="v1.0")

        # Act
        with dl.connect(catalog_url, upgrade=True) as ducklake:
            inlined = ducklake.table("inlined").read_polars()
            nested = ducklake.table("nested").read_polars()
        reference = _make_duckdb_connection(
            _sanitize_url(reference_url), attach_options=["AUTOMATIC_MIGRATION"]
        )
        reference.close()

        # Assert
        assert_ducklake_catalogs_equal(
            reference_url,
            catalog_url,
            # NOTE: SQLite has no boolean type: DuckDB uses `BOOLEAN` when adding columns in
            #  migrations but `BIGINT` when creating new catalogs (which the SDK does for both).
            ignored_column_types=(
                dict.fromkeys(
                    ["ducklake_file_column_stats", "ducklake_table_column_stats"],
                    ["min_is_exact", "max_is_exact"],
                )
                if catalog == "sqlite"
                else None
            ),
        )
    assert_frame_equal(
        inlined.sort("id"),
        pl.DataFrame({"id": [1, 3], "name": ["a", "c"], "value": [None, 1.5]}),
    )
    assert nested.to_dicts() == [{"id": 1, "s": {"a": 1, "c": 2}}]


@pytest.mark.differential
def test_upgrade_v10_keeps_cleared_bounds_unknown(
    catalog: str, catalog_url: str, catalog_engine: sa.Engine
) -> None:
    # Arrange
    _load_snapshot(catalog, catalog_url, version="v1.0")

    # Act
    with dl.connect(catalog_url, upgrade=True) as ducklake:
        ducklake.table("retyped").write_polars(pl.DataFrame({"f": [1.0, 2.0]}))

    # Assert
    with catalog_engine.connect() as conn:
        bounds = conn.execute(
            sa.text(
                "SELECT s.min_value, s.max_value FROM ducklake_table_column_stats s "
                "JOIN ducklake_table t ON t.table_id = s.table_id "
                "WHERE t.table_name = 'retyped' AND t.end_snapshot IS NULL"
            )
        ).all()
    assert [tuple(row) for row in bounds] == [(None, None)]


# -------------------------------------------- UTILS -------------------------------------------- #


def _load_snapshot(catalog: str, url: str, *, version: str) -> None:
    args = _sanitize_url(url)
    env: dict[str, str] = {}
    match catalog:
        case "sqlite":
            cmd = ["sqlite3", args.database]
        case "postgres":
            cmd = [
                "psql",
                "-h",
                args.host,
                "-p",
                str(args.port or 5432),
                "-U",
                args.username,
                "-d",
                args.database,
            ]
            if args.password is not None:
                env = {"PGPASSWORD": args.password}
        case "mysql":
            cmd = [
                "mysql",
                "-h",
                args.host,
                "-P",
                str(args.port or 3306),
                "-u",
                args.username,
                f"-p{args.password}",
                args.database,
            ]

    snapshot_path = SNAPSHOTS_PATH / version / "catalogs" / f"{catalog}.sql"
    with snapshot_path.open() as f:
        subprocess.run(cast("list[str]", cmd), stdin=f, check=True, env={**os.environ, **env})
