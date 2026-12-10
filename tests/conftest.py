from __future__ import annotations

import tempfile
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

import ducklake as dl

if TYPE_CHECKING:
    from collections.abc import Iterator

    import sqlalchemy as sa


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--catalog",
        choices=["sqlite", "postgres", "mysql"],
        default="sqlite",
        help="The catalog database to run tests against.",
    )
    parser.addoption(
        "--storage",
        choices=["local", "s3", "gcs", "azure"],
        default="local",
        help="The storage backend to run tests against.",
    )
    parser.addoption(
        "--spec-version",
        choices=["1.0", "1.1"],
        default="1.1",
        help="The version of the DuckLake specification that new catalogs implement.",
    )


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    catalog = config.getoption("--catalog")
    storage = config.getoption("--storage")
    spec_version = config.getoption("--spec-version")
    for item in items:
        # Skip tests based on `skip_config`
        for marker in item.iter_markers():
            if marker.name == "skip_config":
                skip_catalog = marker.kwargs.get("catalog")
                skip_storage = marker.kwargs.get("storage")
                skip_spec_version = marker.kwargs.get("spec_version")
                if (
                    (skip_catalog is None or skip_catalog == catalog)
                    and (skip_storage is None or skip_storage == storage)
                    and (skip_spec_version is None or skip_spec_version == spec_version)
                ):
                    reason = marker.kwargs.get("reason", "skipped by skip_config marker")
                    item.add_marker(pytest.mark.skip(reason=reason))

        # Skip some tests for MySQL due to the connector's current limitations
        if item.get_closest_marker("differential") is not None:
            if catalog == "mysql":
                reason = "The DuckDB MySQL connector is unreliable."
                item.add_marker(pytest.mark.skip(reason=reason))


# ------------------------------------------- OPTIONS ------------------------------------------- #


@pytest.fixture(scope="session")
def spec_version(request: pytest.FixtureRequest) -> str:
    return request.config.getoption("--spec-version")


# ------------------------------------------- CATALOG ------------------------------------------- #


@pytest.fixture(scope="session")
def catalog(request: pytest.FixtureRequest) -> str:
    return request.config.getoption("--catalog")


@pytest.fixture()
def catalog_url(catalog: str, tmp_path: Path) -> Iterator[str]:
    from _testutils import make_catalog_url

    with make_catalog_url(catalog, tmp_path) as url:
        yield url


# ------------------------------------------- STORAGE ------------------------------------------- #


@pytest.fixture(scope="session")
def storage(request: pytest.FixtureRequest) -> str:
    return request.config.getoption("--storage")


@pytest.fixture()
def storage_path(storage: str, tmp_path: Path) -> Iterator[str]:
    from _testutils import make_storage_path

    with make_storage_path(storage, tmp_path) as path:
        yield path


# ------------------------------------------- DUCKLAKE ------------------------------------------ #


@pytest.fixture()
def ducklake(catalog_url: str, storage_path: str, spec_version: str) -> Iterator[dl.Ducklake]:
    with dl.create(catalog_url, data_path=storage_path, _spec_version=spec_version) as ducklake:
        yield ducklake


@pytest.fixture(
    params=[
        0,
        pytest.param(
            10,
            marks=pytest.mark.skip_config(
                catalog="mysql", reason="Data inlining is not yet supported for MySQL."
            ),
        ),
    ],
    ids=["inlining-disabled", "inlining-enabled"],
)
def data_inlining_row_limit(ducklake: dl.Ducklake, request: pytest.FixtureRequest) -> int:
    ducklake.set_metadata(data_inlining_row_limit=request.param)
    return request.param


@pytest.fixture(scope="session")
def shared_ducklake(catalog: str, storage: str, spec_version: str) -> Iterator[dl.Ducklake]:
    from _testutils import make_catalog_url, make_storage_path

    with (
        tempfile.TemporaryDirectory() as tmpdir,
        make_catalog_url(catalog, Path(tmpdir)) as catalog_url,
        make_storage_path(storage, Path(tmpdir)) as storage_path,
        dl.create(catalog_url, data_path=storage_path, _spec_version=spec_version) as ducklake,
    ):
        yield ducklake


# -------------------------------------- SQLALCHEMY ENGINE -------------------------------------- #


@pytest.fixture()
def catalog_engine(catalog_url: str) -> Iterator[sa.Engine]:
    import sqlalchemy as sa

    engine = sa.create_engine(catalog_url)
    try:
        yield engine
    finally:
        engine.dispose()


@pytest.fixture(scope="session")
def shared_catalog_engine(shared_ducklake: dl.Ducklake) -> Iterator[sa.Engine]:
    import sqlalchemy as sa

    engine = sa.create_engine(
        shared_ducklake._connection_args.render_as_string(hide_password=False)
    )
    try:
        yield engine
    finally:
        engine.dispose()
