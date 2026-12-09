from pathlib import Path

import pytest
import sqlalchemy as sa

import ducklake as dl
import ducklake.exceptions as dlexc
from ducklake.connect import _sanitize_url


def test_create_connect(catalog_url: str, storage_path: str, spec_version: str) -> None:
    # Act & Assert
    dl.create(catalog_url, data_path=storage_path, _spec_version=spec_version)
    dl.connect(catalog_url)


def test_create_connect_sqlalchemy_url(
    catalog_url: str, storage_path: str, spec_version: str
) -> None:
    # Arrange
    sa_url = sa.make_url(catalog_url)

    # Act & Assert
    dl.create(sa_url, data_path=storage_path, _spec_version=spec_version)
    dl.connect(sa_url)


def test_connection_time_zone_is_not_persisted(
    catalog_url: str, storage_path: str, spec_version: str
) -> None:
    # Arrange
    with dl.create(
        catalog_url, data_path=storage_path, time_zone="Europe/Berlin", _spec_version=spec_version
    ) as created:
        # Act
        readonly = created.readonly()
        with (
            dl.connect(catalog_url) as connected,
            dl.connect(catalog_url, time_zone="America/New_York") as configured,
        ):
            # Assert
            assert created.time_zone == "Europe/Berlin"
            assert readonly.time_zone == "Europe/Berlin"
            assert connected.time_zone == "UTC"
            assert configured.time_zone == "America/New_York"


def test_invalid_connection_time_zone_fails_before_creation(
    catalog_url: str, storage_path: str, spec_version: str
) -> None:
    # Act & Assert
    with pytest.raises(ValueError, match="invalid time zone 'invalid'"):
        dl.create(
            catalog_url, data_path=storage_path, time_zone="invalid", _spec_version=spec_version
        )


def test_fail_recreate(catalog_url: str, storage_path: str, spec_version: str) -> None:
    # Arrange
    dl.create(catalog_url, data_path=storage_path, _spec_version=spec_version)

    # Act & Assert
    with pytest.raises(dlexc.AlreadyInitializedError):
        dl.create(catalog_url, data_path=storage_path, _spec_version=spec_version)


def test_fail_connect_when_not_created(catalog_url: str) -> None:
    # Act & Assert
    with pytest.raises(dlexc.NotInitializedError):
        dl.connect(catalog_url)


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("sqlite:///path/to/db.db", 'Ducklake(url="sqlite:///path/to/db.db")'),
        (
            "postgresql://user:secret@localhost:5432/db",
            'Ducklake(url="postgresql://user:***@localhost:5432/db")',
        ),
        (
            "mysql://user:p%40ss@localhost:3306/db",
            'Ducklake(url="mysql://user:***@localhost:3306/db")',
        ),
    ],
)
def test_ducklake_repr(url: str, expected: str) -> None:
    # Arrange
    ducklake = dl.Ducklake.__new__(dl.Ducklake)
    ducklake._connection_args = _sanitize_url(url)

    # Act
    actual = repr(ducklake)

    # Assert
    assert actual == expected


def test_data_path(catalog: str, spec_version: str, tmp_path: Path) -> None:
    # The data path is normalized on creation into a directory, which is only deterministic for a
    # known local path, so this assertion is restricted to the SQLite catalog.
    if catalog != "sqlite":
        pytest.skip("The data path assertion is only run against the SQLite catalog.")

    # Arrange
    catalog_url = f"sqlite:///{tmp_path}/catalog.db"
    data_path = tmp_path / "data"

    # Act
    with dl.create(catalog_url, data_path=str(data_path), _spec_version=spec_version) as lake:
        # Assert
        assert lake.metadata["data_path"] == f"{data_path.as_posix()}/"


# ----------------------------------------------------------------------------------------------- #
#                                          URL PARSING                                            #
# ----------------------------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("sqlite:///path/to/db.db", "sqlite:///path/to/db.db"),
        ("sqlite:///path/to/db.db?mode=ro", "sqlite:///path/to/db.db?mode=ro"),
        ("postgresql://localhost", "postgresql://localhost"),
        ("postgresql://user@localhost", "postgresql://user@localhost"),
        (
            "postgresql://user:pass@localhost:5432/db",
            "postgresql://user:***@localhost:5432/db",
        ),
        (
            "postgresql://user:pass@localhost:5432/db?sslmode=require",
            "postgresql://user:***@localhost:5432/db?sslmode=require",
        ),
        ("mysql://user:pass@localhost:3306/db", "mysql://user:***@localhost:3306/db"),
        ("postgresql://[::1]:5432/db", "postgresql://[::1]:5432/db"),
    ],
)
def test_connection_args_str(url: str, expected: str) -> None:
    # Act
    args = _sanitize_url(url)
    actual = str(args)

    # Assert
    assert actual == expected


def test_connection_args_supports_dialect_with_driver() -> None:
    # Act
    args = _sanitize_url("postgresql+psycopg2://localhost/db")

    # Assert
    assert args.dialect == "postgresql"


def test_connection_args_unsupported_dialect_raises() -> None:
    # Act & Assert
    with pytest.raises(ValueError, match="Dialect 'oracle' is currently not supported"):
        _sanitize_url("oracle://user:pass@localhost/db")


def test_connection_args_sqlite_requires_database() -> None:
    # Act & Assert
    with pytest.raises(ValueError, match="Database must be provided"):
        _sanitize_url("sqlite://")


def test_connection_args_postgres_requires_host() -> None:
    # Act & Assert
    with pytest.raises(ValueError, match="Host must be provided"):
        _sanitize_url("postgresql:///db")


def test_connection_args_url_decodes_credentials() -> None:
    # Act
    args = _sanitize_url("postgresql://us%40er:p%40ss@localhost/db")

    # Assert
    assert args.username == "us@er"
    assert args.password == "p@ss"


def test_connection_args_accepts_sqlalchemy_url() -> None:
    # Arrange
    url = sa.make_url("postgresql://user:pass@localhost:5432/db")

    # Act
    args = _sanitize_url(url)

    # Assert
    assert args.dialect == "postgresql"
    assert args.username == "user"
    assert args.host == "localhost"
    assert args.port == 5432
    assert args.database == "db"
