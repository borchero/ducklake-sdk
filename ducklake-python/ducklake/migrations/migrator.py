from __future__ import annotations

import importlib.util
import inspect
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from ..exceptions import MigrationError

if TYPE_CHECKING:
    import datetime as dt
    from collections.abc import Callable

    from ..ducklake import Ducklake
    from ..transaction import Transaction


@dataclass(frozen=True)
class MigrationStatus:
    """The status of a single migration."""

    #: The name of the migration, i.e., its file name without the extension.
    name: str
    #: The batch in which the migration was applied, `None` if pending.
    batch: int | None
    #: The time at which the migration was applied, `None` if pending.
    applied_at: dt.datetime | None
    #: Whether the migration file exists (`False` if it was deleted after being applied).
    file_exists: bool

    @property
    def is_pending(self) -> bool:
        """Whether the migration has not been applied yet."""
        return self.batch is None


@dataclass(frozen=True)
class Migrator:
    """Applies migrations from a directory to a DuckLake.

    Migrations are Python files named `YYYY_MM_DD_HHMMSS_<name>.py` which define a function
    `up(tx)` that makes all changes through the given :class:`~ducklake.Transaction`. They are
    applied in the order of their file names.

    Raises:
        FileNotFoundError: If the directory does not exist.
    """

    #: The DuckLake to apply the migrations to.
    ducklake: Ducklake
    #: The directory containing the migration files.
    path: str | Path = "migrations"

    def __post_init__(self) -> None:
        if not Path(self.path).is_dir():
            raise FileNotFoundError(f"migrations directory '{self.path}' does not exist")

    def pending(self) -> list[str]:
        """The names of all pending migrations, in the order of application.

        Raises:
            MigrationError: If the directory contains a file with an invalid migration name.
        """
        applied = {name for name, _, _ in self.ducklake._pyducklake.applied_migrations()}
        return [name for name in self._collect_migrations() if name not in applied]

    def status(self) -> list[MigrationStatus]:
        """The status of all migrations, ordered by name.

        This includes applied migrations whose file no longer exists.

        Raises:
            MigrationError: If the directory contains a file with an invalid migration name.
        """
        files = self._collect_migrations()
        applied = {
            name: (batch, applied_at)
            for name, batch, applied_at in self.ducklake._pyducklake.applied_migrations()
        }
        return [
            MigrationStatus(
                name=name,
                batch=applied[name][0] if name in applied else None,
                applied_at=applied[name][1] if name in applied else None,
                file_exists=name in files,
            )
            for name in sorted(files.keys() | applied.keys())
        ]

    def run(self) -> list[str]:
        """Apply all pending migrations.

        Each migration is committed in its own transaction together with its applied record. All
        migrations of one call share the same batch number. All files are loaded before the first
        migration is applied. If a migration fails, the run stops and the exception propagates;
        previously applied migrations stay applied.

        Returns:
            The names of the applied migrations, in the order of application.

        Raises:
            ReadonlyDucklakeError: If the DuckLake is read-only or time traveled.
            MigrationError: If a migration cannot be loaded.
        """
        files = self._collect_migrations()

        self.ducklake._pyducklake.ensure_migrations_table()
        applied = self.ducklake._pyducklake.applied_migrations()
        applied_names = {name for name, _, _ in applied}
        batch = max((batch for _, batch, _ in applied), default=0) + 1

        migrations = {
            name: _load_up(name, file) for name, file in files.items() if name not in applied_names
        }
        for name, migration in migrations.items():
            tx = self.ducklake._transaction_for_migration(
                name,
                batch,
                author="ducklake-sdk",
                message=name,
                extra_info=json.dumps({"migration": name, "batch": batch}),
            )
            migration(tx)
            tx.commit()
        return list(migrations)

    def _collect_migrations(self) -> dict[str, Path]:
        files: dict[str, Path] = {}
        for file in sorted(Path(self.path).iterdir()):
            if file.suffix != ".py" or file.name.startswith("_") or not file.is_file():
                continue
            _validate_name(file.stem)
            files[file.stem] = file
        return files


def _validate_name(name: str) -> None:
    # NOTE: The maximum length matches the catalog column that stores the name.
    if not re.fullmatch(r"\d{4}_\d{2}_\d{2}_\d{6}_[a-z0-9_]+", name) or len(name) > 255:
        raise MigrationError(
            f"migration '{name}' has an invalid name: the name must have the form "
            "YYYY_MM_DD_HHMMSS_<name> where <name> consists of lowercase letters, digits, and "
            "underscores, and it must not exceed 255 characters"
        )


def _load_up(name: str, file: Path) -> Callable[[Transaction], None]:
    # NOTE: File names start with digits and cannot be imported regularly. The module is
    #  registered in `sys.modules` as libraries like `dataclasses` look classes' modules up there.
    module_name = f"_ducklake_migration_{name}"
    spec = importlib.util.spec_from_file_location(module_name, file)
    if spec is None or spec.loader is None:
        raise MigrationError(f"migration '{name}' could not be loaded from '{file}'")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    try:
        spec.loader.exec_module(module)
    except Exception as e:
        del sys.modules[module_name]
        raise MigrationError(f"migration '{name}' could not be loaded: {e}") from e

    up = getattr(module, "up", None)
    if not callable(up):
        raise MigrationError(f"migration '{name}' does not define a function `up`")
    # NOTE: Calling these would not run the migration, yet it would be recorded as applied.
    if (
        inspect.iscoroutinefunction(up)
        or inspect.isgeneratorfunction(up)
        or inspect.isasyncgenfunction(up)
    ):
        raise MigrationError(f"migration '{name}' must define `up` as a regular function")
    return up
