import datetime as dt
import re
import sys
import traceback
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Annotated, NoReturn

import tomllib
import typer

from ..connect import connect
from ..exceptions import MigrationError
from .migrator import Migrator, _validate_name

migrate_app = typer.Typer(help="Manage migrations.", no_args_is_help=True)

DEFAULT_PATH = Path("migrations")

PathOption = Annotated[
    Path | None,
    typer.Option(
        help="The directory containing the migration files. Defaults to "
        "`tool.ducklake.migrations.path` in pyproject.toml or to 'migrations'."
    ),
]
CatalogUrlOption = Annotated[
    str, typer.Option(envvar="DUCKLAKE_CATALOG_URL", help="The URL of the catalog database.")
]


@migrate_app.command()
def new(
    name: Annotated[str, typer.Argument(help="The name of the migration, e.g. create_events.")],
    path: PathOption = None,
) -> None:
    """Create a new migration file."""
    path = _resolve_path(path)
    name = _to_snake_case(name)
    if not name:
        _fail("the migration name must contain at least one letter or digit")
    stem = f"{dt.datetime.now(dt.UTC).strftime('%Y_%m_%d_%H%M%S')}_{name}"
    try:
        _validate_name(stem)
    except MigrationError as e:
        _fail(e)
    if path.is_dir() and any(file.stem.split("_", 4)[-1] == name for file in path.glob("*.py")):
        _fail(f"a migration named '{name}' already exists in '{path}'")

    path.mkdir(parents=True, exist_ok=True)
    file = path / f"{stem}.py"
    file.write_text("import ducklake as dl\n\n\ndef up(tx: dl.Transaction) -> None:\n    ...\n")
    typer.echo(f"Created migration: {file}")


@migrate_app.command()
def up(catalog_url: CatalogUrlOption, path: PathOption = None) -> None:
    """Apply all pending migrations."""
    with _migrator(catalog_url, _resolve_path(path)) as migrator:
        applied = migrator.run()
    typer.echo("\n".join(f"Applied {name}" for name in applied) or "Nothing to migrate.")


@migrate_app.command()
def status(catalog_url: CatalogUrlOption, path: PathOption = None) -> None:
    """Show the status of all migrations."""
    with _migrator(catalog_url, _resolve_path(path)) as migrator:
        migrations = migrator.status()
    width = max((len(migration.name) for migration in migrations), default=0)
    for migration in migrations:
        state = "pending" if migration.is_pending else f"batch {migration.batch}"
        missing = "" if migration.file_exists else " (file missing)"
        typer.echo(f"{migration.name.ljust(width)}  {state}{missing}")
    if not migrations:
        typer.echo("No migrations found.")


# ------------------------------------------- UTILS --------------------------------------------- #


def _resolve_path(path: Path | None) -> Path:
    if path is not None:
        return path
    cwd = Path.cwd()
    for directory in (cwd, *cwd.parents):
        pyproject = directory / "pyproject.toml"
        if pyproject.is_file():
            try:
                config = tomllib.loads(pyproject.read_text())
            except (tomllib.TOMLDecodeError, UnicodeDecodeError) as e:
                _fail(f"failed to parse '{pyproject}': {e}")
            migrations = config.get("tool", {}).get("ducklake", {}).get("migrations", {})
            if "path" in migrations:
                configured = migrations["path"]
                if not isinstance(configured, str) or not configured:
                    _fail(
                        f"'tool.ducklake.migrations.path' in '{pyproject}' "
                        "must be a non-empty string"
                    )
                # Relative paths are relative to the directory containing the pyproject.toml
                return directory / configured
        # Do not search beyond the root of the project
        if (directory / ".git").exists():
            break
    return DEFAULT_PATH


@contextmanager
def _migrator(catalog_url: str, path: Path) -> Generator[Migrator]:
    try:
        with connect(catalog_url) as lake:
            yield Migrator(lake, path)
    except (MigrationError, FileNotFoundError) as e:
        _fail(e)


def _fail(error: Exception | str) -> NoReturn:
    if isinstance(error, Exception) and error.__cause__ is not None:
        sys.stderr.write("".join(traceback.format_exception(error.__cause__)))
    typer.echo(f"error: {error}", err=True)
    raise typer.Exit(1)


def _to_snake_case(name: str) -> str:
    # Insert underscores at camel case boundaries, e.g. "CreateHTTPTable" -> "create_http_table"
    name = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name)
    name = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", name)
    return re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")
