import re
from collections.abc import Callable
from pathlib import Path

import pytest
from typer.testing import CliRunner

import ducklake as dl
from ducklake.cli import app


@pytest.fixture()
def runner() -> CliRunner:
    return CliRunner()


@pytest.mark.parametrize(
    "name",
    ["create_events_table", "CreateEventsTable", "create-events-table", "create events table"],
)
def test_migrate_new(runner: CliRunner, tmp_path: Path, name: str) -> None:
    # Arrange
    path = tmp_path / "migrations"

    # Act
    result = runner.invoke(app, ["migrate", "new", name, "--path", str(path)])

    # Assert
    assert result.exit_code == 0
    (file,) = path.iterdir()
    assert re.fullmatch(r"\d{4}_\d{2}_\d{2}_\d{6}_create_events_table\.py", file.name)
    assert "def up(tx: dl.Transaction) -> None:" in file.read_text()
    assert result.stdout == f"Created migration: {file}\n"


@pytest.mark.parametrize(
    ("name", "existing", "message"),
    [
        pytest.param("!!!", [], "at least one letter or digit", id="empty"),
        pytest.param(
            "create_events",
            ["2026_01_01_000000_create_events.py"],
            "already exists",
            id="duplicate",
        ),
    ],
)
def test_migrate_new_rejects_invalid_name(
    runner: CliRunner,
    migrations_dir: Path,
    name: str,
    existing: list[str],
    message: str,
) -> None:
    # Arrange
    for file in existing:
        (migrations_dir / file).touch()

    # Act
    result = runner.invoke(app, ["migrate", "new", name, "--path", str(migrations_dir)])

    # Assert
    assert result.exit_code == 1
    assert message in result.stderr
    assert sorted(file.name for file in migrations_dir.iterdir()) == existing


@pytest.mark.parametrize("use_env", [False, True])
def test_migrate_up_and_status(
    runner: CliRunner,
    ducklake: dl.Ducklake,
    catalog_url: str,
    migrations_dir: Path,
    write_migration: Callable[[str, str], Path],
    use_env: bool,
) -> None:
    # Arrange
    write_migration(
        "2026_01_01_000000_create_events",
        """
        def up(tx: dl.Transaction) -> None:
            tx.create_table("events", {"x": dl.Int64()})
        """,
    )
    args = ["--path", str(migrations_dir)]
    env = {}
    if use_env:
        env["DUCKLAKE_CATALOG_URL"] = catalog_url
    else:
        args += ["--catalog-url", catalog_url]

    # Act
    up = runner.invoke(app, ["migrate", "up", *args], env=env)
    status = runner.invoke(app, ["migrate", "status", *args], env=env)

    # Assert
    assert up.exit_code == 0
    assert up.stdout == "Applied 2026_01_01_000000_create_events\n"
    assert status.exit_code == 0
    assert status.stdout == "2026_01_01_000000_create_events  batch 1\n"
    assert ducklake.has_table("events")


def test_migrate_up_failing_migration(
    runner: CliRunner,
    ducklake: dl.Ducklake,
    catalog_url: str,
    migrations_dir: Path,
    write_migration: Callable[[str, str], Path],
) -> None:
    # Arrange
    write_migration(
        "2026_01_01_000000_fail",
        """
        def up(tx: dl.Transaction) -> None:
            raise ValueError("boom")
        """,
    )

    # Act
    result = runner.invoke(
        app, ["migrate", "up", "--path", str(migrations_dir), "--catalog-url", catalog_url]
    )

    # Assert
    assert result.exit_code == 1
    assert isinstance(result.exception, ValueError)
    assert str(result.exception) == "boom"


@pytest.mark.parametrize("command", ["up", "status"])
def test_migrate_requires_catalog_url(runner: CliRunner, command: str) -> None:
    # Act
    result = runner.invoke(app, ["migrate", command], env={"DUCKLAKE_CATALOG_URL": None})

    # Assert
    assert result.exit_code == 2


@pytest.mark.parametrize(
    ("config", "cwd", "expected"),
    [
        pytest.param(None, ".", "migrations", id="default"),
        pytest.param('path = "db/migrations"', ".", "db/migrations", id="configured"),
        pytest.param('path = "db/migrations"', "sub/dir", "db/migrations", id="parent_directory"),
    ],
)
def test_migrate_new_path_from_pyproject(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    config: str | None,
    cwd: str,
    expected: str,
) -> None:
    # Arrange
    (tmp_path / "sub" / "dir").mkdir(parents=True)
    if config is not None:
        (tmp_path / "pyproject.toml").write_text(f"[tool.ducklake.migrations]\n{config}\n")
    monkeypatch.chdir(tmp_path / cwd)

    # Act
    result = runner.invoke(app, ["migrate", "new", "create_events"])

    # Assert
    assert result.exit_code == 0
    base = tmp_path if config is not None else tmp_path / cwd
    (file,) = (base / expected).iterdir()
    assert file.name.endswith("_create_events.py")


def test_migrate_new_path_option_overrides_pyproject(
    runner: CliRunner, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange
    (tmp_path / "pyproject.toml").write_text('[tool.ducklake.migrations]\npath = "configured"\n')
    monkeypatch.chdir(tmp_path)

    # Act
    result = runner.invoke(app, ["migrate", "new", "create_events", "--path", "explicit"])

    # Assert
    assert result.exit_code == 0
    assert not (tmp_path / "configured").exists()
    assert len(list((tmp_path / "explicit").iterdir())) == 1


@pytest.mark.parametrize(
    ("content", "message"),
    [
        pytest.param("[tool.ducklake.migrations]\npath = 1\n", "non-empty string", id="type"),
        pytest.param('[tool.ducklake.migrations]\npath = ""\n', "non-empty string", id="empty"),
        pytest.param("[tool.ducklake\n", "failed to parse", id="invalid_toml"),
    ],
)
def test_migrate_new_invalid_pyproject(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    content: str,
    message: str,
) -> None:
    # Arrange
    (tmp_path / "pyproject.toml").write_text(content)
    monkeypatch.chdir(tmp_path)

    # Act
    result = runner.invoke(app, ["migrate", "new", "create_events"])

    # Assert
    assert result.exit_code == 1
    assert message in result.stderr
    assert [file.name for file in tmp_path.iterdir()] == ["pyproject.toml"]


def test_migrate_up_path_from_pyproject(
    runner: CliRunner,
    ducklake: dl.Ducklake,
    catalog_url: str,
    tmp_path: Path,
    migrations_dir: Path,
    write_migration: Callable[[str, str], Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    write_migration(
        "2026_01_01_000000_create_events",
        """
        def up(tx: dl.Transaction) -> None:
            tx.create_table("events", {"x": dl.Int64()})
        """,
    )
    (tmp_path / "pyproject.toml").write_text('[tool.ducklake.migrations]\npath = "migrations"\n')
    monkeypatch.chdir(tmp_path)

    # Act
    result = runner.invoke(app, ["migrate", "up", "--catalog-url", catalog_url])

    # Assert
    assert result.exit_code == 0
    assert result.stdout == "Applied 2026_01_01_000000_create_events\n"
    assert ducklake.has_table("events")


def test_migrate_new_path_lookup_stops_at_project_root(
    runner: CliRunner, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange
    project = tmp_path / "project"
    (project / ".git").mkdir(parents=True)
    (tmp_path / "pyproject.toml").write_text('[tool.ducklake.migrations]\npath = "outside"\n')
    monkeypatch.chdir(project)

    # Act
    result = runner.invoke(app, ["migrate", "new", "create_events"])

    # Assert
    assert result.exit_code == 0
    assert not (tmp_path / "outside").exists()
    assert len(list((project / "migrations").iterdir())) == 1
