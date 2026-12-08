try:
    import typer
except ImportError as e:  # pragma: no cover
    raise ImportError(
        "the `ducklake` command requires typer, install it via `pip install 'ducklake-sdk[cli]'`"
    ) from e

from .migrations.cli import migrate_app

app = typer.Typer(
    name="ducklake",
    help="Interact with a DuckLake.",
    no_args_is_help=True,
    add_completion=False,
    pretty_exceptions_enable=False,
)
app.add_typer(migrate_app, name="migrate")
