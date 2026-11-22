"""Command-line interface: `flink-reviewer`."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated

import typer

from flink_reviewer import __version__
from flink_reviewer.config import load_config

app = typer.Typer(
    help="Agentic reviewer for Apache Flink pull requests.",
    no_args_is_help=True,
    add_completion=False,
)

ConfigOption = Annotated[
    Path | None,
    typer.Option(
        "--config",
        help="Extra TOML file merged over the defaults (also: FLINK_REVIEWER_CONFIG).",
        exists=True,
        dir_okay=False,
    ),
]


def _print_version(value: bool) -> None:
    if value:
        typer.echo(__version__)
        raise typer.Exit()


@app.callback()
def main(
    version: Annotated[
        bool,
        typer.Option(
            "--version", help="Show the version and exit.", is_eager=True, callback=_print_version
        ),
    ] = False,
) -> None:
    """Agentic reviewer for Apache Flink pull requests."""


@app.command("config")
def show_config(config: ConfigOption = None) -> None:
    """Print the effective configuration as JSON."""
    typer.echo(load_config(config).model_dump_json(indent=2))
