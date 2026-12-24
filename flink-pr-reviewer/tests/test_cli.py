import json

from typer.testing import CliRunner

from flink_reviewer import __version__
from flink_reviewer.cli import app

runner = CliRunner()


def test_version() -> None:
    result = runner.invoke(app, ["--version"])

    assert result.exit_code == 0
    assert result.output.strip() == __version__


def test_config_prints_effective_config_as_json() -> None:
    result = runner.invoke(app, ["config"])

    assert result.exit_code == 0
    config = json.loads(result.output)
    assert config["upstream"]["repo"] == "apache/flink"
    assert set(config) == {
        "upstream",
        "backend",
        "models",
        "review",
        "budget",
        "fair_use",
        "web",
        "worker",
        "post",
        "paths",
    }
