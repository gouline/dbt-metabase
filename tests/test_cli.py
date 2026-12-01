from unittest.mock import patch

import pytest
from click.testing import CliRunner

from dbtmetabase.__main__ import cli
from tests._mocks import FIXTURES_PATH


@pytest.mark.parametrize(
    ("extra_args", "env", "expected"),
    [
        ([], {}, False),
        (["--skip-verify"], {}, True),
        ([], {"SKIP_VERIFY": "false"}, False),
        ([], {"SKIP_VERIFY": "true"}, True),
    ],
)
def test_skip_verify_flag(
    extra_args: list[str],
    env: dict[str, str],
    expected: bool,
):
    runner = CliRunner()
    args = [
        "models",
        "--manifest-path",
        str(FIXTURES_PATH / "manifest-v12.json"),
        "--metabase-url",
        "https://metabase.example.com",
        "--metabase-api-key",
        "secret",
        "--metabase-database",
        "dbtmetabase",
        *extra_args,
    ]

    with (
        patch("dbtmetabase.__main__.setup_logging"),
        patch("dbtmetabase.__main__.DbtMetabase") as mock_core,
    ):
        result = runner.invoke(cli, args, env=env)

    assert result.exit_code == 0, result.output
    assert mock_core.call_args.kwargs["skip_verify"] is expected
