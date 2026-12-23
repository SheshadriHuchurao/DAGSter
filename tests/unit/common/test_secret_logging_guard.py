"""In this module are tests for the module `secret_logging_guard`."""

import pathlib
import textwrap

import pytest

from sharkninja.common import secret_logging_guard


def _run_guard_on_snippet(
    tmp_path: pathlib.Path, snippet: str, capsys: pytest.CaptureFixture[str]
) -> tuple[int, str]:
    test_file = tmp_path / "snippet.py"
    test_file.write_text(textwrap.dedent(snippet), encoding="utf-8")
    exit_code = secret_logging_guard.main(["--paths", str(test_file)])
    stdout = capsys.readouterr().out
    return exit_code, stdout


@pytest.mark.parametrize(
    "snippet",
    [
        """
        import logging
        import os

        logger = logging.getLogger(__name__)
        logger.info(os.getenv("AWS_SECRET_ACCESS_KEY"))
        """,
        """
        import logging
        import os

        logger = logging.getLogger(__name__)
        logger.info(os.environ.get("AWS_ACCESS_KEY_ID"))
        """,
        """
        import logging
        import os

        logger = logging.getLogger(__name__)
        logger.info(os.environ["DAGSTER_AWS_SECRET_ACCESS_KEY"])
        """,
        """
        import dagster
        import logging

        logger = logging.getLogger(__name__)
        logger.info(dagster.EnvVar("AWS_SECRET_ACCESS_KEY").get_value())
        """,
        """
        from dagster import EnvVar
        import logging

        logger = logging.getLogger(__name__)
        logger.info(EnvVar("AWS_SECRET_ACCESS_KEY").get_value())
        """,
        """
        import logging
        import os

        logger = logging.getLogger(__name__)
        logger.info(f"secret={os.getenv('AWS_SECRET_ACCESS_KEY')}")
        """,
        """
        import logging
        import os

        logger = logging.getLogger(__name__)
        logger.info(os.getenv("CAT_REPORT_TENANT_ID"))
        """,
        """
        import logging
        import os

        logger = logging.getLogger(__name__)
        logger.info(os.environ.get("CAT_REPORT_CLIENT_ID"))
        """,
        """
        import logging
        import os

        logger = logging.getLogger(__name__)
        logger.info(os.environ["CAT_REPORT_CLIENT_SECRET"])
        """,
    ],
)
def test_scan_python_file_flags_sensitive_lookup_patterns(
    tmp_path: pathlib.Path, snippet: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """Tests sensitive lookup patterns are reported when logged."""
    exit_code, stdout = _run_guard_on_snippet(tmp_path, snippet, capsys)

    assert exit_code == 1
    assert stdout.count("Potential secret value logged in statement.") == 1


def test_scan_python_file_allows_redacted_logs(
    tmp_path: pathlib.Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Tests allowed sanitizer wrapper prevents findings."""
    exit_code, stdout = _run_guard_on_snippet(
        tmp_path,
        """
        import logging
        import os
        from sharkninja.common.utils import redact_aws_credentials

        logger = logging.getLogger(__name__)
        logger.info(redact_aws_credentials(os.getenv("AWS_SECRET_ACCESS_KEY")))
        """,
        capsys,
    )

    assert exit_code == 0
    assert "No potential secret logging issues found." in stdout


@pytest.mark.parametrize(
    "snippet",
    [
        """
        import logging
        import os
        from sharkninja.common.utils import redact_aws_credentials

        logger = logging.getLogger(__name__)
        logger.info(redact_aws_credentials(os.getenv("CAT_REPORT_CLIENT_SECRET")))
        """,
        """
        import logging
        from sharkninja.common.utils import redact_aws_credentials

        logger = logging.getLogger(__name__)
        client_secret = "secret-value"
        logger.info(redact_aws_credentials(client_secret))
        """,
        """
        import logging
        import os
        from sharkninja.common import utils

        logger = logging.getLogger(__name__)
        logger.info(utils.redact_aws_credentials(os.environ["CAT_REPORT_TENANT_ID"]))
        """,
    ],
)
def test_scan_python_file_flags_non_aws_secrets_wrapped_by_aws_redactor(
    tmp_path: pathlib.Path, snippet: str, capsys: pytest.CaptureFixture[str]
) -> None:
    """Tests the AWS sanitizer does not hide non-AWS secrets."""
    exit_code, stdout = _run_guard_on_snippet(tmp_path, snippet, capsys)

    assert exit_code == 1
    assert stdout.count("Potential secret value logged in statement.") == 1


def test_scan_python_file_ignores_non_sensitive_lookups(
    tmp_path: pathlib.Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Tests non-sensitive env var names do not produce findings."""
    exit_code, stdout = _run_guard_on_snippet(
        tmp_path,
        """
        import logging
        import os

        logger = logging.getLogger(__name__)
        logger.info(os.getenv("PATH"))
        """,
        capsys,
    )

    assert exit_code == 0
    assert "No potential secret logging issues found." in stdout
