"""In this module are Invoke <www.pyinvoke.org> tasks."""

import os
import string

import invoke

_ALL_PY_FILES = "sharkninja tests *.py"
_DUPLICATE_CODE_GROUPS = ("sharkninja", "tests *.py")
_SQL_FLUFF = string.Template(
    "sqlfluff $sub_command --disable-progress-bar $$(git ls-files *.sql)"
)


@invoke.task
def type_check(context: invoke.context.Context) -> None:
    """Statically checks the types."""
    context.run(f"mypy {_ALL_PY_FILES}", pty=True)


@invoke.task
def format_python(context: invoke.context.Context) -> None:
    """Formats the Python code."""
    context.run(f"isort {_ALL_PY_FILES}")
    context.run(f"black {_ALL_PY_FILES}", pty=True)


@invoke.task
def analyze_python(context: invoke.context.Context) -> None:
    """Statically analyzes the Python code, except for duplicate code."""
    context.run(
        f"pylint {_ALL_PY_FILES} --rcfile=.pylintrc --disable=duplicate-code"
    )


@invoke.task(help={"paths": "Files to compare; defaults to every group."})
def analyze_duplicate_code(
    context: invoke.context.Context, paths: str = ""
) -> None:
    """Finds duplicate Python code in each file group, apart from pylint."""
    # The check compares every file with every other file. Smaller groups
    # run much faster.
    for group in [paths] if paths else _DUPLICATE_CODE_GROUPS:
        context.run(
            f"pylint {group} --rcfile=.pylintrc "
            "--disable=all --enable=duplicate-code"
        )


@invoke.task
def check_secret_logging(context: invoke.context.Context) -> None:
    """Fails if Python code appears to log sensitive `.env` values."""
    context.run(
        "python -m sharkninja.common.secret_logging_guard --paths sharkninja",
        pty=True,
    )


@invoke.task
def format_sql(context: invoke.context.Context) -> None:
    """Formats the SQL code."""
    _run_sql_fluff(context, "fix")


@invoke.task
def analyze_sql(context: invoke.context.Context) -> None:
    """Statically analyzes the SQL code."""
    _run_sql_fluff(context, "lint")


@invoke.task
def test_all(context: invoke.context.Context) -> None:
    """Runs all the tests."""
    _run_tests(context)


@invoke.task
def test_units(context: invoke.context.Context) -> None:
    """Runs the unit tests."""
    _run_tests(context, "unit")


@invoke.task
def prepare_for_pr(context: invoke.context.Context) -> None:
    """Prepares Python and SQL code for a pull request."""
    print("** Format Python check **")
    format_python(context)

    print("** Unit tests **")
    test_units(context)

    print("** Type check **")
    type_check(context)

    print("** Analyze Python check **")
    analyze_python(context)

    print("** Duplicate code check **")
    analyze_duplicate_code(context)

    print("** Secret logging check **")
    check_secret_logging(context)

    print("** Format SQL check **")
    format_sql(context)

    print("** Analyze SQL check **")
    analyze_sql(context)


def _run_sql_fluff(
    context: invoke.context.Context, sql_fluff_command: str
) -> None:
    command = _SQL_FLUFF.substitute(sub_command=sql_fluff_command)
    result = context.run(command, pty=True, warn=True)
    if result is None or not result.ok:
        exit_code = result.exited if result is not None else 1
        raise invoke.Exit(
            f"\n{'='*60}\n❌ sqlfluff {sql_fluff_command} failed.\n{'='*60}",
            code=exit_code or 1,
        )


def _run_tests(context: invoke.context.Context, sub_dir: str = "") -> None:
    # ``pytest-xdist`` (``-n auto``) runs tests in parallel across
    # available CPUs.  ``pytest-cov`` knows about xdist and properly
    # instruments worker subprocesses, writing to the standard
    # ``.coverage`` file so ``coverage report``/``coverage html`` work
    # on the merged data afterwards.
    context.run(
        f"pytest -n auto --cov=sharkninja --cov-report=term "
        f"tests/{sub_dir}",
        pty=True,
    )
    # The HTML report is for local browsing; skip it on CI to save ~15s
    # since CI does not upload it as an artifact.
    if not os.environ.get("CI"):
        context.run("coverage html")
    context.run("coverage report --fail-under=80")
