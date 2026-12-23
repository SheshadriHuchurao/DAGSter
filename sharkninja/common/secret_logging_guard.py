"""Static guard that blocks logging raw secret values."""

import argparse
import ast
import pathlib
import sys
import typing

_LOG_METHODS = {
    "debug",
    "info",
    "warning",
    "error",
    "critical",
    "exception",
    "log",
}
_ALLOWED_REDACTOR_FUNCS = {"redact_aws_credentials"}
# Environment variable names, or substrings in them, that should never be logged.
_SENSITIVE_ENV_VARS = {
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "CLIENT_ID",
    "CLIENT_SECRET",
    "DAGSTER_AWS_ACCESS_KEY_ID",
    "DAGSTER_AWS_SECRET_ACCESS_KEY",
    "TENANT_ID",
}
_NON_AWS_SENSITIVE_ENV_VARS = {"CLIENT_ID", "CLIENT_SECRET", "TENANT_ID"}
# Python variable or parameter names that likely hold sensitive values.
_SENSITIVE_VALUE_NAMES = {
    "aws_access_key_id",
    "aws_secret_access_key",
    "client_id",
    "client_secret",
    "tenant_id",
}
_NON_AWS_SENSITIVE_VALUE_NAMES = {"client_id", "client_secret", "tenant_id"}


def _scan_paths(path_strings: typing.Sequence[str]) -> list[str]:
    findings: list[str] = []
    for path_string in path_strings:
        path = pathlib.Path(path_string)
        for python_file in _iter_python_files(path):
            findings.extend(_scan_python_file(python_file))
    return findings


def _iter_python_files(path: pathlib.Path) -> typing.Iterator[pathlib.Path]:
    if path.is_file() and path.suffix == ".py":
        yield path
        return
    if not path.exists():
        return
    for file_path in path.rglob("*.py"):
        if file_path.is_file():
            yield file_path


def _scan_python_file(path: pathlib.Path) -> list[str]:
    try:
        root = ast.parse(path.read_text(encoding="utf-8"))
    except (UnicodeDecodeError, SyntaxError):
        return []

    findings: list[str] = []
    _scan_node(root, [], findings, path)
    return findings


def _scan_node(
    node: ast.AST,
    function_stack: list[tuple[str, set[str]]],
    findings: list[str],
    path: pathlib.Path,
) -> None:
    if isinstance(node, ast.FunctionDef):
        params = {argument.arg for argument in node.args.args}
        stack = function_stack + [(node.name, params)]
        for child in ast.iter_child_nodes(node):
            _scan_node(child, stack, findings, path)
        return

    if isinstance(node, ast.AsyncFunctionDef):
        params = {argument.arg for argument in node.args.args}
        stack = function_stack + [(node.name, params)]
        for child in ast.iter_child_nodes(node):
            _scan_node(child, stack, findings, path)
        return

    if isinstance(node, ast.Call) and _is_logging_call(node):
        if _call_logs_sensitive_value(node, function_stack):
            findings.append(
                f"{path}:{node.lineno}: Potential secret value logged in statement."
            )

    for child in ast.iter_child_nodes(node):
        _scan_node(child, function_stack, findings, path)


def _is_logging_call(node: ast.Call) -> bool:
    return (
        isinstance(node.func, ast.Attribute) and node.func.attr in _LOG_METHODS
    )


def _call_logs_sensitive_value(
    node: ast.Call, function_stack: list[tuple[str, set[str]]]
) -> bool:
    log_args = list(node.args)
    for keyword in node.keywords:
        if keyword.arg in ("msg", "message"):
            log_args.append(keyword.value)

    for value in log_args:
        if _is_sanitized_expression(value):
            continue
        if _expression_is_sensitive(value, function_stack):
            return True
    return False


def _is_sanitized_expression(node: ast.AST) -> bool:
    if not isinstance(node, ast.Call):
        return False
    if isinstance(node.func, ast.Attribute):
        redactor_name = node.func.attr
    elif isinstance(node.func, ast.Name):
        redactor_name = node.func.id
    else:
        return False

    return (
        redactor_name in _ALLOWED_REDACTOR_FUNCS
        and not _contains_non_aws_sensitive_value(node)
    )


def _contains_non_aws_sensitive_value(node: ast.AST) -> bool:
    for child in ast.walk(node):
        if isinstance(child, ast.Name):
            if child.id.lower() in _NON_AWS_SENSITIVE_VALUE_NAMES:
                return True
        if isinstance(child, ast.Call):
            if _getenv_call_has_non_aws_secret(child):
                return True
            if _dagster_envvar_call_has_non_aws_secret(child):
                return True
        if isinstance(child, ast.Subscript):
            if _os_environ_subscript_has_non_aws_secret(child):
                return True
    return False


def _getenv_call_has_non_aws_secret(node: ast.Call) -> bool:
    if not isinstance(node.func, ast.Attribute) or not node.args:
        return False

    if node.func.attr == "getenv":
        return _constant_has_non_aws_sensitive_env_var(node.args[0])

    return (
        node.func.attr == "get"
        and isinstance(node.func.value, ast.Attribute)
        and node.func.value.attr == "environ"
        and _constant_has_non_aws_sensitive_env_var(node.args[0])
    )


def _dagster_envvar_call_has_non_aws_secret(node: ast.Call) -> bool:
    is_envvar = (
        isinstance(node.func, ast.Attribute) and node.func.attr == "EnvVar"
    ) or (isinstance(node.func, ast.Name) and node.func.id == "EnvVar")

    return (
        is_envvar
        and bool(node.args)
        and _constant_has_non_aws_sensitive_env_var(node.args[0])
    )


def _os_environ_subscript_has_non_aws_secret(node: ast.Subscript) -> bool:
    return (
        isinstance(node.value, ast.Attribute)
        and node.value.attr == "environ"
        and _constant_has_non_aws_sensitive_env_var(node.slice)
    )


def _constant_has_non_aws_sensitive_env_var(node: ast.AST) -> bool:
    if not isinstance(node, ast.Constant) or not isinstance(node.value, str):
        return False

    env_var_name = node.value.upper()
    return any(
        sensitive_env_var in env_var_name
        for sensitive_env_var in _NON_AWS_SENSITIVE_ENV_VARS
    )


def _expression_is_sensitive(
    node: ast.AST, function_stack: list[tuple[str, set[str]]]
) -> bool:
    is_sensitive = False

    if not _is_sanitized_expression(node):
        if isinstance(node, ast.Name):
            is_sensitive = node.id.lower() in _SENSITIVE_VALUE_NAMES or (
                _is_unredacted_sql_parameter(node.id, function_stack)
            )

        if not is_sensitive and isinstance(node, ast.Subscript):
            is_sensitive = _constant_is_sensitive_env_var(node.slice)

        if not is_sensitive:
            is_sensitive = _contains_sensitive_lookup(node)

        if not is_sensitive:
            for child in ast.iter_child_nodes(node):
                if _expression_is_sensitive(child, function_stack):
                    is_sensitive = True
                    break

    return is_sensitive


def _is_unredacted_sql_parameter(
    name: str, function_stack: list[tuple[str, set[str]]]
) -> bool:
    if not function_stack:
        return False
    function_name, parameter_names = function_stack[-1]
    return (
        "log_sql" in function_name.lower()
        and name in parameter_names
        and name.lower() == "sql"
    )


def _contains_sensitive_lookup(node: ast.AST) -> bool:
    for child in ast.walk(node):
        if isinstance(child, ast.Call):
            if _is_getenv_call(child) or _is_dagster_envvar_call(child):
                return True
        if isinstance(child, ast.Subscript) and _is_os_environ_subscript(
            child
        ):
            return True
    return False


def _is_getenv_call(node: ast.Call) -> bool:
    if not isinstance(node.func, ast.Attribute) or not node.args:
        return False

    if node.func.attr == "getenv":
        return _constant_is_sensitive_env_var(node.args[0])

    return (
        node.func.attr == "get"
        and isinstance(node.func.value, ast.Attribute)
        and node.func.value.attr == "environ"
        and _constant_is_sensitive_env_var(node.args[0])
    )


def _is_dagster_envvar_call(node: ast.Call) -> bool:
    is_envvar = (
        isinstance(node.func, ast.Attribute) and node.func.attr == "EnvVar"
    ) or (isinstance(node.func, ast.Name) and node.func.id == "EnvVar")

    return (
        is_envvar
        and bool(node.args)
        and _constant_is_sensitive_env_var(node.args[0])
    )


def _is_os_environ_subscript(node: ast.Subscript) -> bool:
    return (
        isinstance(node.value, ast.Attribute)
        and node.value.attr == "environ"
        and _constant_is_sensitive_env_var(node.slice)
    )


def _constant_is_sensitive_env_var(node: ast.AST) -> bool:
    if not isinstance(node, ast.Constant) or not isinstance(node.value, str):
        return False

    env_var_name = node.value.upper()
    return any(
        sensitive_env_var in env_var_name
        for sensitive_env_var in _SENSITIVE_ENV_VARS
    )


def main(argv: typing.Sequence[str] | None = None) -> int:
    """Runs guard checks and returns shell-friendly exit code."""
    parser = argparse.ArgumentParser(
        description="Detect logging of secret values."
    )
    parser.add_argument(
        "--paths",
        nargs="+",
        required=True,
        help="Paths to recursively scan for Python files.",
    )
    args = parser.parse_args(argv)

    findings = _scan_paths(args.paths)
    if findings:
        for finding in findings:
            print(finding)
        print(
            f"*************\nFound {len(findings)} potential secret logging issue(s)."
        )
        return 1

    print("No potential secret logging issues found.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
