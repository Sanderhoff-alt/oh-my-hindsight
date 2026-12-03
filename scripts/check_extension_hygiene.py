#!/usr/bin/env python3
"""Enforce cross-package extension isolation and migration hygiene gates."""

from __future__ import annotations

import argparse
import ast
import configparser
import os
import posixpath
import re
import sys
from pathlib import Path

COMPOSITE_PKG_DIR = "hindsight-ext-composite"
COMPOSITE_MODULE = "hindsight_ext_composite"
EXCLUDED_DIRS = frozenset(
    {
        ".git",
        ".venv",
        "venv",
        "node_modules",
        "__pycache__",
        ".pytest_cache",
        "build",
        "dist",
        ".eggs",
    }
)
FRONTEND_FILE_SUFFIXES = frozenset({".ts", ".tsx", ".js", ".jsx", ".mjs", ".mts"})
DEFAULT_FRONTEND_SHARED_STEMS = frozenset(
    {
        "auth",
        "registry",
        "runtime",
        "runtime-config",
        "header-links",
        "middleware-hook",
        "middleware-registry",
        "token-resolvers",
    }
)
BASELINE_CORE_TABLES = frozenset(
    {
        "alembic_version",
        "async_operations",
        "banks",
        "chunks",
        "directives",
        "documents",
        "entities",
        "entity_cooccurrences",
        "memory_links",
        "memory_units",
        "mental_models",
        "unit_entities",
        "webhook_deliveries",
        "webhooks",
    }
)

_COMMENT_OR_STR_RE = re.compile(
    r"""
    (?P<str>"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|`(?:\\.|[^`\\])*`)
    |(?P<block>/\*[\s\S]*?\*/)
    |(?P<line>//[^\n]*)
    """,
    re.VERBOSE,
)
_ES_BINDING = (
    r"(?:\*\s+as\s+[A-Za-z_$][\w$]*|\{[^}]*\}|"
    r"[A-Za-z_$][\w$]*(?:\s*,\s*(?:\*\s+as\s+[A-Za-z_$][\w$]*|\{[^}]*\}))?)"
)
_TS_IMPORT_RE = re.compile(
    rf"""
    (?<![.$\w])import\s+(?:type\s+)?{_ES_BINDING}\s+from\s+["']([^"']+)["']
    |(?<![.$\w])export\s+(?:type\s+)?(?:\*(?:\s+as\s+[A-Za-z_$][\w$]*)?|\{{[^}}]*\}})\s+from\s+["']([^"']+)["']
    |(?<![.$\w])import\s+["']([^"']+)["']
    |(?<![.$\w])import\s*\(\s*["']([^"']+)["']\s*\)
    |(?<![.$\w])require\s*\(\s*["']([^"']+)["']\s*\)
    """,
    re.VERBOSE,
)
_SCHEMA_QUAL_PREFIX = r"(?:(?:[`\"\w]+|[`\"]?\{_VAR_\}[`\"]?)\.)?(?:\{_VAR_\})?"
_SQL_CREATE_TABLE_RE = re.compile(
    rf"\bCREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?"
    rf"{_SCHEMA_QUAL_PREFIX}[`\"]?([A-Za-z_][A-Za-z0-9_]*)[`\"]?\b",
    re.IGNORECASE,
)
_SQL_REFERENCES_RE = re.compile(
    rf"\bREFERENCES\s+{_SCHEMA_QUAL_PREFIX}[`\"]?([A-Za-z_][A-Za-z0-9_]*)[`\"]?"
    r"(?=\s*\(|\s|;|,|$)",
    re.IGNORECASE,
)


def _iter_files(root: Path, suffixes: frozenset[str], *, skip_tests: bool = False) -> list[Path]:
    if not root.is_dir():
        return []
    files: list[Path] = []
    visited: set[tuple[int, int]] = set()
    for dirpath, dirnames, filenames in os.walk(root, followlinks=True):
        st = os.stat(dirpath)
        key = (st.st_dev, st.st_ino)
        if key in visited:
            dirnames[:] = []
            continue
        visited.add(key)
        dirnames[:] = sorted(
            d
            for d in dirnames
            if d not in EXCLUDED_DIRS
            and not d.endswith(".egg-info")
            and not (skip_tests and d == "tests")
        )
        for fname in sorted(filenames):
            path = Path(dirpath) / fname
            if not path.is_file():
                continue
            if not suffixes or path.suffix in suffixes:
                files.append(path)
    return files


def _check_external_symlinks(root: Path, repo_root: Path, pkg_label: str) -> list[str]:
    if not root.is_dir():
        return []
    root_resolved = root.resolve()
    violations: list[str] = []
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        dirnames[:] = sorted(
            d for d in dirnames if d not in EXCLUDED_DIRS and not d.endswith(".egg-info")
        )
        for entry_name in [*dirnames, *sorted(filenames)]:
            entry = Path(dirpath) / entry_name
            if not entry.is_symlink():
                continue
            target = entry.resolve()
            if not target.is_relative_to(root_resolved):
                violations.append(
                    f"{entry.relative_to(repo_root)}: external symlink target '{target}' "
                    f"escapes '{pkg_label}'"
                )
    return violations


def _strip_js_comments(source: str) -> str:
    def _repl(match: re.Match[str]) -> str:
        if match.group("str") is not None:
            return match.group("str")
        # Preserve line numbers for accurate violation reporting.
        text = match.group(0)
        return "\n" * text.count("\n")

    return _COMMENT_OR_STR_RE.sub(_repl, source)


def _discover_python_modules_by_ext(extensions_root: Path) -> dict[str, set[str]]:
    modules_by_ext: dict[str, set[str]] = {}
    if not extensions_root.is_dir():
        return modules_by_ext
    for pkg_dir in sorted(extensions_root.iterdir()):
        if not pkg_dir.is_dir() or pkg_dir.name.startswith("."):
            continue
        owned: set[str] = set()
        slug = pkg_dir.name.replace("-", "_")
        owned.add(slug)
        if not slug.startswith("hindsight_ext_"):
            owned.add(f"hindsight_ext_{slug}")
        src_dir = pkg_dir / "src"
        if src_dir.is_dir():
            for child in src_dir.iterdir():
                if child.is_dir() and not child.name.startswith(".") and not child.name.endswith(".egg-info"):
                    owned.add(child.name)
                elif child.is_file() and child.suffix == ".py" and child.stem != "__init__":
                    owned.add(child.stem)
        modules_by_ext[pkg_dir.name] = owned
    return modules_by_ext


def _extract_dynamic_import_target(node: ast.Call) -> str | None:
    fname = _call_name(node.func)
    if fname not in {"import_module", "__import__"}:
        return None
    target_arg = node.args[0] if node.args else next(
        (kw.value for kw in node.keywords if kw.arg == "name"), None
    )
    if isinstance(target_arg, ast.Constant) and isinstance(target_arg.value, str):
        return target_arg.value
    return None


def _check_python_cross_imports(repo_root: Path) -> list[str]:
    extensions_root = repo_root / "extensions"
    modules_by_ext = _discover_python_modules_by_ext(extensions_root)
    violations: list[str] = []

    for pkg_dir in sorted(extensions_root.iterdir()) if extensions_root.is_dir() else []:
        if not pkg_dir.is_dir() or pkg_dir.name.startswith("."):
            continue
        violations.extend(_check_external_symlinks(pkg_dir, repo_root, pkg_dir.name))
        own_modules = modules_by_ext.get(pkg_dir.name, set())
        foreign_modules: dict[str, str] = {}
        for other_name, other_mods in modules_by_ext.items():
            if other_name == pkg_dir.name or other_name == COMPOSITE_PKG_DIR:
                continue
            for mod in other_mods:
                foreign_modules[mod] = other_name

        for py_file in _iter_files(pkg_dir, frozenset({".py"})):
            rel_file = py_file.relative_to(repo_root)
            try:
                tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
            except SyntaxError as exc:
                violations.append(f"{rel_file}:{exc.lineno or 1}: Python syntax error: {exc.msg}")
                continue

            for node in ast.walk(tree):
                imported_roots: list[tuple[int, str]] = []
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        imported_roots.append((node.lineno, alias.name.split(".", 1)[0]))
                elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                    imported_roots.append((node.lineno, node.module.split(".", 1)[0]))
                elif isinstance(node, ast.Call) and pkg_dir.name != COMPOSITE_PKG_DIR:
                    dyn = _extract_dynamic_import_target(node)
                    if dyn:
                        imported_roots.append((node.lineno, dyn.split(".", 1)[0]))

                for lineno, top_mod in imported_roots:
                    if top_mod in own_modules:
                        continue
                    if top_mod == COMPOSITE_MODULE and pkg_dir.name != COMPOSITE_PKG_DIR:
                        continue
                    if top_mod in foreign_modules:
                        violations.append(
                            f"{rel_file}:{lineno}: cross-extension Python import '{top_mod}' "
                            f"(owned by '{foreign_modules[top_mod]}') is forbidden in '{pkg_dir.name}'"
                        )
                    elif top_mod.startswith("hindsight_ext_") and top_mod != COMPOSITE_MODULE:
                        violations.append(
                            f"{rel_file}:{lineno}: cross-extension Python import '{top_mod}' "
                            f"is forbidden in '{pkg_dir.name}'"
                        )
    return violations


def _shared_frontend_stems(repo_root: Path) -> set[str]:
    overlay_ext_dir = repo_root / "control-plane" / "overlay" / "src" / "extensions"
    stems = set(DEFAULT_FRONTEND_SHARED_STEMS)
    if overlay_ext_dir.is_dir():
        for entry in overlay_ext_dir.iterdir():
            if entry.is_file() and entry.suffix in FRONTEND_FILE_SUFFIXES:
                stems.add(entry.stem)
    return stems


def _is_allowed_ext_subpath(parts: tuple[str, ...], pkg_name: str, shared_stems: set[str]) -> bool:
    if not parts:
        return True
    if parts[0] == pkg_name:
        return True
    return len(parts) == 1 and Path(parts[0]).stem in shared_stems


def _check_frontend_cross_imports(repo_root: Path) -> list[str]:
    violations: list[str] = []
    shared_stems = _shared_frontend_stems(repo_root)
    overlay_ext_root = repo_root / "control-plane" / "overlay" / "src" / "extensions"
    overlay_ext_resolved = overlay_ext_root.resolve()
    virtual_ext_root = Path("/__omh_cp__/src/extensions")

    targets: list[tuple[str, Path, Path]] = []
    if overlay_ext_root.is_dir():
        for child in sorted(overlay_ext_root.iterdir()):
            if child.is_dir() and not child.name.startswith("."):
                targets.append((child.name, child, virtual_ext_root / child.name))

    extensions_root = repo_root / "extensions"
    extensions_resolved = extensions_root.resolve()
    if extensions_root.is_dir():
        for pkg_dir in sorted(extensions_root.iterdir()):
            if not pkg_dir.is_dir() or pkg_dir.name.startswith("."):
                continue
            ui_dir = pkg_dir / "ui"
            if ui_dir.is_dir():
                targets.append((pkg_dir.name, ui_dir, virtual_ext_root / pkg_dir.name))

    for pkg_name, src_root, virtual_root in targets:
        violations.extend(_check_external_symlinks(src_root, repo_root, pkg_name))
        for ts_file in _iter_files(src_root, FRONTEND_FILE_SUFFIXES):
            rel_file = ts_file.relative_to(repo_root)
            stripped = _strip_js_comments(ts_file.read_text(encoding="utf-8"))
            file_virtual_dir = (virtual_root / ts_file.relative_to(src_root)).parent

            for match in _TS_IMPORT_RE.finditer(stripped):
                spec = next(g for g in match.groups() if g is not None)
                lineno = stripped[: match.start()].count("\n") + 1

                if spec.startswith("@/"):
                    norm_at = posixpath.normpath(spec[len("@/") :])
                    if norm_at == "extensions" or norm_at.startswith("extensions/"):
                        rel_ext = norm_at[len("extensions/") :] if norm_at.startswith("extensions/") else ""
                        sub_parts = tuple(p for p in rel_ext.split("/") if p and p != ".")
                        if not _is_allowed_ext_subpath(sub_parts, pkg_name, shared_stems):
                            violations.append(
                                f"{rel_file}:{lineno}: cross-extension frontend import '{spec}' "
                                f"is forbidden in '{pkg_name}'"
                            )
                elif spec.startswith("."):
                    resolved = Path(os_normpath_join(file_virtual_dir, spec))
                    flagged = False
                    try:
                        rel_to_ext = resolved.relative_to(virtual_ext_root)
                        if not _is_allowed_ext_subpath(rel_to_ext.parts, pkg_name, shared_stems):
                            violations.append(
                                f"{rel_file}:{lineno}: cross-extension relative import '{spec}' "
                                f"resolves to '{rel_to_ext.parts[0]}' in '{pkg_name}'"
                            )
                            flagged = True
                    except ValueError:
                        pass

                    if not flagged:
                        disk_resolved = Path(os_normpath_join(ts_file.parent.resolve(), spec))
                        for root_path, check_shared in (
                            (extensions_resolved, False),
                            (overlay_ext_resolved, True),
                        ):
                            try:
                                rel_disk = disk_resolved.relative_to(root_path)
                            except ValueError:
                                continue
                            if rel_disk.parts:
                                allowed = (
                                    _is_allowed_ext_subpath(rel_disk.parts, pkg_name, shared_stems)
                                    if check_shared
                                    else rel_disk.parts[0] == pkg_name
                                )
                                if not allowed:
                                    violations.append(
                                        f"{rel_file}:{lineno}: cross-extension relative import '{spec}' "
                                        f"resolves to '{rel_disk.parts[0]}' in '{pkg_name}'"
                                    )
                                break
    return violations


def os_normpath_join(base: Path, rel: str) -> str:
    return posixpath.normpath(posixpath.join(str(base).replace("\\", "/"), rel))


def check_cross_extension_imports(repo_root: Path) -> list[str]:
    """Return a list of cross-extension Python or TypeScript/JS import violations."""
    return _check_python_cross_imports(repo_root) + _check_frontend_cross_imports(repo_root)


def _flatten_str_expr(expr: ast.expr) -> str | None:
    if isinstance(expr, ast.Constant) and isinstance(expr.value, str):
        return expr.value
    if isinstance(expr, ast.JoinedStr):
        parts: list[str] = []
        for val in expr.values:
            if isinstance(val, ast.Constant) and isinstance(val.value, str):
                parts.append(val.value)
            else:
                parts.append("{_VAR_}")
        return "".join(parts)
    if isinstance(expr, ast.BinOp) and isinstance(expr.op, ast.Add):
        left = _flatten_str_expr(expr.left)
        right = _flatten_str_expr(expr.right)
        if left is None and right is None:
            return None
        return f"{left or '{_VAR_}'}{right or '{_VAR_}'}"
    return None


def discover_core_tables(repo_root: Path) -> set[str]:
    """Discover core Hindsight SQL tables from upstream models and Alembic revisions."""
    tables = set(BASELINE_CORE_TABLES)
    api_dir = repo_root / "upstream" / "hindsight" / "hindsight-api-slim" / "hindsight_api"
    candidates: list[Path] = []
    models_py = api_dir / "models.py"
    if models_py.is_file():
        candidates.append(models_py)
    versions_dir = api_dir / "alembic" / "versions"
    if versions_dir.is_dir():
        candidates.extend(sorted(versions_dir.glob("*.py")))

    for path in candidates:
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        except SyntaxError:
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign):
                for target in node.targets:
                    if (
                        isinstance(target, ast.Name)
                        and target.id == "__tablename__"
                        and isinstance(node.value, ast.Constant)
                        and isinstance(node.value.value, str)
                    ):
                        tables.add(node.value.value.lower())
            elif isinstance(node, ast.Call):
                if (
                    isinstance(node.func, ast.Attribute)
                    and node.func.attr == "create_table"
                    and node.args
                    and isinstance(node.args[0], ast.Constant)
                    and isinstance(node.args[0].value, str)
                ):
                    tables.add(node.args[0].value.lower())
                elif _call_name(node.func) in {"execute", "text"}:
                    sql_args = [*node.args[:1]] + [
                        kw.value for kw in node.keywords if kw.arg in {"statement", "sql", "text"}
                    ]
                    for arg in sql_args:
                        sql_text = _flatten_str_expr(arg)
                        if sql_text:
                            for m in _SQL_CREATE_TABLE_RE.finditer(sql_text):
                                tables.add(m.group(1).lower())
    return tables


def _is_empty_collection_return(stmt: ast.stmt) -> bool:
    if isinstance(stmt, ast.Pass):
        return True
    if isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Constant):
        return stmt.value.value is Ellipsis or isinstance(stmt.value.value, str)
    if isinstance(stmt, ast.Return):
        val = stmt.value
        if isinstance(val, (ast.List, ast.Tuple, ast.Set)) and len(val.elts) == 0:
            return True
        if (
            isinstance(val, ast.Call)
            and isinstance(val.func, ast.Name)
            and val.func.id in {"list", "tuple", "set"}
            and not val.args
            and not val.keywords
        ):
            return True
    return False


def _extract_table_from_fk_target(target: str) -> str | None:
    cleaned = target.strip().strip("\"'`")
    parts = [p.strip().strip("\"'`") for p in cleaned.split(".") if p.strip()]
    if len(parts) >= 2:
        return parts[-2].lower()
    return None


def _call_name(func: ast.expr) -> str | None:
    if isinstance(func, ast.Name):
        return func.id
    if isinstance(func, ast.Attribute):
        return func.attr
    return None


def _validate_version_table_expr(
    val_node: ast.expr, rel_file: Path, lineno: int
) -> str | None:
    if isinstance(val_node, ast.Constant) and isinstance(val_node.value, str):
        vt = val_node.value.strip()
        if not vt.startswith("alembic_version_ext_"):
            return (
                f"{rel_file}:{lineno}: version_table='{vt}' must start with "
                "'alembic_version_ext_'"
            )
    return None


_SQL_LINE_COMMENT_RE = re.compile(r"--[^\n]*")
_SQL_BLOCK_COMMENT_RE = re.compile(r"/\*[\s\S]*?\*/")
_SQL_COMMENT_OR_LITERAL_RE = re.compile(
    r"(?P<str>'(?:''|[^'])*')|(?P<block>/\*[\s\S]*?\*/)|(?P<line>--[^\n]*)"
)
_SQL_IDENT_OR_VAR = r'(?:["`]?[A-Za-z_][A-Za-z0-9_]*["`]?|\{_VAR_\})'
_SQL_DESTRUCTIVE_UPGRADE_RE = re.compile(
    rf"\b(?:DROP\s+TABLE|DROP\s+COLUMN|RENAME\s+COLUMN)\b"
    rf"|\bALTER\s+TABLE\b[^;]*\bRENAME\s+TO\b"
    rf"|\bALTER\s+TABLE\b[^;]*\bDROP\s+"
    rf"(?!COLUMN\b|CONSTRAINT\b|DEFAULT\b|NOT\s+NULL\b|IDENTITY\b|EXPRESSION\b"
    rf"|INDEX\b|TRIGGER\b|RULE\b|POLICY\b|VIEW\b|EXTENSION\b|TYPE\b|FUNCTION\b|PROCEDURE\b|SEQUENCE\b|SCHEMA\b)"
    rf"(?:IF\s+EXISTS\s+)?{_SQL_IDENT_OR_VAR}"
    rf"|\bALTER\s+TABLE\b[^;]*\bRENAME\s+(?!COLUMN\b|CONSTRAINT\b|TO\b){_SQL_IDENT_OR_VAR}\s+TO\b",
    re.IGNORECASE,
)
_DESTRUCTIVE_OPT_OUT_MARKER = "omh-allow-destructive-upgrade"


def _is_alembic_revision_file(tree: ast.Module, py_file: Path) -> bool:
    if (
        py_file.parent.name == "versions"
        and py_file.name != "__init__.py"
        and (
            py_file.parent.parent.name in {"alembic", "migrations"}
            or (py_file.parent.parent / "env.py").is_file()
            or (py_file.parent.parent / "script.py.mako").is_file()
        )
    ):
        return True
    assigned: set[str] = set()
    for stmt in tree.body:
        if isinstance(stmt, ast.Assign):
            for target in stmt.targets:
                if isinstance(target, ast.Name):
                    assigned.add(target.id)
        elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name):
            assigned.add(stmt.target.id)
    return {"revision", "down_revision"}.issubset(assigned)


def _strip_sql_comments(sql: str) -> str:
    return _SQL_LINE_COMMENT_RE.sub("", _SQL_BLOCK_COMMENT_RE.sub("", sql))


def _strip_sql_comments_and_literals(sql: str) -> str:
    return _SQL_COMMENT_OR_LITERAL_RE.sub(
        lambda m: "''" if m.group("str") is not None else "",
        sql,
    )


def _is_op_call(node: ast.Call) -> bool:
    return (
        isinstance(node.func, ast.Attribute)
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id == "op"
    )


def _sql_args_for_call(
    node: ast.Call, *, unwrap_execute_text: bool = False
) -> list[ast.expr]:
    args = [*node.args[:1]] + [
        kw.value for kw in node.keywords if kw.arg in {"statement", "sql", "text"}
    ]
    if not (unwrap_execute_text and _call_name(node.func) == "execute"):
        return args
    out: list[ast.expr] = []
    for arg in args:
        if isinstance(arg, ast.Call) and _call_name(arg.func) == "text":
            out.extend(
                [*arg.args[:1]]
                + [kw.value for kw in arg.keywords if kw.arg in {"text", "statement", "sql"}]
            )
        else:
            out.append(arg)
    return out


def _is_concurrently_call(node: ast.Call, *, migration_context: bool) -> bool:
    if not migration_context and not _is_op_call(node):
        return False
    fname = _call_name(node.func)
    if fname in {"execute", "text"}:
        for sql_arg in _sql_args_for_call(node, unwrap_execute_text=not migration_context):
            sql_text = _flatten_str_expr(sql_arg)
            if sql_text and re.search(r"\bCONCURRENTLY\b", _strip_sql_comments(sql_text), re.IGNORECASE):
                return True
    elif fname in {"create_index", "drop_index"}:
        for kw in node.keywords:
            if (
                kw.arg == "postgresql_concurrently"
                and isinstance(kw.value, ast.Constant)
                and bool(kw.value.value)
            ):
                return True
    return False


def _with_has_autocommit_block(node: ast.With | ast.AsyncWith) -> bool:
    for item in node.items:
        for sub in ast.walk(item.context_expr):
            if isinstance(sub, ast.Call):
                if _call_name(sub.func) == "autocommit_block":
                    return True
    return False


def _find_unguarded_concurrently_lines(
    tree: ast.Module, *, migration_context: bool
) -> list[int]:
    unguarded_in_scope: dict[tuple[str, ...], list[int]] = {}
    call_sites: dict[str, list[tuple[tuple[str, ...], bool]]] = {}

    def _visit(node: ast.AST, fn_stack: tuple[str, ...], in_autocommit: bool) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            child_stack = (*fn_stack, node.name)
            for arg in node.args.defaults + [d for d in node.args.kw_defaults if d is not None]:
                _visit(arg, fn_stack, in_autocommit)
            for stmt in node.body:
                _visit(stmt, child_stack, False)
            return

        if isinstance(node, (ast.With, ast.AsyncWith)):
            for item in node.items:
                _visit(item.context_expr, fn_stack, in_autocommit)
                if item.optional_vars is not None:
                    _visit(item.optional_vars, fn_stack, in_autocommit)
            body_autocommit = in_autocommit or _with_has_autocommit_block(node)
            for stmt in node.body:
                _visit(stmt, fn_stack, body_autocommit)
            return

        if isinstance(node, ast.Call):
            if not in_autocommit and _is_concurrently_call(node, migration_context=migration_context):
                unguarded_in_scope.setdefault(fn_stack, []).append(node.lineno)
            if isinstance(node.func, ast.Name):
                call_sites.setdefault(node.func.id, []).append((fn_stack, in_autocommit))

        for child in ast.iter_child_nodes(node):
            _visit(child, fn_stack, in_autocommit)

    _visit(tree, (), False)

    def _is_scope_guarded(scope: tuple[str, ...], seen: set[tuple[str, ...]]) -> bool:
        if not scope or scope in {("upgrade",), ("downgrade",)}:
            return False
        if len(scope) > 1 or scope in seen:
            return False
        sites = call_sites.get(scope[0], [])
        if not sites:
            return False
        seen = seen | {scope}
        return all(in_ac or _is_scope_guarded(caller, seen) for caller, in_ac in sites)

    result: list[int] = []
    for scope, lines in unguarded_in_scope.items():
        if not _is_scope_guarded(scope, set()):
            result.extend(lines)
    return sorted(set(result))


def _has_destructive_opt_out(source_lines: list[str], node: ast.AST) -> bool:
    start = getattr(node, "lineno", 1)
    end = getattr(node, "end_lineno", start) or start
    if start >= 2 and source_lines[start - 2].lstrip().startswith("#"):
        if _DESTRUCTIVE_OPT_OUT_MARKER in source_lines[start - 2]:
            return True
    for ln in range(max(1, start), min(len(source_lines), end) + 1):
        if _DESTRUCTIVE_OPT_OUT_MARKER in source_lines[ln - 1]:
            return True
    return False


def _unwrapped_execute_text_call_ids(fn: ast.AST) -> set[int]:
    """Collect ``id(arg)`` for ``text(...)`` nodes nested directly inside ``*.execute(...)``."""
    ids: set[int] = set()
    for node in ast.walk(fn):
        if isinstance(node, ast.Call) and _call_name(node.func) == "execute":
            raw_args = [*node.args[:1]] + [
                kw.value for kw in node.keywords if kw.arg in {"statement", "sql", "text"}
            ]
            for arg in raw_args:
                if isinstance(arg, ast.Call) and _call_name(arg.func) == "text":
                    ids.add(id(arg))
    return ids


def _collect_batch_op_names(fn: ast.AST) -> set[str]:
    """Collect variable names bound to ``op.batch_alter_table(...)`` inside ``fn``."""
    names: set[str] = set()
    for node in ast.walk(fn):
        if isinstance(node, (ast.With, ast.AsyncWith)):
            for item in node.items:
                if (
                    isinstance(item.context_expr, ast.Call)
                    and _is_op_call(item.context_expr)
                    and _call_name(item.context_expr.func) == "batch_alter_table"
                    and isinstance(item.optional_vars, ast.Name)
                ):
                    names.add(item.optional_vars.id)
        elif (
            isinstance(node, ast.Assign)
            and isinstance(node.value, ast.Call)
            and _is_op_call(node.value)
            and _call_name(node.value.func) == "batch_alter_table"
        ):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    names.add(target.id)
    return names


def _check_rolling_upgrade_safety(
    tree: ast.Module,
    source_lines: list[str],
    rel_file: Path,
) -> list[str]:
    """Flag destructive DDL in Alembic ``upgrade()`` that breaks rolling deployments."""
    top_fns: dict[str, ast.FunctionDef] = {
        stmt.name: stmt for stmt in tree.body if isinstance(stmt, ast.FunctionDef)
    }
    upgrade_fn = top_fns.get("upgrade")
    if upgrade_fn is None:
        return []

    # Traverse upgrade() and any module-level helpers reachable from it (never downgrade()).
    reachable_fns: list[ast.FunctionDef] = []
    queue: list[ast.FunctionDef] = [upgrade_fn]
    visited: set[str] = {"upgrade"}
    while queue:
        fn = queue.pop(0)
        reachable_fns.append(fn)
        for sub in ast.walk(fn):
            if isinstance(sub, ast.Call) and isinstance(sub.func, ast.Name):
                callee = sub.func.id
                if callee != "downgrade" and callee not in visited and callee in top_fns:
                    visited.add(callee)
                    queue.append(top_fns[callee])

    violations: list[str] = []
    for fn in reachable_fns:
        unwrapped_text_ids = _unwrapped_execute_text_call_ids(fn)
        batch_op_names = _collect_batch_op_names(fn)
        for node in ast.walk(fn):
            if not isinstance(node, ast.Call):
                continue
            if id(node) in unwrapped_text_ids:
                continue
            if _has_destructive_opt_out(source_lines, node):
                continue
            fname = _call_name(node.func)
            is_op = _is_op_call(node)
            is_batch_op = (
                isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id in batch_op_names
            )
            reason: str | None = None
            if (is_op or is_batch_op) and fname in {"drop_table", "drop_column", "rename_table"}:
                caller = "op" if is_op else node.func.value.id  # type: ignore[union-attr]
                reason = f"{caller}.{fname}()"
            elif (is_op or is_batch_op) and fname == "alter_column":
                if any(
                    kw.arg == "new_column_name"
                    and not (isinstance(kw.value, ast.Constant) and kw.value.value is None)
                    for kw in node.keywords
                ):
                    caller = "op" if is_op else node.func.value.id  # type: ignore[union-attr]
                    reason = f"{caller}.alter_column(..., new_column_name=...)"
            elif fname in {"execute", "text"}:
                for sql_arg in _sql_args_for_call(node, unwrap_execute_text=True):
                    sql_text = _flatten_str_expr(sql_arg)
                    if not sql_text:
                        continue
                    match = _SQL_DESTRUCTIVE_UPGRADE_RE.search(_strip_sql_comments_and_literals(sql_text))
                    if match:
                        matched_sql = " ".join(match.group(0).split()).upper()
                        reason = f"SQL '{matched_sql}'"
                        break
            if reason:
                violations.append(
                    f"{rel_file}:{node.lineno}: destructive DDL ({reason}) in Alembic upgrade() "
                    "can break live replicas during rolling deployments; use expand-and-contract "
                    f"or add '# {_DESTRUCTIVE_OPT_OUT_MARKER}: <reason>' for retired-replica contract steps"
                )
    return violations


def _extract_revision_metadata(
    tree: ast.Module,
) -> tuple[str | None, list[str] | None, str | None]:
    """Extract ``(revision, down_revisions, error)`` from an Alembic revision module."""
    rev: str | None = None
    has_down = False
    downs: list[str] = []
    for stmt in tree.body:
        target_name: str | None = None
        val_node: ast.expr | None = None
        if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
            target_name = stmt.targets[0].id
            val_node = stmt.value
        elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name):
            target_name = stmt.target.id
            val_node = stmt.value
        if target_name == "revision":
            if isinstance(val_node, ast.Constant) and isinstance(val_node.value, str) and val_node.value.strip():
                rev = val_node.value.strip()
            else:
                return None, None, "revision must be a non-empty string literal"
        elif target_name == "down_revision":
            has_down = True
            if isinstance(val_node, ast.Constant) and val_node.value is None:
                downs = []
            elif isinstance(val_node, ast.Constant) and isinstance(val_node.value, str) and val_node.value.strip():
                downs = [val_node.value.strip()]
            elif isinstance(val_node, (ast.Tuple, ast.List)):
                parsed: list[str] = []
                for elt in val_node.elts:
                    if isinstance(elt, ast.Constant) and isinstance(elt.value, str) and elt.value.strip():
                        parsed.append(elt.value.strip())
                    else:
                        return None, None, "down_revision sequence entries must be non-empty string literals"
                downs = parsed
            else:
                return None, None, "down_revision must be None, a string literal, or a sequence of string literals"
    if rev is None:
        return None, None, "missing string literal 'revision'"
    if not has_down:
        return None, None, "missing 'down_revision' assignment"
    return rev, downs, None


def _find_revision_cycle(rev_to_downs: dict[str, list[str]]) -> str | None:
    """Return the first revision participating in a cycle, or None if acyclic."""
    state: dict[str, int] = {}

    def _dfs(node: str) -> bool:
        st = state.get(node, 0)
        if st == 1:
            return True
        if st == 2:
            return False
        state[node] = 1
        for parent in rev_to_downs.get(node, ()):
            if parent in rev_to_downs and _dfs(parent):
                return True
        state[node] = 2
        return False

    for rev in sorted(rev_to_downs):
        if _dfs(rev):
            return rev
    return None


def _validate_alembic_revision_graphs(
    by_dir: dict[Path, list[tuple[Path, str, list[str]]]],
    repo_root: Path,
) -> list[str]:
    """Verify each extension versions/ directory forms an acyclic single-head Alembic graph."""
    violations: list[str] = []
    for versions_dir, entries in sorted(by_dir.items()):
        rel_dir = versions_dir.relative_to(repo_root)
        rev_to_file: dict[str, Path] = {}
        rev_to_downs: dict[str, list[str]] = {}
        for rel_file, rev, downs in entries:
            if rev in rev_to_file:
                violations.append(
                    f"{rel_file}:1: duplicate Alembic revision '{rev}' "
                    f"(already defined in {rev_to_file[rev]})"
                )
                continue
            rev_to_file[rev] = rel_file
            rev_to_downs[rev] = downs

        referenced_downs: set[str] = set()
        for rev, downs in rev_to_downs.items():
            for parent in downs:
                referenced_downs.add(parent)
                if parent not in rev_to_file:
                    violations.append(
                        f"{rev_to_file[rev]}:1: down_revision '{parent}' does not exist in {rel_dir}"
                    )

        cycle_rev = _find_revision_cycle(rev_to_downs)
        if cycle_rev is not None:
            violations.append(
                f"{rev_to_file[cycle_rev]}:1: cycle detected in Alembic revision graph at '{cycle_rev}'"
            )

        heads = sorted(rev for rev in rev_to_file if rev not in referenced_downs)
        if len(heads) > 1:
            desc = ", ".join(f"{h} ({rev_to_file[h].name})" for h in heads)
            violations.append(
                f"{rel_dir}: multiple Alembic heads detected ({desc}); "
                "linearize down_revision or add a merge revision to keep a single head"
            )

    return violations


def _check_migration_ast_tree(
    tree: ast.Module,
    source_lines: list[str],
    py_file: Path,
    rel_file: Path,
    core_tables: set[str],
    pkg_name: str,
    *,
    revision_entries_by_dir: dict[Path, list[tuple[Path, str, list[str]]]] | None = None,
) -> list[str]:
    violations: list[str] = []
    is_composite = pkg_name == COMPOSITE_PKG_DIR
    is_revision = _is_alembic_revision_file(tree, py_file)
    is_migration_context = not is_composite and (
        is_revision or bool({"alembic", "migrations"} & set(rel_file.parts))
    )

    if not is_composite and is_revision:
        if revision_entries_by_dir is not None:
            rev, downs, err = _extract_revision_metadata(tree)
            if err or rev is None or downs is None:
                violations.append(f"{rel_file}:1: invalid Alembic revision metadata: {err}")
            else:
                revision_entries_by_dir.setdefault(py_file.parent, []).append((rel_file, rev, downs))
        top_fns = {
            stmt.name
            for stmt in tree.body
            if isinstance(stmt, ast.FunctionDef)
        }
        missing = [fn for fn in ("upgrade", "downgrade") if fn not in top_fns]
        if missing:
            violations.append(
                f"{rel_file}:1: Alembic revision missing required synchronous top-level function(s): "
                + ", ".join(f"{fn}()" for fn in missing)
            )
        violations.extend(_check_rolling_upgrade_safety(tree, source_lines, rel_file))

    for node in ast.walk(tree):
        # 1. Prohibits registering into core's alembic_version via alembic_version_locations()
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == "alembic_version_locations":
            if not all(_is_empty_collection_return(stmt) for stmt in node.body):
                violations.append(
                    f"{rel_file}:{node.lineno}: alembic_version_locations() must return empty "
                    "[]; registering branches into core alembic_version is forbidden"
                )

        # 2. Prohibits physical ForeignKeys targeting core tables
        if isinstance(node, ast.Call):
            fname = _call_name(node.func)
            if fname == "ForeignKey":
                target_arg = node.args[0] if node.args else next(
                    (kw.value for kw in node.keywords if kw.arg == "column"), None
                )
                if isinstance(target_arg, ast.Constant) and isinstance(target_arg.value, str):
                    tbl = _extract_table_from_fk_target(target_arg.value)
                    if tbl and tbl in core_tables:
                        violations.append(
                            f"{rel_file}:{node.lineno}: physical ForeignKey to core table "
                            f"'{tbl}' is forbidden; use logical (tenant_schema, bank_id) columns"
                        )
            elif fname == "ForeignKeyConstraint":
                ref_arg = node.args[1] if len(node.args) >= 2 else next(
                    (kw.value for kw in node.keywords if kw.arg == "refcolumns"), None
                )
                if isinstance(ref_arg, (ast.List, ast.Tuple)):
                    for elt in ref_arg.elts:
                        if isinstance(elt, ast.Constant) and isinstance(elt.value, str):
                            tbl = _extract_table_from_fk_target(elt.value)
                            if tbl and tbl in core_tables:
                                violations.append(
                                    f"{rel_file}:{node.lineno}: ForeignKeyConstraint to core table "
                                    f"'{tbl}' is forbidden; use logical (tenant_schema, bank_id) columns"
                                )
            elif fname == "create_foreign_key":
                ref_tbl_arg = node.args[2] if len(node.args) >= 3 else next(
                    (kw.value for kw in node.keywords if kw.arg == "referent_table"), None
                )
                if isinstance(ref_tbl_arg, ast.Constant) and isinstance(ref_tbl_arg.value, str):
                    tbl = ref_tbl_arg.value.strip().strip("\"'`").rsplit(".", 1)[-1].lower()
                    if tbl in core_tables:
                        violations.append(
                            f"{rel_file}:{node.lineno}: create_foreign_key to core table "
                            f"'{tbl}' is forbidden; use logical (tenant_schema, bank_id) columns"
                        )
            elif fname in {"execute", "text"}:
                if is_migration_context or _is_op_call(node):
                    for sql_arg in _sql_args_for_call(node, unwrap_execute_text=not is_migration_context):
                        sql_text = _flatten_str_expr(sql_arg)
                        if sql_text and _strip_sql_comments(sql_text).strip().rstrip(";").upper() == "COMMIT":
                            violations.append(
                                f"{rel_file}:{node.lineno}: manual execute('COMMIT') is forbidden; "
                                "use 'with op.get_context().autocommit_block():'"
                            )
                for sql_arg in _sql_args_for_call(node):
                    sql_text = _flatten_str_expr(sql_arg)
                    if not sql_text:
                        continue
                    for sql_m in _SQL_REFERENCES_RE.finditer(sql_text):
                        tbl = sql_m.group(1).lower()
                        if tbl in core_tables:
                            violations.append(
                                f"{rel_file}:{node.lineno}: SQL REFERENCES core table "
                                f"'{tbl}' is forbidden; use logical (tenant_schema, bank_id) columns"
                            )

            # 3. Validate explicit version_table=... kwargs
            if not is_composite:
                for kw in node.keywords:
                    if kw.arg == "version_table":
                        err = _validate_version_table_expr(kw.value, rel_file, node.lineno)
                        if err:
                            violations.append(err)

        # Validate version_table="..." assignments, dict subscripts, and dict literals
        if not is_composite:
            if isinstance(node, ast.Assign):
                for target in node.targets:
                    is_vt_name = isinstance(target, ast.Name) and target.id == "version_table"
                    is_vt_sub = (
                        isinstance(target, ast.Subscript)
                        and isinstance(target.slice, ast.Constant)
                        and target.slice.value == "version_table"
                    )
                    if is_vt_name or is_vt_sub:
                        err = _validate_version_table_expr(node.value, rel_file, node.lineno)
                        if err:
                            violations.append(err)
            elif isinstance(node, ast.Dict):
                for key, val in zip(node.keys, node.values, strict=False):
                    if isinstance(key, ast.Constant) and key.value == "version_table":
                        err = _validate_version_table_expr(val, rel_file, node.lineno)
                        if err:
                            violations.append(err)

    unguarded_concurrently = _find_unguarded_concurrently_lines(
        tree, migration_context=is_migration_context
    )
    if unguarded_concurrently:
        lines_str = ", ".join(str(ln) for ln in unguarded_concurrently)
        violations.append(
            f"{rel_file}:{unguarded_concurrently[0]}: CONCURRENTLY DDL at line(s) {lines_str} "
            "must run inside 'with op.get_context().autocommit_block():'"
        )
    return violations


def _env_sets_version_table(tree: ast.AST, call_node: ast.Call) -> bool:
    for kw in call_node.keywords:
        if kw.arg == "version_table":
            return not (isinstance(kw.value, ast.Constant) and kw.value.value is None)
    # Also accept context.configure(**opts) only if the file inserts a non-None "version_table" key.
    has_starred_kw = any(kw.arg is None for kw in call_node.keywords)
    if not has_starred_kw:
        return False
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Assign)
            and any(
                isinstance(t, ast.Subscript)
                and isinstance(t.slice, ast.Constant)
                and t.slice.value == "version_table"
                for t in node.targets
            )
            and not (isinstance(node.value, ast.Constant) and node.value.value is None)
        ):
            return True
        if isinstance(node, ast.Dict):
            for k, v in zip(node.keys, node.values, strict=False):
                if isinstance(k, ast.Constant) and k.value == "version_table":
                    if not (isinstance(v, ast.Constant) and v.value is None):
                        return True
    return False


def _check_alembic_ini(ini_file: Path, repo_root: Path) -> list[str]:
    violations: list[str] = []
    parser = configparser.ConfigParser()
    try:
        parser.read(ini_file, encoding="utf-8")
    except configparser.Error:
        return violations
    for section in parser.sections():
        if parser.has_option(section, "version_table"):
            vt = parser.get(section, "version_table").strip()
            if not vt.startswith("alembic_version_ext_"):
                violations.append(
                    f"{ini_file.relative_to(repo_root)}: alembic.ini version_table='{vt}' "
                    "must start with 'alembic_version_ext_'"
                )
    return violations


def _check_custom_alembic_env_tree(tree: ast.Module, rel_file: Path) -> list[str]:
    violations: list[str] = []
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "configure"
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "context"
        ):
            if not _env_sets_version_table(tree, node):
                violations.append(
                    f"{rel_file}:{node.lineno}: custom Alembic env.py "
                    "context.configure() must explicitly set version_table='alembic_version_ext_<pkg>'"
                )
    return violations


def check_migration_hygiene(repo_root: Path) -> list[str]:
    """Verify relational extension migration hygiene rules under extensions/*/."""
    extensions_root = repo_root / "extensions"
    if not extensions_root.is_dir():
        return []

    core_tables = discover_core_tables(repo_root)
    violations: list[str] = []
    for pkg_dir in sorted(extensions_root.iterdir()):
        if not pkg_dir.is_dir() or pkg_dir.name.startswith("."):
            continue
        violations.extend(_check_external_symlinks(pkg_dir, repo_root, pkg_dir.name))
        is_composite = pkg_dir.name == COMPOSITE_PKG_DIR
        revision_entries_by_dir: dict[Path, list[tuple[Path, str, list[str]]]] = {}

        for path in _iter_files(pkg_dir, frozenset({".py", ".ini"}), skip_tests=True):
            if path.suffix == ".ini":
                if not is_composite and path.name == "alembic.ini":
                    violations.extend(_check_alembic_ini(path, repo_root))
                continue

            rel_file = path.relative_to(repo_root)
            source_text = path.read_text(encoding="utf-8")
            try:
                tree = ast.parse(source_text, filename=str(path))
            except SyntaxError as exc:
                violations.append(f"{rel_file}:{exc.lineno or 1}: Python syntax error: {exc.msg}")
                continue

            violations.extend(
                _check_migration_ast_tree(
                    tree,
                    source_text.splitlines(),
                    path,
                    rel_file,
                    core_tables,
                    pkg_dir.name,
                    revision_entries_by_dir=None if is_composite else revision_entries_by_dir,
                )
            )
            if not is_composite and path.name == "env.py":
                violations.extend(_check_custom_alembic_env_tree(tree, rel_file))

        if not is_composite and revision_entries_by_dir:
            violations.extend(_validate_alembic_revision_graphs(revision_entries_by_dir, repo_root))
    return violations


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Enforce cross-package extension isolation and migration hygiene gates."
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parent.parent,
        help="Repository root directory",
    )
    parser.add_argument(
        "--cross-import",
        action="store_true",
        help="Run cross-extension Python and frontend import guard",
    )
    parser.add_argument(
        "--migration-hygiene",
        action="store_true",
        help="Run migration hygiene checks (core FKs, alembic_version isolation)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    repo_root = args.root.resolve()
    run_cross = args.cross_import or not (args.cross_import or args.migration_hygiene)
    run_migration = args.migration_hygiene or not (args.cross_import or args.migration_hygiene)

    failures: list[str] = []
    if run_cross:
        cross_violations = check_cross_extension_imports(repo_root)
        if cross_violations:
            failures.extend(cross_violations)
        else:
            print("[PASS] Cross-extension import guard: zero cross-extension imports found.")

    if run_migration:
        mig_violations = check_migration_hygiene(repo_root)
        if mig_violations:
            failures.extend(mig_violations)
        else:
            print(
                "[PASS] Migration hygiene gate: zero core FKs or core alembic_version registrations."
            )

    if failures:
        for item in failures:
            sys.stderr.write(f"[FAIL] {item}\n")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
