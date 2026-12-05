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
EXCLUDED_DIRS = frozenset({".git", ".venv", "venv", "node_modules", "__pycache__", ".pytest_cache", "build", "dist", ".eggs"})
FRONTEND_FILE_SUFFIXES = frozenset({".ts", ".tsx", ".js", ".jsx", ".mjs", ".mts"})
DEFAULT_FRONTEND_SHARED_STEMS = frozenset({"auth", "registry", "runtime", "runtime-config", "header-links", "middleware-hook", "middleware-registry", "token-resolvers"})
BASELINE_CORE_TABLES = frozenset({
    "alembic_version", "async_operations", "banks", "chunks", "directives", "documents", "entities",
    "entity_cooccurrences", "memory_links", "memory_units", "mental_models", "unit_entities", "webhook_deliveries", "webhooks",
})

_COMMENT_OR_STR_RE = re.compile(r'(?P<str>"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'|`(?:\\.|[^`\\])*`)|/\*[\s\S]*?\*/|//[^\n]*')
_ES_BINDING = r"(?:\*\s+as\s+[A-Za-z_$][\w$]*|\{[^}]*\}|[A-Za-z_$][\w$]*(?:\s*,\s*(?:\*\s+as\s+[A-Za-z_$][\w$]*|\{[^}]*\}))?)"
TS_IMPORT_RE = re.compile(
    rf'(?<![.$\w])import\s+(?:type\s+)?{_ES_BINDING}\s+from\s+["\']([^"\']+)["\']'
    r'|(?<![.$\w])export\s+(?:type\s+)?(?:\*(?:\s+as\s+[A-Za-z_$][\w$]*)?|\{[^}]*\})\s+from\s+["\']([^"\']+)["\']'
    r'|(?<![.$\w])import\s+["\']([^"\']+)["\']|(?<![.$\w])(?:import|require)\s*\(\s*["\']([^"\']+)["\']\s*\)',
)

_SCHEMA_QUAL_PREFIX = r"(?:(?:[`\"\w]+|[`\"]?\{_VAR_\}[`\"]?)\.)?(?:\{_VAR_\})?"
_SQL_CREATE_TABLE_RE = re.compile(
    rf"\bCREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?{_SCHEMA_QUAL_PREFIX}[`\"]?([A-Za-z_][A-Za-z0-9_]*)[`\"]?\b",
    re.IGNORECASE,
)
_SQL_REFERENCES_RE = re.compile(
    rf"\bREFERENCES\s+{_SCHEMA_QUAL_PREFIX}[`\"]?([A-Za-z_][A-Za-z0-9_]*)[`\"]?(?=\s*\(|\s|;|,|$)",
    re.IGNORECASE,
)
_SQL_COMMENT_OR_LITERAL_RE = re.compile(r"(?P<str>'(?:''|[^'])*')|/\*[\s\S]*?\*/|--[^\n]*")
_SQL_COMMENT_RE = re.compile(r"/\*[\s\S]*?\*/|--[^\n]*")
_SQL_IDENT_OR_VAR = r'(?:["`]?[A-Za-z_][A-Za-z0-9_]*["`]?|\{_VAR_\})'
_SQL_DESTRUCTIVE_UPGRADE_RE = re.compile(
    rf"\b(?:DROP\s+TABLE|DROP\s+COLUMN|RENAME\s+COLUMN)\b"
    rf"|\bALTER\s+TABLE\b[^;]*\bRENAME\s+TO\b"
    rf"|\bALTER\s+TABLE\b[^;]*\bDROP\s+"
    rf"(?!COLUMN\b|CONSTRAINT\b|DEFAULT\b|NOT\s+NULL\b|IDENTITY\b|EXPRESSION\b)(?:IF\s+EXISTS\s+)?{_SQL_IDENT_OR_VAR}"
    rf"|\bALTER\s+TABLE\b[^;]*\bRENAME\s+(?!COLUMN\b|CONSTRAINT\b|TO\b){_SQL_IDENT_OR_VAR}\s+TO\b",
    re.IGNORECASE,
)
_DESTRUCTIVE_OPT_OUT_MARKER = "omh-allow-destructive-upgrade"


def _pkg_dirs(root: Path) -> list[Path]:
    return [p for p in sorted(root.iterdir()) if p.is_dir() and not p.name.startswith(".")] if root.is_dir() else []


def _const_str(node: ast.AST | None) -> str | None:
    return node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else None


def _call_name(func: ast.expr) -> str | None:
    return func.id if isinstance(func, ast.Name) else func.attr if isinstance(func, ast.Attribute) else None


def _call_arg(node: ast.Call, pos: int, *kw_names: str) -> ast.expr | None:
    return node.args[pos] if len(node.args) > pos else next((kw.value for kw in node.keywords if kw.arg in kw_names), None)


def _iter_files(root: Path, suffixes: frozenset[str], *, skip_tests: bool = False) -> list[Path]:
    if not root.is_dir():
        return []
    files: list[Path] = []
    visited: set[tuple[int, int]] = set()
    for dirpath, dirnames, filenames in os.walk(root, followlinks=True):
        st = os.stat(dirpath)
        if (st.st_dev, st.st_ino) in visited:
            dirnames[:] = []
            continue
        visited.add((st.st_dev, st.st_ino))
        dirnames[:] = sorted(
            d for d in dirnames
            if d not in EXCLUDED_DIRS and not d.endswith(".egg-info") and not (skip_tests and d == "tests")
        )
        files.extend(
            p for f in sorted(filenames) if (p := Path(dirpath) / f).is_file() and (not suffixes or p.suffix in suffixes)
        )
    return files


def _check_external_symlinks(root: Path, repo_root: Path, pkg_label: str) -> list[str]:
    if not root.is_dir():
        return []
    root_resolved = root.resolve()
    violations: list[str] = []
    for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
        dirnames[:] = sorted(d for d in dirnames if d not in EXCLUDED_DIRS and not d.endswith(".egg-info"))
        for name in [*dirnames, *sorted(filenames)]:
            entry = Path(dirpath) / name
            if entry.is_symlink() and not (target := entry.resolve()).is_relative_to(root_resolved):
                violations.append(f"{entry.relative_to(repo_root)}: external symlink target '{target}' escapes '{pkg_label}'")
    return violations


def strip_js_comments(source: str) -> str:
    return _COMMENT_OR_STR_RE.sub(
        lambda m: m.group("str") if m.group("str") is not None else ("\n" * m.group(0).count("\n") or " "),
        source,
    )


def _discover_python_modules_by_ext(extensions_root: Path) -> dict[str, set[str]]:
    modules_by_ext: dict[str, set[str]] = {}
    for pkg_dir in _pkg_dirs(extensions_root):
        slug = pkg_dir.name.replace("-", "_")
        owned = {slug} if slug.startswith("hindsight_ext_") else {slug, f"hindsight_ext_{slug}"}
        src_dir = pkg_dir / "src"
        if src_dir.is_dir():
            for child in src_dir.iterdir():
                if child.is_dir() and not child.name.startswith(".") and not child.name.endswith(".egg-info"):
                    owned.add(child.name)
                elif child.is_file() and child.suffix == ".py" and child.stem != "__init__":
                    owned.add(child.stem)
        modules_by_ext[pkg_dir.name] = owned
    return modules_by_ext


def _check_python_cross_imports(repo_root: Path) -> list[str]:
    extensions_root = repo_root / "extensions"
    modules_by_ext = _discover_python_modules_by_ext(extensions_root)
    violations: list[str] = []

    for pkg_dir in _pkg_dirs(extensions_root):
        violations.extend(_check_external_symlinks(pkg_dir, repo_root, pkg_dir.name))
        own_modules = modules_by_ext.get(pkg_dir.name, set())
        foreign_modules = {
            mod: other
            for other, mods in modules_by_ext.items()
            if other not in {pkg_dir.name, COMPOSITE_PKG_DIR}
            for mod in mods
        }
        for py_file in _iter_files(pkg_dir, frozenset({".py"})):
            rel_file = py_file.relative_to(repo_root)
            try:
                tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
            except SyntaxError as exc:
                violations.append(f"{rel_file}:{exc.lineno or 1}: Python syntax error: {exc.msg}")
                continue

            for node in ast.walk(tree):
                roots: list[tuple[int, str]] = []
                if isinstance(node, ast.Import):
                    roots = [(node.lineno, a.name.split(".", 1)[0]) for a in node.names]
                elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                    roots = [(node.lineno, node.module.split(".", 1)[0])]
                elif (
                    isinstance(node, ast.Call)
                    and pkg_dir.name != COMPOSITE_PKG_DIR
                    and _call_name(node.func) in {"import_module", "__import__"}
                    and (dyn := _const_str(_call_arg(node, 0, "name")))
                ):
                    roots = [(node.lineno, dyn.split(".", 1)[0])]

                for lineno, top_mod in roots:
                    if top_mod in own_modules or (top_mod == COMPOSITE_MODULE and pkg_dir.name != COMPOSITE_PKG_DIR):
                        continue
                    if top_mod in foreign_modules:
                        violations.append(
                            f"{rel_file}:{lineno}: cross-extension Python import '{top_mod}' "
                            f"(owned by '{foreign_modules[top_mod]}') is forbidden in '{pkg_dir.name}'"
                        )
                    elif top_mod.startswith("hindsight_ext_") and top_mod != COMPOSITE_MODULE:
                        violations.append(
                            f"{rel_file}:{lineno}: cross-extension Python import '{top_mod}' is forbidden in '{pkg_dir.name}'"
                        )
    return violations


def _is_allowed_ext_subpath(parts: tuple[str, ...], pkg_name: str, shared_stems: set[str]) -> bool:
    return not parts or parts[0] == pkg_name or (len(parts) == 1 and Path(parts[0]).stem in shared_stems)


def _norm_join(base: Path, rel: str) -> Path:
    return Path(posixpath.normpath(posixpath.join(str(base).replace("\\", "/"), rel)))


def _check_frontend_cross_imports(repo_root: Path) -> list[str]:
    violations: list[str] = []
    overlay_ext_root = repo_root / "control-plane" / "overlay" / "src" / "extensions"
    shared_stems = set(DEFAULT_FRONTEND_SHARED_STEMS)
    if overlay_ext_root.is_dir():
        shared_stems.update(e.stem for e in overlay_ext_root.iterdir() if e.is_file() and e.suffix in FRONTEND_FILE_SUFFIXES)

    virtual_ext_root = Path("/__omh_cp__/src/extensions")
    extensions_root = repo_root / "extensions"
    targets = [(c.name, c, virtual_ext_root / c.name) for c in _pkg_dirs(overlay_ext_root)] + [
        (p.name, p / "ui", virtual_ext_root / p.name) for p in _pkg_dirs(extensions_root) if (p / "ui").is_dir()
    ]
    roots_on_disk = ((extensions_root.resolve(), False), (overlay_ext_root.resolve(), True))

    for pkg_name, src_root, virtual_root in targets:
        violations.extend(_check_external_symlinks(src_root, repo_root, pkg_name))
        for ts_file in _iter_files(src_root, FRONTEND_FILE_SUFFIXES):
            rel_file = ts_file.relative_to(repo_root)
            stripped = strip_js_comments(ts_file.read_text(encoding="utf-8"))
            file_virtual_dir = (virtual_root / ts_file.relative_to(src_root)).parent

            for match in TS_IMPORT_RE.finditer(stripped):
                spec = next(g for g in match.groups() if g is not None)
                lineno = stripped[: match.start()].count("\n") + 1
                if spec.startswith("@/"):
                    norm_at = posixpath.normpath(spec[2:])
                    if norm_at == "extensions" or norm_at.startswith("extensions/"):
                        rel_ext = norm_at[len("extensions/") :] if norm_at.startswith("extensions/") else ""
                        parts = tuple(p for p in rel_ext.split("/") if p and p != ".")
                        if not _is_allowed_ext_subpath(parts, pkg_name, shared_stems):
                            violations.append(f"{rel_file}:{lineno}: cross-extension frontend import '{spec}' is forbidden in '{pkg_name}'")
                elif spec.startswith("."):
                    resolved = _norm_join(file_virtual_dir, spec)
                    if resolved.is_relative_to(virtual_ext_root):
                        rel_parts = resolved.relative_to(virtual_ext_root).parts
                        if not _is_allowed_ext_subpath(rel_parts, pkg_name, shared_stems):
                            violations.append(
                                f"{rel_file}:{lineno}: cross-extension relative import '{spec}' resolves to '{rel_parts[0]}' in '{pkg_name}'"
                            )
                            continue
                    disk_resolved = _norm_join(ts_file.parent.resolve(), spec)
                    for root_path, check_shared in roots_on_disk:
                        if disk_resolved.is_relative_to(root_path) and (rel_disk := disk_resolved.relative_to(root_path).parts):
                            ok = _is_allowed_ext_subpath(rel_disk, pkg_name, shared_stems) if check_shared else rel_disk[0] == pkg_name
                            if not ok:
                                violations.append(
                                    f"{rel_file}:{lineno}: cross-extension relative import '{spec}' resolves to '{rel_disk[0]}' in '{pkg_name}'"
                                )
                            break
    return violations


def check_cross_extension_imports(repo_root: Path) -> list[str]:
    """Return a list of cross-extension Python or TypeScript/JS import violations."""
    return _check_python_cross_imports(repo_root) + _check_frontend_cross_imports(repo_root)


def _flatten_str_expr(expr: ast.expr | None) -> str | None:
    if expr is None:
        return None
    if (s := _const_str(expr)) is not None:
        return s
    if isinstance(expr, ast.JoinedStr):
        return "".join(s if (s := _const_str(v)) is not None else "{_VAR_}" for v in expr.values)
    if isinstance(expr, ast.BinOp) and isinstance(expr.op, ast.Add):
        left, right = _flatten_str_expr(expr.left), _flatten_str_expr(expr.right)
        return None if left is None and right is None else f"{left or '{_VAR_}'}{right or '{_VAR_}'}"
    return None


def _sql_args_for_call(node: ast.Call, *, unwrap_execute_text: bool = False) -> list[ast.expr]:
    args = [*node.args[:1], *(kw.value for kw in node.keywords if kw.arg in {"statement", "sql", "text"})]
    if not (unwrap_execute_text and _call_name(node.func) == "execute"):
        return args
    return [
        sub
        for arg in args
        for sub in (_sql_args_for_call(arg) if isinstance(arg, ast.Call) and _call_name(arg.func) == "text" else [arg])
    ]


def discover_core_tables(repo_root: Path) -> set[str]:
    """Discover core Hindsight SQL tables from upstream models and Alembic revisions."""
    tables = set(BASELINE_CORE_TABLES)
    api_dir = repo_root / "upstream" / "hindsight" / "hindsight-api-slim" / "hindsight_api"
    versions_dir = api_dir / "alembic" / "versions"
    candidates = [p for p in [api_dir / "models.py"] if p.is_file()] + (
        sorted(versions_dir.glob("*.py")) if versions_dir.is_dir() else []
    )
    for path in candidates:
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        except SyntaxError:
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign) and (val := _const_str(node.value)):
                if any(isinstance(t, ast.Name) and t.id == "__tablename__" for t in node.targets):
                    tables.add(val.lower())
            elif isinstance(node, ast.Call):
                if isinstance(node.func, ast.Attribute) and node.func.attr == "create_table" and node.args and (tbl := _const_str(node.args[0])):
                    tables.add(tbl.lower())
                elif _call_name(node.func) in {"execute", "text"}:
                    for arg in _sql_args_for_call(node):
                        if sql_text := _flatten_str_expr(arg):
                            tables.update(m.group(1).lower() for m in _SQL_CREATE_TABLE_RE.finditer(sql_text))
    return tables


def _is_empty_collection_return(stmt: ast.stmt) -> bool:
    if isinstance(stmt, ast.Pass):
        return True
    if isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Constant):
        return stmt.value.value is Ellipsis or isinstance(stmt.value.value, str)
    if isinstance(stmt, ast.Return):
        val = stmt.value
        return (isinstance(val, (ast.List, ast.Tuple, ast.Set)) and not val.elts) or (
            isinstance(val, ast.Call) and isinstance(val.func, ast.Name) and val.func.id in {"list", "tuple", "set"} and not val.args and not val.keywords
        )
    return False


def _extract_table_from_fk_target(target: str) -> str | None:
    parts = [p.strip().strip("\"'`") for p in target.strip().strip("\"'`").split(".") if p.strip()]
    return parts[-2].lower() if len(parts) >= 2 else None


def _validate_version_table_expr(val_node: ast.expr, rel_file: Path, lineno: int) -> str | None:
    if (vt := _const_str(val_node)) is not None and not vt.strip().startswith("alembic_version_ext_"):
        return f"{rel_file}:{lineno}: version_table='{vt.strip()}' must start with 'alembic_version_ext_'"
    return None


def _iter_version_table_bindings(node: ast.AST, *, include_name: bool = True) -> list[ast.expr]:
    if isinstance(node, ast.Assign):
        return [
            node.value
            for t in node.targets
            if (include_name and isinstance(t, ast.Name) and t.id == "version_table")
            or (isinstance(t, ast.Subscript) and _const_str(t.slice) == "version_table")
        ]
    if isinstance(node, ast.Dict):
        return [v for k, v in zip(node.keys, node.values, strict=False) if k is not None and _const_str(k) == "version_table"]
    return []


def _is_alembic_revision_file(tree: ast.Module, py_file: Path) -> bool:
    parent = py_file.parent
    if (
        parent.name == "versions"
        and py_file.name != "__init__.py"
        and (parent.parent.name in {"alembic", "migrations"} or (parent.parent / "env.py").is_file() or (parent.parent / "script.py.mako").is_file())
    ):
        return True
    assigned = {
        t.id
        for stmt in tree.body
        for t in (stmt.targets if isinstance(stmt, ast.Assign) else [stmt.target] if isinstance(stmt, ast.AnnAssign) else [])
        if isinstance(t, ast.Name)
    }
    return {"revision", "down_revision"}.issubset(assigned)


def _is_op_call(node: ast.Call) -> bool:
    return isinstance(node.func, ast.Attribute) and isinstance(node.func.value, ast.Name) and node.func.value.id == "op"


def _is_concurrently_call(node: ast.Call, *, migration_context: bool) -> bool:
    if not migration_context and not _is_op_call(node):
        return False
    fname = _call_name(node.func)
    if fname in {"execute", "text"}:
        return any(
            (sql := _flatten_str_expr(arg)) is not None and bool(re.search(r"\bCONCURRENTLY\b", _SQL_COMMENT_RE.sub("", sql), re.IGNORECASE))
            for arg in _sql_args_for_call(node, unwrap_execute_text=not migration_context)
        )
    return fname in {"create_index", "drop_index"} and any(
        kw.arg == "postgresql_concurrently" and isinstance(kw.value, ast.Constant) and bool(kw.value.value)
        for kw in node.keywords
    )


def _collect_concurrently_sites(
    node: ast.AST,
    stack: tuple[str, ...],
    in_ac: bool,
    *,
    migration_context: bool,
    unguarded: dict[tuple[str, ...], list[int]],
    call_sites: dict[str, list[tuple[tuple[str, ...], bool]]],
) -> None:
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
        for arg in [*node.args.defaults, *(d for d in node.args.kw_defaults if d is not None)]:
            _collect_concurrently_sites(
                arg, stack, in_ac, migration_context=migration_context, unguarded=unguarded, call_sites=call_sites
            )
        for stmt in node.body:
            _collect_concurrently_sites(
                stmt, (*stack, node.name), False, migration_context=migration_context, unguarded=unguarded, call_sites=call_sites
            )
        return
    if isinstance(node, (ast.With, ast.AsyncWith)):
        has_ac = in_ac
        for item in node.items:
            _collect_concurrently_sites(
                item.context_expr, stack, in_ac, migration_context=migration_context, unguarded=unguarded, call_sites=call_sites
            )
            if item.optional_vars is not None:
                _collect_concurrently_sites(
                    item.optional_vars, stack, in_ac, migration_context=migration_context, unguarded=unguarded, call_sites=call_sites
                )
            if any(isinstance(s, ast.Call) and _call_name(s.func) == "autocommit_block" for s in ast.walk(item.context_expr)):
                has_ac = True
        for stmt in node.body:
            _collect_concurrently_sites(
                stmt, stack, has_ac, migration_context=migration_context, unguarded=unguarded, call_sites=call_sites
            )
        return
    if isinstance(node, ast.Call):
        if not in_ac and _is_concurrently_call(node, migration_context=migration_context):
            unguarded.setdefault(stack, []).append(node.lineno)
        if isinstance(node.func, ast.Name):
            call_sites.setdefault(node.func.id, []).append((stack, in_ac))
    for child in ast.iter_child_nodes(node):
        _collect_concurrently_sites(
            child, stack, in_ac, migration_context=migration_context, unguarded=unguarded, call_sites=call_sites
        )


def _find_unguarded_concurrently_lines(tree: ast.Module, *, migration_context: bool) -> list[int]:
    unguarded: dict[tuple[str, ...], list[int]] = {}
    call_sites: dict[str, list[tuple[tuple[str, ...], bool]]] = {}
    _collect_concurrently_sites(
        tree, (), False, migration_context=migration_context, unguarded=unguarded, call_sites=call_sites
    )

    def _guarded(scope: tuple[str, ...], seen: set[tuple[str, ...]]) -> bool:
        if len(scope) != 1 or scope[0] in {"upgrade", "downgrade"} or scope in seen:
            return False
        return bool(sites := call_sites.get(scope[0])) and all(ac or _guarded(c, seen | {scope}) for c, ac in sites)

    return sorted({ln for scope, lines in unguarded.items() if not _guarded(scope, set()) for ln in lines})


def _has_destructive_opt_out(source_lines: list[str], node: ast.AST) -> bool:
    start = getattr(node, "lineno", 1)
    end = getattr(node, "end_lineno", start) or start
    if start >= 2 and source_lines[start - 2].lstrip().startswith("#") and _DESTRUCTIVE_OPT_OUT_MARKER in source_lines[start - 2]:
        return True
    return any(_DESTRUCTIVE_OPT_OUT_MARKER in source_lines[ln - 1] for ln in range(max(1, start), min(len(source_lines), end) + 1))


def _check_rolling_upgrade_safety(tree: ast.Module, source_lines: list[str], rel_file: Path) -> list[str]:
    top_fns = {stmt.name: stmt for stmt in tree.body if isinstance(stmt, ast.FunctionDef)}
    if "upgrade" not in top_fns:
        return []

    reachable, queue, visited = [], [top_fns["upgrade"]], {"upgrade"}
    while queue:
        fn = queue.pop(0)
        reachable.append(fn)
        for sub in ast.walk(fn):
            if isinstance(sub, ast.Name) and sub.id != "downgrade" and sub.id not in visited and sub.id in top_fns:
                visited.add(sub.id)
                queue.append(top_fns[sub.id])

    unwrapped_sets_and_batches = []
    for fn in reachable:
        unwrapped_text_ids = {
            id(arg) for n in ast.walk(fn) if isinstance(n, ast.Call) and _call_name(n.func) == "execute"
            for arg in _sql_args_for_call(n) if isinstance(arg, ast.Call) and _call_name(arg.func) == "text"
        }
        batch_ops = {
            t.id for n in ast.walk(fn)
            for call, targets in ([(i.context_expr, [i.optional_vars]) for i in n.items] if isinstance(n, (ast.With, ast.AsyncWith)) else [(n.value, n.targets)] if isinstance(n, ast.Assign) else [])
            if isinstance(call, ast.Call) and _is_op_call(call) and _call_name(call.func) == "batch_alter_table"
            for t in targets if isinstance(t, ast.Name)
        }
        unwrapped_sets_and_batches.append((fn, unwrapped_text_ids, batch_ops))

    violations: list[str] = []
    for fn, unwrapped_text_ids, batch_ops in unwrapped_sets_and_batches:
        for node in ast.walk(fn):
            if not isinstance(node, ast.Call) or id(node) in unwrapped_text_ids or _has_destructive_opt_out(source_lines, node):
                continue
            fname = _call_name(node.func)
            caller = (
                "op" if _is_op_call(node)
                else node.func.value.id if isinstance(node.func, ast.Attribute) and isinstance(node.func.value, ast.Name) and node.func.value.id in batch_ops
                else None
            )
            reason: str | None = None
            if caller and fname in {"drop_table", "drop_column", "rename_table"}:
                reason = f"{caller}.{fname}()"
            elif caller and fname == "alter_column" and any(kw.arg == "new_column_name" and not (isinstance(kw.value, ast.Constant) and kw.value.value is None) for kw in node.keywords):
                reason = f"{caller}.alter_column(..., new_column_name=...)"
            elif fname in {"execute", "text"}:
                for sql_arg in _sql_args_for_call(node, unwrap_execute_text=True):
                    if (sql_text := _flatten_str_expr(sql_arg)) and (
                        m := _SQL_DESTRUCTIVE_UPGRADE_RE.search(_SQL_COMMENT_OR_LITERAL_RE.sub(lambda m: "''" if m.group("str") is not None else " ", sql_text))
                    ):
                        reason = f"SQL '{' '.join(m.group(0).split()).upper()}'"
                        break
            if reason:
                violations.append(
                    f"{rel_file}:{node.lineno}: destructive DDL ({reason}) in Alembic upgrade() can break live replicas during rolling deployments; "
                    f"use expand-and-contract or add '# {_DESTRUCTIVE_OPT_OUT_MARKER}: <reason>' for retired-replica contract steps"
                )
    return violations


def _extract_revision_metadata(tree: ast.Module) -> tuple[str | None, list[str] | None, str | None]:
    rev: str | None = None
    has_down = False
    downs: list[str] = []
    for stmt in tree.body:
        if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
            name, val = stmt.targets[0].id, stmt.value
        elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name):
            name, val = stmt.target.id, stmt.value
        else:
            continue
        if name == "revision":
            if not (s := _const_str(val)) or not s.strip():
                return None, None, "revision must be a non-empty string literal"
            rev = s.strip()
        elif name == "down_revision":
            has_down = True
            if isinstance(val, ast.Constant) and val.value is None:
                downs = []
            elif (s := _const_str(val)) and s.strip():
                downs = [s.strip()]
            elif isinstance(val, (ast.Tuple, ast.List)):
                items = [s.strip() for elt in val.elts if (s := _const_str(elt)) and s.strip()]
                if len(items) != len(val.elts):
                    return None, None, "down_revision sequence entries must be non-empty string literals"
                downs = items
            else:
                return None, None, "down_revision must be None, a string literal, or a sequence of string literals"
    if rev is None:
        return None, None, "missing string literal 'revision'"
    if not has_down:
        return None, None, "missing 'down_revision' assignment"
    return rev, downs, None


def _find_revision_cycle(rev_to_downs: dict[str, list[str]]) -> str | None:
    state: dict[str, int] = {}

    def _dfs(n: str) -> bool:
        if (st := state.get(n, 0)) != 0:
            return st == 1
        state[n] = 1
        if any(p in rev_to_downs and _dfs(p) for p in rev_to_downs.get(n, ())):
            return True
        state[n] = 2
        return False

    return next((r for r in sorted(rev_to_downs) if _dfs(r)), None)


def _validate_alembic_revision_graphs(
    by_dir: dict[Path, list[tuple[Path, str, list[str]]]],
    repo_root: Path,
) -> list[str]:
    violations: list[str] = []
    for versions_dir, entries in sorted(by_dir.items()):
        rel_dir = versions_dir.relative_to(repo_root)
        rev_to_file: dict[str, Path] = {}
        rev_to_downs: dict[str, list[str]] = {}
        for rel_file, rev, downs in entries:
            if rev in rev_to_file:
                violations.append(f"{rel_file}:1: duplicate Alembic revision '{rev}' (already defined in {rev_to_file[rev]})")
            else:
                rev_to_file[rev], rev_to_downs[rev] = rel_file, downs

        referenced = {p for downs in rev_to_downs.values() for p in downs}
        violations.extend(
            f"{rev_to_file[rev]}:1: down_revision '{parent}' does not exist in {rel_dir}"
            for rev, downs in rev_to_downs.items()
            for parent in downs
            if parent not in rev_to_file
        )
        if cycle_rev := _find_revision_cycle(rev_to_downs):
            violations.append(f"{rev_to_file[cycle_rev]}:1: cycle detected in Alembic revision graph at '{cycle_rev}'")
        if len(heads := sorted(rev for rev in rev_to_file if rev not in referenced)) > 1:
            desc = ", ".join(f"{h} ({rev_to_file[h].name})" for h in heads)
            violations.append(
                f"{rel_dir}: multiple Alembic heads detected ({desc}); "
                "linearize down_revision or add a merge revision to keep a single head"
            )
    return violations


def _check_revision_structure(
    tree: ast.Module,
    source_lines: list[str],
    py_file: Path,
    rel_file: Path,
    revision_entries_by_dir: dict[Path, list[tuple[Path, str, list[str]]]] | None,
) -> list[str]:
    violations: list[str] = []
    if revision_entries_by_dir is not None:
        rev, downs, err = _extract_revision_metadata(tree)
        if err or rev is None or downs is None:
            violations.append(f"{rel_file}:1: invalid Alembic revision metadata: {err}")
        else:
            revision_entries_by_dir.setdefault(py_file.parent, []).append((rel_file, rev, downs))
    top_fns = {stmt.name for stmt in tree.body if isinstance(stmt, ast.FunctionDef)}
    if missing := [fn for fn in ("upgrade", "downgrade") if fn not in top_fns]:
        violations.append(f"{rel_file}:1: Alembic revision missing required synchronous top-level function(s): {', '.join(f'{fn}()' for fn in missing)}")
    violations.extend(_check_rolling_upgrade_safety(tree, source_lines, rel_file))
    return violations


def _check_migration_call_node(
    node: ast.Call,
    rel_file: Path,
    core_tables: set[str],
    *,
    is_migration_context: bool,
    is_composite: bool,
) -> list[str]:
    violations: list[str] = []
    fk_suffix = "is forbidden; use logical (tenant_schema, bank_id) columns"
    fname = _call_name(node.func)
    if fname == "ForeignKey" and (col := _const_str(_call_arg(node, 0, "column"))) and (tbl := _extract_table_from_fk_target(col)) in core_tables:
        violations.append(f"{rel_file}:{node.lineno}: physical ForeignKey to core table '{tbl}' {fk_suffix}")
    elif fname == "ForeignKeyConstraint" and isinstance(ref := _call_arg(node, 1, "refcolumns"), (ast.List, ast.Tuple)):
        violations.extend(
            f"{rel_file}:{node.lineno}: ForeignKeyConstraint to core table '{tbl}' {fk_suffix}"
            for elt in ref.elts if (s := _const_str(elt)) and (tbl := _extract_table_from_fk_target(s)) in core_tables
        )
    elif fname == "create_foreign_key" and (ref_tbl := _const_str(_call_arg(node, 2, "referent_table"))):
        if (tbl := ref_tbl.strip().strip("\"'`").rsplit(".", 1)[-1].lower()) in core_tables:
            violations.append(f"{rel_file}:{node.lineno}: create_foreign_key to core table '{tbl}' {fk_suffix}")
    elif fname in {"execute", "text"}:
        if is_migration_context or _is_op_call(node):
            for arg in _sql_args_for_call(node, unwrap_execute_text=not is_migration_context):
                if (sql := _flatten_str_expr(arg)) and _SQL_COMMENT_RE.sub("", sql).strip().rstrip(";").upper() == "COMMIT":
                    violations.append(f"{rel_file}:{node.lineno}: manual execute('COMMIT') is forbidden; use 'with op.get_context().autocommit_block():'")
        for arg in _sql_args_for_call(node):
            if sql := _flatten_str_expr(arg):
                violations.extend(
                    f"{rel_file}:{node.lineno}: SQL REFERENCES core table '{tbl}' {fk_suffix}"
                    for m in _SQL_REFERENCES_RE.finditer(sql) if (tbl := m.group(1).lower()) in core_tables
                )
    if not is_composite:
        violations.extend(
            err for kw in node.keywords if kw.arg == "version_table" and (err := _validate_version_table_expr(kw.value, rel_file, node.lineno))
        )
    return violations


def _check_migration_ast_tree(
    tree: ast.Module, source_lines: list[str], py_file: Path, rel_file: Path, core_tables: set[str], pkg_name: str,
    *, revision_entries_by_dir: dict[Path, list[tuple[Path, str, list[str]]]] | None = None,
) -> list[str]:
    violations: list[str] = []
    is_composite = pkg_name == COMPOSITE_PKG_DIR
    is_revision = _is_alembic_revision_file(tree, py_file)
    is_migration_context = not is_composite and (is_revision or bool({"alembic", "migrations"} & set(rel_file.parts)))

    if not is_composite and is_revision:
        violations.extend(_check_revision_structure(tree, source_lines, py_file, rel_file, revision_entries_by_dir))

    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == "alembic_version_locations":
            if not all(_is_empty_collection_return(s) for s in node.body):
                violations.append(f"{rel_file}:{node.lineno}: alembic_version_locations() must return empty []; registering branches into core alembic_version is forbidden")
        if isinstance(node, ast.Call):
            violations.extend(
                _check_migration_call_node(
                    node, rel_file, core_tables, is_migration_context=is_migration_context, is_composite=is_composite
                )
            )
        if not is_composite:
            violations.extend(
                err for val in _iter_version_table_bindings(node) if (err := _validate_version_table_expr(val, rel_file, getattr(node, "lineno", 1)))
            )

    if unguarded := _find_unguarded_concurrently_lines(tree, migration_context=is_migration_context):
        violations.append(f"{rel_file}:{unguarded[0]}: CONCURRENTLY DDL at line(s) {', '.join(map(str, unguarded))} must run inside 'with op.get_context().autocommit_block():'")
    return violations


def _env_sets_version_table(tree: ast.AST, call_node: ast.Call) -> bool:
    for kw in call_node.keywords:
        if kw.arg == "version_table":
            return not (isinstance(kw.value, ast.Constant) and kw.value.value is None)
    if not any(kw.arg is None for kw in call_node.keywords):
        return False
    return any(
        not (isinstance(v, ast.Constant) and v.value is None)
        for n in ast.walk(tree)
        for v in _iter_version_table_bindings(n, include_name=False)
    )


def _check_alembic_ini(ini_file: Path, repo_root: Path) -> list[str]:
    parser = configparser.ConfigParser()
    try:
        parser.read(ini_file, encoding="utf-8")
    except configparser.Error:
        return []
    return [
        f"{ini_file.relative_to(repo_root)}: alembic.ini version_table='{vt}' must start with 'alembic_version_ext_'"
        for section in parser.sections()
        if parser.has_option(section, "version_table")
        and not (vt := parser.get(section, "version_table").strip()).startswith("alembic_version_ext_")
    ]


def check_migration_hygiene(repo_root: Path) -> list[str]:
    """Verify relational extension migration hygiene rules under extensions/*/."""
    extensions_root = repo_root / "extensions"
    if not extensions_root.is_dir():
        return []
    core_tables = discover_core_tables(repo_root)
    violations: list[str] = []

    for pkg_dir in _pkg_dirs(extensions_root):
        violations.extend(_check_external_symlinks(pkg_dir, repo_root, pkg_dir.name))
        is_composite = pkg_dir.name == COMPOSITE_PKG_DIR
        revisions_by_dir: dict[Path, list[tuple[Path, str, list[str]]]] = {}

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
                    tree, source_text.splitlines(), path, rel_file, core_tables, pkg_dir.name,
                    revision_entries_by_dir=None if is_composite else revisions_by_dir,
                )
            )
            if not is_composite and path.name == "env.py":
                violations.extend(
                    f"{rel_file}:{node.lineno}: custom Alembic env.py "
                    "context.configure() must explicitly set version_table='alembic_version_ext_<pkg>'"
                    for node in ast.walk(tree)
                    if isinstance(node, ast.Call)
                    and isinstance(node.func, ast.Attribute)
                    and node.func.attr == "configure"
                    and isinstance(node.func.value, ast.Name)
                    and node.func.value.id == "context"
                    and not _env_sets_version_table(tree, node)
                )

        if not is_composite and revisions_by_dir:
            violations.extend(_validate_alembic_revision_graphs(revisions_by_dir, repo_root))
    return violations


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parent.parent, help="Repository root directory")
    parser.add_argument("--cross-import", action="store_true", help="Run cross-extension Python and frontend import guard")
    parser.add_argument("--migration-hygiene", action="store_true", help="Run migration hygiene checks")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    repo_root = args.root.resolve()
    run_both = not (args.cross_import or args.migration_hygiene)
    failures: list[str] = []

    if args.cross_import or run_both:
        if cross := check_cross_extension_imports(repo_root):
            failures.extend(cross)
        else:
            print("[PASS] Cross-extension import guard: zero cross-extension imports found.")

    if args.migration_hygiene or run_both:
        if mig := check_migration_hygiene(repo_root):
            failures.extend(mig)
        else:
            print("[PASS] Migration hygiene gate: zero core FKs or core alembic_version registrations.")

    for item in failures:
        sys.stderr.write(f"[FAIL] {item}\n")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
