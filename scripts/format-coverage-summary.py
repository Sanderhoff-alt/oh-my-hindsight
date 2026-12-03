#!/usr/bin/env python3
"""Render Markdown coverage tables from pytest-cov or Vitest coverage-summary JSON."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path


def _fmt_pct(value: object) -> str:
    return f"{value:.2f}%" if isinstance(value, (int, float)) and not isinstance(value, bool) else str(value)


def render_backend_row(coverage_json: Path, package_name: str) -> str:
    data = json.loads(coverage_json.read_text(encoding="utf-8"))["totals"]
    return f"| `{package_name}` | {int(data.get('covered_lines', 0))}/{int(data.get('num_statements', 0))} | **{float(data.get('percent_covered', 0.0)):.2f}%** |"


def _fmt_fe_row(label: str, entry: dict, *, bold: bool = False) -> str:
    lines_pct = f"**{_fmt_pct(entry['lines']['pct'])}**" if bold else _fmt_pct(entry["lines"]["pct"])
    return (
        f"| {label} | {lines_pct} ({entry['lines']['covered']}/{entry['lines']['total']}) "
        f"| {_fmt_pct(entry['statements']['pct'])} | {_fmt_pct(entry['functions']['pct'])} | {_fmt_pct(entry['branches']['pct'])} |"
    )


def render_frontend_table(coverage_json: Path, cp_root: Path) -> str:
    summary = json.loads(coverage_json.read_text(encoding="utf-8"))
    prefix = os.path.realpath(cp_root) + os.sep
    rows = [
        "| Target | Lines | Statements | Functions | Branches |",
        "| --- | ---: | ---: | ---: | ---: |",
        _fmt_fe_row("**Total (OMH sources)**", summary["total"], bold=True),
    ]
    for path in sorted(k for k in summary if k != "total"):
        real = os.path.realpath(path)
        rel = real[len(prefix) :] if real.startswith(prefix) else path
        rows.append(_fmt_fe_row(f"`{rel}`", summary[path]))
    return "\n".join(rows)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="mode", required=True)
    p_be = sub.add_parser("backend-row")
    p_be.add_argument("--json", type=Path, required=True)
    p_be.add_argument("--package", required=True)
    p_fe = sub.add_parser("frontend-table")
    p_fe.add_argument("--json", type=Path, required=True)
    p_fe.add_argument("--cp-root", type=Path, required=True)

    args = parser.parse_args(argv)
    print(render_backend_row(args.json, args.package) if args.mode == "backend-row" else render_frontend_table(args.json, args.cp_root))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
