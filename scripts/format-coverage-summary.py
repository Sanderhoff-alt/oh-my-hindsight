#!/usr/bin/env python3
"""Render Markdown coverage tables from pytest-cov or Vitest coverage-summary JSON."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path


def _fmt_pct(value: object) -> str:
    """Format a numeric coverage percentage or pass through non-numeric values like 'Unknown'."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return f"{value:.2f}%"
    return str(value)


def render_backend_row(coverage_json: Path, package_name: str) -> str:
    data = json.loads(coverage_json.read_text(encoding="utf-8"))["totals"]
    pct = float(data.get("percent_covered", 0.0))
    covered = int(data.get("covered_lines", 0))
    total = int(data.get("num_statements", 0))
    return f"| `{package_name}` | {covered}/{total} | **{pct:.2f}%** |"


def render_frontend_table(coverage_json: Path, cp_root: Path) -> str:
    summary = json.loads(coverage_json.read_text(encoding="utf-8"))
    prefix = os.path.realpath(cp_root) + os.sep
    total = summary["total"]

    lines = [
        "| Target | Lines | Statements | Functions | Branches |",
        "| --- | ---: | ---: | ---: | ---: |",
        (
            f"| **Total (OMH sources)** | **{_fmt_pct(total['lines']['pct'])}** "
            f"({total['lines']['covered']}/{total['lines']['total']}) "
            f"| {_fmt_pct(total['statements']['pct'])} "
            f"| {_fmt_pct(total['functions']['pct'])} "
            f"| {_fmt_pct(total['branches']['pct'])} |"
        ),
    ]
    for path in sorted(k for k in summary if k != "total"):
        entry = summary[path]
        real_path = os.path.realpath(path)
        rel = real_path[len(prefix):] if real_path.startswith(prefix) else path
        lines.append(
            f"| `{rel}` | {_fmt_pct(entry['lines']['pct'])} "
            f"({entry['lines']['covered']}/{entry['lines']['total']}) "
            f"| {_fmt_pct(entry['statements']['pct'])} "
            f"| {_fmt_pct(entry['functions']['pct'])} "
            f"| {_fmt_pct(entry['branches']['pct'])} |"
        )
    return "\n".join(lines)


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
    if args.mode == "backend-row":
        print(render_backend_row(args.json, args.package))
    elif args.mode == "frontend-table":
        print(render_frontend_table(args.json, args.cp_root))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
