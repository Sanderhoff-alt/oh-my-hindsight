#!/usr/bin/env python3
"""Sync upstream/hindsight across stable vX.Y.Z releases and verify patch drift."""

from __future__ import annotations

import argparse
import io
import os
import re
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

STABLE_TAG_INPUT_RE = re.compile(r"^v\d+\.\d+\.\d+$")
STABLE_REF_RE = re.compile(r"^refs/tags/(v(\d+)\.(\d+)\.(\d+))(\^\{\})?$")
GIT_ENV_STRIP = ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE")


def _clean_env() -> dict[str, str]:
    return {k: v for k, v in os.environ.items() if k not in GIT_ENV_STRIP}


def _git(repo: Path, args: list[str], *, check: bool = True, text: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(["git", "-C", str(repo), *args], env=_clean_env(), text=text, capture_output=True, check=check)


def verify_upstream_repo(upstream_dir: Path) -> Path:
    """Resolve upstream_dir and confirm it is a repository root (not a parent dir)."""
    if upstream_dir.is_dir():
        resolved = upstream_dir.resolve()
        top = _git(resolved, ["rev-parse", "--show-toplevel"], check=False)
        if top.returncode == 0 and Path(top.stdout.strip()).resolve() == resolved:
            return resolved
    raise RuntimeError(f"upstream git repository not found at {upstream_dir}")


def parse_stable_tags(raw_lines: str) -> list[tuple[tuple[int, int, int], str, str]]:
    """Parse git tag output, keep exact vX.Y.Z refs, peel ^{}, and sort descending."""
    entries: dict[str, tuple[tuple[int, int, int], str, bool]] = {}
    for raw in raw_lines.splitlines():
        parts = raw.strip().split()
        if len(parts) >= 2 and (m := STABLE_REF_RE.match(parts[1])):
            tag, ver, peeled = m.group(1), (int(m.group(2)), int(m.group(3)), int(m.group(4))), bool(m.group(5))
            if (prev := entries.get(tag)) is None or peeled or not prev[2]:
                entries[tag] = (ver, parts[0], peeled)
    return sorted(((ver, name, sha) for name, (ver, sha, _) in entries.items()), key=lambda x: x[0], reverse=True)


def resolve_local_tag(upstream_dir: Path, commit: str) -> str:
    res = _git(upstream_dir, ["tag", "--points-at", commit], check=False)
    if res.returncode != 0:
        return "<untagged>"
    matches = sorted(
        ((tuple(int(p) for p in t[1:].split(".")), t) for line in res.stdout.splitlines() if STABLE_TAG_INPUT_RE.match(t := line.strip())),
        reverse=True,
    )
    return matches[0][1] if matches else "<untagged>"


def check_patch_drift(upstream_dir: Path, patch_dir: Path, ref: str = "HEAD") -> int:
    """Extract hindsight-control-plane at `ref` via git archive and test patches."""
    if not ref or ref.startswith("-"):
        sys.stderr.write(f"Error: invalid git ref '{ref}'\n")
        return 2
    resolved_res = _git(upstream_dir, ["rev-parse", "--verify", f"{ref}^{{commit}}"], check=False)
    if resolved_res.returncode != 0:
        sys.stderr.write(f"Error: unable to resolve commit for ref '{ref}' in {upstream_dir}\n")
        return 1
    resolved_commit = resolved_res.stdout.strip()
    patches = sorted(p.resolve() for p in patch_dir.glob("*.patch") if p.is_file()) if patch_dir.is_dir() else []

    banner = "=" * 70
    print(f"{banner}\n          oh-my-hindsight Control-Plane Patch-Drift Check\n{banner}")
    print(f"Upstream dir : {upstream_dir}\nTarget ref   : {ref} ({resolved_commit})\nPatch dir    : {patch_dir}")
    if not patches:
        print(f"[INFO] No patch files found under {patch_dir}; patch-drift check skipped.")
        return 0

    archive = _git(upstream_dir, ["archive", "--format=tar", resolved_commit, "hindsight-control-plane"], check=False, text=False)
    if archive.returncode != 0:
        sys.stderr.write(f"[FAIL] Missing 'hindsight-control-plane' tree at ref {ref} ({resolved_commit})\n")
        return 1

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        with tarfile.open(fileobj=io.BytesIO(archive.stdout), mode="r:") as tf:
            if hasattr(tarfile, "data_filter"):
                tf.extractall(path=tmp_path, filter="data")
            else:
                tf.extractall(path=tmp_path)
        cp_work = tmp_path / "hindsight-control-plane"
        if not cp_work.is_dir():
            sys.stderr.write(f"[FAIL] Extracted control-plane directory missing at {cp_work}\n")
            return 1

        failures, env = 0, _clean_env()
        for patch_file in patches:
            res = subprocess.run(["git", "apply", "--check", str(patch_file)], cwd=cp_work, env=env, text=True, capture_output=True)
            if res.returncode == 0:
                res = subprocess.run(["git", "apply", str(patch_file)], cwd=cp_work, env=env, text=True, capture_output=True)
            if res.returncode == 0:
                print(f"[PASS] Patch applies cleanly: {patch_file.name}")
            else:
                sys.stderr.write(f"[FAIL] Patch drift detected: {patch_file.name}\n")
                for line in (res.stderr or res.stdout or "").strip().splitlines():
                    sys.stderr.write(f"       {line}\n")
                failures += 1

    print(banner)
    if failures == 0:
        print(f">>> PATCH-DRIFT CHECK: PASSED ({len(patches)} patch(es) clean against {ref}) <<<")
        return 0
    sys.stderr.write(f">>> PATCH-DRIFT CHECK: FAILED ({failures}/{len(patches)} patch(es) drifted against {ref}) <<<\n")
    return 1


def build_parser(repo_root: Path) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="scripts/sync-latest-stable.sh", description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check", "-n", "--dry-run", dest="mode", action="store_const", const="check")
    mode.add_argument("--update", "-u", dest="mode", action="store_const", const="update")
    mode.add_argument("--patch-drift-ref", metavar="GIT_REF")
    parser.set_defaults(mode="check")
    for flag in ("--offline", "--check-patches", "--skip-patch-check"):
        parser.add_argument(flag, action="store_true")
    parser.add_argument("--tag")
    parser.add_argument("--upstream-dir", type=Path, default=repo_root / "upstream" / "hindsight")
    parser.add_argument("--patch-dir", type=Path, default=repo_root / "control-plane" / "patches")
    parser.add_argument("--remote", default="origin")
    return parser


def _run_sync(args: argparse.Namespace, upstream_dir: Path, patch_dir: Path) -> int:
    current_commit = _git(upstream_dir, ["rev-parse", "HEAD"]).stdout.strip()
    tag_cmd = (
        ["for-each-ref", "--format=%(if)%(*objectname)%(then)%(*objectname)%(else)%(objectname)%(end)\t%(refname)", "refs/tags"]
        if args.offline
        else ["ls-remote", "--tags", args.remote, "refs/tags/v*"]
    )
    if not (stable_tags := parse_stable_tags(_git(upstream_dir, tag_cmd).stdout)):
        sys.stderr.write("Error: no stable release tags matching vX.Y.Z were found\n")
        return 1

    tag_map = {name: sha for _, name, sha in stable_tags}
    latest_tag = stable_tags[0][1]
    if args.tag and args.tag not in tag_map:
        sys.stderr.write(f"Error: requested stable tag '{args.tag}' not found\n")
        return 1
    target_tag = args.tag or latest_tag
    target_commit = tag_map[target_tag]
    current_tag = next((name for _, name, sha in stable_tags if sha == current_commit), resolve_local_tag(upstream_dir, current_commit))
    status = "up-to-date" if current_commit == target_commit else "update-available"

    print(
        f"Upstream dir   : {upstream_dir}\nMode           : {f'{args.mode} (offline)' if args.offline else args.mode}\n"
        f"Current        : {current_tag} ({current_commit})\nTarget stable  : {target_tag} ({target_commit})\n"
        f"Latest stable  : {latest_tag}\nStatus         : {status}"
    )

    if args.mode == "check":
        if args.check_patches:
            has_local = _git(upstream_dir, ["rev-parse", "--verify", f"{target_commit}^{{commit}}"], check=False).returncode == 0
            if not has_local:
                print(f"Note: target commit {target_commit} is not fetched locally; checking patches against pinned HEAD.")
            if (rc := check_patch_drift(upstream_dir, patch_dir, target_commit if has_local else "HEAD")) != 0:
                return rc
        if status == "update-available":
            print(f"Hint: run scripts/sync-latest-stable.sh --update --tag {target_tag} to update upstream/hindsight.")
        return 0

    if _git(upstream_dir, ["status", "--porcelain"]).stdout.strip():
        sys.stderr.write(f"Error: refusing to update dirty upstream repository at {upstream_dir}\n")
        return 1
    if not args.offline:
        print(f"[sync] Fetching tags from {args.remote}...")
        _git(upstream_dir, ["fetch", "--tags", "--quiet", args.remote])
    if current_commit != target_commit:
        print(f"[sync] Checking out {target_tag} ({target_commit})...")
        _git(upstream_dir, ["checkout", "--detach", "--quiet", target_commit])
    else:
        print(f"[sync] Already at target stable commit {target_commit}.")
    return 0 if args.skip_patch_check else check_patch_drift(upstream_dir, patch_dir, target_commit)


def main(argv: list[str] | None = None) -> int:
    args = build_parser(Path(__file__).resolve().parent.parent).parse_args(argv)
    if args.tag and not STABLE_TAG_INPUT_RE.match(args.tag):
        sys.stderr.write(f"Error: --tag must be an exact stable release tag matching vX.Y.Z (got '{args.tag}')\n")
        return 2
    try:
        upstream_dir = verify_upstream_repo(args.upstream_dir)
    except RuntimeError as exc:
        sys.stderr.write(f"Error: {exc}\n")
        return 1
    patch_dir = args.patch_dir.resolve() if args.patch_dir.exists() else args.patch_dir
    try:
        return check_patch_drift(upstream_dir, patch_dir, args.patch_drift_ref) if args.patch_drift_ref is not None else _run_sync(args, upstream_dir, patch_dir)
    except subprocess.CalledProcessError as exc:
        detail = (exc.stderr or exc.stdout or "").strip()
        cmd = " ".join(exc.cmd) if isinstance(exc.cmd, list) else str(exc.cmd)
        sys.stderr.write(f"Error: git command failed ({cmd}){f': {detail}' if detail else ''}\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
