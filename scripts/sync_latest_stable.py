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
    env = os.environ.copy()
    for key in GIT_ENV_STRIP:
        env.pop(key, None)
    return env


def _git(
    repo: Path,
    args: list[str],
    *,
    check: bool = True,
    text: bool = True,
) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        env=_clean_env(),
        text=text,
        capture_output=True,
        check=check,
    )


def verify_upstream_repo(upstream_dir: Path) -> Path:
    """Resolve upstream_dir and confirm it is a repository root (not a parent dir)."""
    if not upstream_dir.is_dir():
        raise RuntimeError(f"upstream git repository not found at {upstream_dir}")
    resolved = upstream_dir.resolve()
    top = _git(resolved, ["rev-parse", "--show-toplevel"], check=False)
    if top.returncode != 0 or Path(top.stdout.strip()).resolve() != resolved:
        raise RuntimeError(f"upstream git repository not found at {upstream_dir}")
    return resolved


def parse_stable_tags(raw_lines: str) -> list[tuple[tuple[int, int, int], str, str]]:
    """Parse git tag output, keep exact vX.Y.Z refs, peel ^{}, and sort descending."""
    entries: dict[str, dict[str, object]] = {}
    for raw in raw_lines.splitlines():
        parts = raw.strip().split()
        if len(parts) < 2:
            continue
        sha, ref = parts[0], parts[1]
        match = STABLE_REF_RE.match(ref)
        if not match:
            continue
        tag_name = match.group(1)
        version = (int(match.group(2)), int(match.group(3)), int(match.group(4)))
        is_peeled = bool(match.group(5))
        record = entries.setdefault(
            tag_name, {"version": version, "sha": sha, "peeled": False}
        )
        if is_peeled or not record["peeled"]:
            record["sha"] = sha
            record["peeled"] = is_peeled

    return sorted(
        ((meta["version"], name, str(meta["sha"])) for name, meta in entries.items()),
        key=lambda item: item[0],
        reverse=True,
    )


def resolve_local_tag(upstream_dir: Path, commit: str) -> str:
    res = _git(upstream_dir, ["tag", "--points-at", commit], check=False)
    if res.returncode != 0:
        return "<untagged>"
    matches: list[tuple[tuple[int, int, int], str]] = []
    for line in res.stdout.splitlines():
        tag = line.strip()
        if STABLE_TAG_INPUT_RE.match(tag):
            ver = tuple(int(p) for p in tag[1:].split("."))
            matches.append((ver, tag))
    if not matches:
        return "<untagged>"
    matches.sort(reverse=True)
    return matches[0][1]


def check_patch_drift(upstream_dir: Path, patch_dir: Path, ref: str = "HEAD") -> int:
    """Extract hindsight-control-plane at `ref` via git archive and test patches."""
    if not ref or ref.startswith("-"):
        sys.stderr.write(f"Error: invalid git ref '{ref}'\n")
        return 2

    resolved_res = _git(upstream_dir, ["rev-parse", "--verify", f"{ref}^{{commit}}"], check=False)
    if resolved_res.returncode != 0:
        sys.stderr.write(
            f"Error: unable to resolve commit for ref '{ref}' in {upstream_dir}\n"
        )
        return 1
    resolved_commit = resolved_res.stdout.strip()

    patches = (
        sorted(p.resolve() for p in patch_dir.iterdir() if p.is_file() and p.suffix == ".patch")
        if patch_dir.is_dir()
        else []
    )

    print("======================================================================")
    print("          oh-my-hindsight Control-Plane Patch-Drift Check")
    print("======================================================================")
    print(f"Upstream dir : {upstream_dir}")
    print(f"Target ref   : {ref} ({resolved_commit})")
    print(f"Patch dir    : {patch_dir}")

    if not patches:
        print(f"[INFO] No patch files found under {patch_dir}; patch-drift check skipped.")
        return 0

    archive = subprocess.run(
        ["git", "-C", str(upstream_dir), "archive", "--format=tar", resolved_commit, "hindsight-control-plane"],
        env=_clean_env(),
        capture_output=True,
        check=False,
    )
    if archive.returncode != 0:
        sys.stderr.write(
            f"[FAIL] Missing 'hindsight-control-plane' tree at ref {ref} ({resolved_commit})\n"
        )
        return 1

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        tar_kwargs = {"filter": "data"} if hasattr(tarfile, "data_filter") else {}
        with tarfile.open(fileobj=io.BytesIO(archive.stdout), mode="r:") as tf:
            tf.extractall(path=tmp_path, **tar_kwargs)

        cp_work = tmp_path / "hindsight-control-plane"
        if not cp_work.is_dir():
            sys.stderr.write(
                f"[FAIL] Extracted control-plane directory missing at {cp_work}\n"
            )
            return 1

        failures = 0
        env = _clean_env()
        for patch_file in patches:
            chk = subprocess.run(
                ["git", "apply", "--check", str(patch_file)],
                cwd=cp_work,
                env=env,
                text=True,
                capture_output=True,
                check=False,
            )
            if chk.returncode == 0:
                app = subprocess.run(
                    ["git", "apply", str(patch_file)],
                    cwd=cp_work,
                    env=env,
                    text=True,
                    capture_output=True,
                    check=False,
                )
            else:
                app = chk

            if chk.returncode == 0 and app.returncode == 0:
                print(f"[PASS] Patch applies cleanly: {patch_file.name}")
            else:
                sys.stderr.write(f"[FAIL] Patch drift detected: {patch_file.name}\n")
                err_text = (app.stderr or app.stdout or "").strip()
                if err_text:
                    for line in err_text.splitlines():
                        sys.stderr.write(f"       {line}\n")
                failures += 1

    print("======================================================================")
    if failures == 0:
        print(
            f">>> PATCH-DRIFT CHECK: PASSED ({len(patches)} patch(es) clean against {ref}) <<<"
        )
        return 0

    sys.stderr.write(
        f">>> PATCH-DRIFT CHECK: FAILED ({failures}/{len(patches)} patch(es) drifted against {ref}) <<<\n"
    )
    return 1


def build_parser(repo_root: Path) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="scripts/sync-latest-stable.sh",
        description="Sync upstream/hindsight across stable vX.Y.Z tags and verify patch drift.",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--check", "-n", "--dry-run",
        dest="mode",
        action="store_const",
        const="check",
        help="Report current vs latest stable vX.Y.Z tag without modifying files (default)",
    )
    mode.add_argument(
        "--update", "-u",
        dest="mode",
        action="store_const",
        const="update",
        help="Update upstream/hindsight checkout to the target stable tag and verify patches",
    )
    mode.add_argument(
        "--patch-drift-ref",
        metavar="GIT_REF",
        help="Run patch-drift check directly against a specific git ref without updating",
    )
    parser.set_defaults(mode="check")
    parser.add_argument("--tag", help="Target a specific exact vX.Y.Z release tag")
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Use local tags in upstream/hindsight without querying remote",
    )
    parser.add_argument(
        "--check-patches",
        action="store_true",
        help="Also run patch-drift check in --check mode",
    )
    parser.add_argument(
        "--skip-patch-check",
        action="store_true",
        help="Skip automatic patch-drift check after --update",
    )
    parser.add_argument(
        "--upstream-dir",
        type=Path,
        default=repo_root / "upstream" / "hindsight",
        help="Path to upstream/hindsight repository",
    )
    parser.add_argument(
        "--patch-dir",
        type=Path,
        default=repo_root / "control-plane" / "patches",
        help="Path to control-plane/patches directory",
    )
    parser.add_argument(
        "--remote",
        default="origin",
        help="Git remote name inside upstream/hindsight (default: origin)",
    )
    return parser


def _run_sync(args: argparse.Namespace, upstream_dir: Path, patch_dir: Path) -> int:
    current_commit = _git(upstream_dir, ["rev-parse", "HEAD"]).stdout.strip()
    if args.offline:
        raw_tags = _git(
            upstream_dir,
            [
                "for-each-ref",
                "--format=%(if)%(*objectname)%(then)%(*objectname)%(else)%(objectname)%(end)\t%(refname)",
                "refs/tags",
            ],
        ).stdout
    else:
        raw_tags = _git(
            upstream_dir, ["ls-remote", "--tags", args.remote, "refs/tags/v*"]
        ).stdout

    stable_tags = parse_stable_tags(raw_tags)
    if not stable_tags:
        sys.stderr.write("Error: no stable release tags matching vX.Y.Z were found\n")
        return 1

    tag_map = {name: sha for _, name, sha in stable_tags}
    latest_tag = stable_tags[0][1]

    if args.tag:
        if args.tag not in tag_map:
            sys.stderr.write(f"Error: requested stable tag '{args.tag}' not found\n")
            return 1
        target_tag = args.tag
        target_commit = tag_map[args.tag]
    else:
        target_tag = latest_tag
        target_commit = stable_tags[0][2]

    current_matches = [name for _, name, sha in stable_tags if sha == current_commit]
    current_tag = current_matches[0] if current_matches else resolve_local_tag(upstream_dir, current_commit)
    status = "up-to-date" if current_commit == target_commit else "update-available"
    mode_label = f"{args.mode} (offline)" if args.offline else args.mode

    print(f"Upstream dir   : {upstream_dir}")
    print(f"Mode           : {mode_label}")
    print(f"Current        : {current_tag} ({current_commit})")
    print(f"Target stable  : {target_tag} ({target_commit})")
    print(f"Latest stable  : {latest_tag}")
    print(f"Status         : {status}")

    if args.mode == "check":
        if args.check_patches:
            has_local = _git(
                upstream_dir, ["rev-parse", "--verify", f"{target_commit}^{{commit}}"], check=False
            ).returncode == 0
            ref_to_check = target_commit if has_local else "HEAD"
            if not has_local:
                print(
                    f"Note: target commit {target_commit} is not fetched locally; checking patches against pinned HEAD."
                )
            rc = check_patch_drift(upstream_dir, patch_dir, ref_to_check)
            if rc != 0:
                return rc
        if status == "update-available":
            print(
                f"Hint: run scripts/sync-latest-stable.sh --update --tag {target_tag} to update upstream/hindsight."
            )
        return 0

    # Update mode
    if _git(upstream_dir, ["status", "--porcelain"]).stdout.strip():
        sys.stderr.write(
            f"Error: refusing to update dirty upstream repository at {upstream_dir}\n"
        )
        return 1

    if not args.offline:
        print(f"[sync] Fetching tags from {args.remote}...")
        _git(upstream_dir, ["fetch", "--tags", "--quiet", args.remote])

    if current_commit != target_commit:
        print(f"[sync] Checking out {target_tag} ({target_commit})...")
        _git(upstream_dir, ["checkout", "--detach", "--quiet", target_commit])
    else:
        print(f"[sync] Already at target stable commit {target_commit}.")

    if not args.skip_patch_check:
        return check_patch_drift(upstream_dir, patch_dir, target_commit)
    return 0


def main(argv: list[str] | None = None) -> int:
    repo_root = Path(__file__).resolve().parent.parent
    args = build_parser(repo_root).parse_args(argv)

    if args.tag and not STABLE_TAG_INPUT_RE.match(args.tag):
        sys.stderr.write(
            f"Error: --tag must be an exact stable release tag matching vX.Y.Z (got '{args.tag}')\n"
        )
        return 2

    try:
        upstream_dir = verify_upstream_repo(args.upstream_dir)
    except RuntimeError as exc:
        sys.stderr.write(f"Error: {exc}\n")
        return 1

    patch_dir = args.patch_dir.resolve() if args.patch_dir.exists() else args.patch_dir

    try:
        if args.patch_drift_ref is not None:
            return check_patch_drift(upstream_dir, patch_dir, args.patch_drift_ref)
        return _run_sync(args, upstream_dir, patch_dir)
    except subprocess.CalledProcessError as exc:
        detail = (exc.stderr or exc.stdout or "").strip()
        cmd = " ".join(exc.cmd) if isinstance(exc.cmd, list) else str(exc.cmd)
        msg = f"Error: git command failed ({cmd})"
        if detail:
            msg = f"{msg}: {detail}"
        sys.stderr.write(f"{msg}\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
