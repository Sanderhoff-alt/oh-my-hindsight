"""Behavioral tests for scripts/sync-latest-stable.sh and scripts/sync_latest_stable.py."""

from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SYNC_SCRIPT = REPO_ROOT / "scripts" / "sync-latest-stable.sh"
ENV_GIT = {
    "GIT_AUTHOR_NAME": "Test Bot",
    "GIT_AUTHOR_EMAIL": "test@example.com",
    "GIT_COMMITTER_NAME": "Test Bot",
    "GIT_COMMITTER_EMAIL": "test@example.com",
}


def run_cmd(args: list[str], cwd: Path | None = None, check: bool = True) -> subprocess.CompletedProcess[str]:
    env = {k: v for k, v in os.environ.items() if k not in {"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"}}
    env.update(ENV_GIT)
    return subprocess.run(args, cwd=cwd, env=env, text=True, capture_output=True, check=check)


class UpstreamSyncAndPatchDriftTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.bare = self.root / "upstream-remote.git"
        self.author_repo = self.root / "author"
        self.submodule_repo = self.root / "upstream-local"
        self.patch_dir = self.root / "patches"
        self.patch_dir.mkdir(parents=True)

        run_cmd(["git", "init", "--bare", str(self.bare)])
        run_cmd(["git", "clone", str(self.bare), str(self.author_repo)])

        target_file = self.author_repo / "hindsight-control-plane" / "src" / "seam.ts"
        target_file.parent.mkdir(parents=True, exist_ok=True)
        target_file.write_text("export const a = 1;\nexport const b = 2;\n", encoding="utf-8")
        self._commit_and_tag("v1.2.0 base", "v1.2.0")

        target_file.write_text("export const a = 1;\nexport const patched = true;\nexport const b = 2;\n", encoding="utf-8")
        diff = run_cmd(["git", "diff", "--relative=hindsight-control-plane"], cwd=self.author_repo).stdout
        (self.patch_dir / "01-test-seam.patch").write_text(diff, encoding="utf-8")
        run_cmd(["git", "checkout", "--", "hindsight-control-plane/src/seam.ts"], cwd=self.author_repo)

        readme = self.author_repo / "hindsight-control-plane" / "README.md"
        readme.write_text("docs\n", encoding="utf-8")
        self._commit_and_tag("v1.10.0 compatible", "v1.10.0")

        readme.write_text("rc\n", encoding="utf-8")
        run_cmd(["git", "add", "."], cwd=self.author_repo)
        run_cmd(["git", "commit", "-m", "v1.11.0-rc1 prerelease"], cwd=self.author_repo)
        for tag in ("v1.11.0-rc1", "v1.11.0-dev", "integrations/ag2/v9.9.9"):
            run_cmd(["git", "tag", tag], cwd=self.author_repo)

        target_file.write_text("export const a = 999;\nexport const b = 999;\n", encoding="utf-8")
        self._commit_and_tag("v2.0.0 breaking hunk", "v2.0.0")
        run_cmd(["git", "push", "origin", "HEAD:main", "--tags"], cwd=self.author_repo)

        run_cmd(["git", "clone", str(self.bare), str(self.submodule_repo)])
        v120_sha = run_cmd(["git", "rev-parse", "v1.2.0^{commit}"], cwd=self.submodule_repo).stdout.strip()
        run_cmd(["git", "checkout", "--detach", v120_sha], cwd=self.submodule_repo)
        for t in ("v1.10.0", "v1.11.0-rc1", "v1.11.0-dev", "integrations/ag2/v9.9.9", "v2.0.0"):
            run_cmd(["git", "tag", "-d", t], cwd=self.submodule_repo)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _commit_and_tag(self, msg: str, tag: str) -> None:
        run_cmd(["git", "add", "."], cwd=self.author_repo)
        run_cmd(["git", "commit", "-m", msg], cwd=self.author_repo)
        run_cmd(["git", "tag", "-a", tag, "-m", f"release {tag}"], cwd=self.author_repo)

    def _sync(self, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
        return run_cmd(["bash", str(SYNC_SCRIPT), *args], check=check)

    def test_check_filters_prereleases_and_does_not_modify_files(self) -> None:
        run_cmd(["git", "push", "origin", ":refs/tags/v2.0.0"], cwd=self.author_repo)
        before_head = run_cmd(["git", "rev-parse", "HEAD"], cwd=self.submodule_repo).stdout.strip()
        proc = self._sync("--check", "--upstream-dir", str(self.submodule_repo), "--patch-dir", str(self.patch_dir))

        self.assertEqual(before_head, run_cmd(["git", "rev-parse", "HEAD"], cwd=self.submodule_repo).stdout.strip())
        self.assertEqual(run_cmd(["git", "status", "--porcelain"], cwd=self.submodule_repo).stdout.strip(), "")
        for line in ("Current        : v1.2.0", "Latest stable  : v1.10.0", "Status         : update-available"):
            self.assertIn(line, proc.stdout)

    def test_rejects_prerelease_tag_argument(self) -> None:
        proc = self._sync("--check", "--tag", "v1.11.0-rc1", "--upstream-dir", str(self.submodule_repo), check=False)
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("must be an exact stable release tag matching vX.Y.Z", proc.stderr)

    def test_update_compatible_tag_runs_clean_patch_check(self) -> None:
        proc = self._sync("--update", "--tag", "v1.10.0", "--upstream-dir", str(self.submodule_repo), "--patch-dir", str(self.patch_dir))
        self.assertIn("PATCH-DRIFT CHECK: PASSED", proc.stdout)
        self.assertEqual(
            run_cmd(["git", "rev-parse", "HEAD"], cwd=self.submodule_repo).stdout.strip(),
            run_cmd(["git", "rev-parse", "v1.10.0^{commit}"], cwd=self.submodule_repo).stdout.strip(),
        )

    def test_update_drifted_tag_fails_patch_drift_check(self) -> None:
        proc = self._sync("--update", "--tag", "v2.0.0", "--upstream-dir", str(self.submodule_repo), "--patch-dir", str(self.patch_dir), check=False)
        self.assertEqual(proc.returncode, 1)
        self.assertIn("Patch drift detected: 01-test-seam.patch", proc.stderr)

    def test_update_refuses_dirty_upstream_worktree(self) -> None:
        (self.submodule_repo / "hindsight-control-plane" / "dirty.txt").write_text("dirty", encoding="utf-8")
        proc = self._sync("--update", "--tag", "v1.10.0", "--upstream-dir", str(self.submodule_repo), "--patch-dir", str(self.patch_dir), check=False)
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("refusing to update dirty upstream repository", proc.stderr)

    def test_patch_drift_script_checks_ref_without_mutating_head(self) -> None:
        run_cmd(["git", "fetch", "--tags", "origin"], cwd=self.submodule_repo)
        before_head = run_cmd(["git", "rev-parse", "HEAD"], cwd=self.submodule_repo).stdout.strip()

        clean = self._sync("--patch-drift-ref", "v1.10.0", "--upstream-dir", str(self.submodule_repo), "--patch-dir", str(self.patch_dir))
        self.assertIn("PATCH-DRIFT CHECK: PASSED", clean.stdout)

        drifted = self._sync("--patch-drift-ref", "v2.0.0", "--upstream-dir", str(self.submodule_repo), "--patch-dir", str(self.patch_dir), check=False)
        self.assertEqual(drifted.returncode, 1)
        self.assertIn("Patch drift detected: 01-test-seam.patch", drifted.stderr)
        self.assertEqual(before_head, run_cmd(["git", "rev-parse", "HEAD"], cwd=self.submodule_repo).stdout.strip())

    def test_relative_patch_dir_and_inherited_git_env_vars(self) -> None:
        env = {
            **os.environ,
            **ENV_GIT,
            "GIT_DIR": str(self.bare),
            "GIT_WORK_TREE": str(self.author_repo),
            "GIT_INDEX_FILE": str(self.root / "nonexistent-index"),
        }
        sync_proc = subprocess.run(
            ["bash", str(SYNC_SCRIPT), "--check", "--offline", "--tag", "v1.2.0", "--check-patches", "--upstream-dir", "upstream-local", "--patch-dir", "patches"],
            cwd=self.root,
            env=env,
            text=True,
            capture_output=True,
            check=True,
        )
        self.assertIn("Current        : v1.2.0", sync_proc.stdout)
        self.assertIn("PATCH-DRIFT CHECK: PASSED", sync_proc.stdout)

    def test_rejects_uninitialized_subdir_and_invalid_remote(self) -> None:
        empty_subdir = self.author_repo / "uninitialized-submodule"
        empty_subdir.mkdir()
        for flags in (("--check",), ("--patch-drift-ref", "HEAD")):
            with self.subTest(flags=flags):
                proc = self._sync(*flags, "--upstream-dir", str(empty_subdir), check=False)
                self.assertNotEqual(proc.returncode, 0)
                self.assertIn("upstream git repository not found", proc.stderr)

        bad_remote = self._sync("--check", "--remote", "nonexistent", "--upstream-dir", str(self.submodule_repo), check=False)
        self.assertEqual(bad_remote.returncode, 1)
        self.assertIn("Error: git command failed", bad_remote.stderr)
        self.assertNotIn("Traceback", bad_remote.stderr)


if __name__ == "__main__":
    unittest.main()
