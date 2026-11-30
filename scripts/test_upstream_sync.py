"""Behavioral tests for scripts/sync-latest-stable.sh and scripts/sync_latest_stable.py."""

from __future__ import annotations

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


def run_cmd(
    args: list[str], cwd: Path | None = None, check: bool = True
) -> subprocess.CompletedProcess[str]:
    import os

    env = os.environ.copy()
    env.update(ENV_GIT)
    for k in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"):
        env.pop(k, None)
    return subprocess.run(
        args,
        cwd=cwd,
        env=env,
        text=True,
        capture_output=True,
        check=check,
    )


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
        run_cmd(["git", "add", "."], cwd=self.author_repo)
        run_cmd(["git", "commit", "-m", "v1.2.0 base"], cwd=self.author_repo)
        run_cmd(["git", "tag", "-a", "v1.2.0", "-m", "release v1.2.0"], cwd=self.author_repo)

        # Build a clean patch against v1.2.0 base
        target_file.write_text(
            "export const a = 1;\nexport const patched = true;\nexport const b = 2;\n",
            encoding="utf-8",
        )
        diff = run_cmd(
            ["git", "diff", "--relative=hindsight-control-plane"],
            cwd=self.author_repo,
        ).stdout
        (self.patch_dir / "01-test-seam.patch").write_text(diff, encoding="utf-8")
        run_cmd(["git", "checkout", "--", "hindsight-control-plane/src/seam.ts"], cwd=self.author_repo)

        # v1.10.0 (compatible non-conflicting change, tests numeric semver sorting > v1.2.0)
        readme = self.author_repo / "hindsight-control-plane" / "README.md"
        readme.write_text("docs\n", encoding="utf-8")
        run_cmd(["git", "add", "."], cwd=self.author_repo)
        run_cmd(["git", "commit", "-m", "v1.10.0 compatible"], cwd=self.author_repo)
        run_cmd(["git", "tag", "-a", "v1.10.0", "-m", "release v1.10.0"], cwd=self.author_repo)

        # Pre-release, dev, and subpackage tags pointing higher numerically: must be ignored
        readme.write_text("rc\n", encoding="utf-8")
        run_cmd(["git", "add", "."], cwd=self.author_repo)
        run_cmd(["git", "commit", "-m", "v1.11.0-rc1 prerelease"], cwd=self.author_repo)
        run_cmd(["git", "tag", "v1.11.0-rc1"], cwd=self.author_repo)
        run_cmd(["git", "tag", "v1.11.0-dev"], cwd=self.author_repo)
        run_cmd(["git", "tag", "integrations/ag2/v9.9.9"], cwd=self.author_repo)

        # Drifted release v2.0.0 modifying the patched hunk directly
        target_file.write_text("export const a = 999;\nexport const b = 999;\n", encoding="utf-8")
        run_cmd(["git", "add", "."], cwd=self.author_repo)
        run_cmd(["git", "commit", "-m", "v2.0.0 breaking hunk"], cwd=self.author_repo)
        run_cmd(["git", "tag", "-a", "v2.0.0", "-m", "release v2.0.0"], cwd=self.author_repo)

        run_cmd(["git", "push", "origin", "HEAD:main", "--tags"], cwd=self.author_repo)

        # Local checkout pinned at v1.2.0 (simulating upstream/hindsight submodule)
        run_cmd(["git", "clone", str(self.bare), str(self.submodule_repo)])
        v120_sha = run_cmd(
            ["git", "rev-parse", "v1.2.0^{commit}"], cwd=self.submodule_repo
        ).stdout.strip()
        run_cmd(["git", "checkout", "--detach", v120_sha], cwd=self.submodule_repo)
        # Drop newer local tags in local clone to mirror a real outdated submodule checkout
        for t in ("v1.10.0", "v1.11.0-rc1", "v1.11.0-dev", "v2.0.0", "integrations/ag2/v9.9.9"):
            run_cmd(["git", "tag", "-d", t], cwd=self.submodule_repo)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_check_filters_prereleases_and_does_not_modify_files(self) -> None:
        # Remove v2.0.0 from remote so latest stable is v1.10.0 while v1.11.0-rc1 / -dev / integrations/* exist
        run_cmd(["git", "push", "origin", ":refs/tags/v2.0.0"], cwd=self.author_repo)
        before_head = run_cmd(["git", "rev-parse", "HEAD"], cwd=self.submodule_repo).stdout.strip()

        proc = run_cmd(
            [
                "bash",
                str(SYNC_SCRIPT),
                "--check",
                "--upstream-dir",
                str(self.submodule_repo),
                "--patch-dir",
                str(self.patch_dir),
            ]
        )
        after_head = run_cmd(["git", "rev-parse", "HEAD"], cwd=self.submodule_repo).stdout.strip()
        self.assertEqual(before_head, after_head)
        self.assertEqual(
            run_cmd(["git", "status", "--porcelain"], cwd=self.submodule_repo).stdout.strip(),
            "",
        )
        self.assertIn("Current        : v1.2.0", proc.stdout)
        self.assertIn("Latest stable  : v1.10.0", proc.stdout)
        self.assertIn("Status         : update-available", proc.stdout)

    def test_rejects_prerelease_tag_argument(self) -> None:
        proc = run_cmd(
            [
                "bash",
                str(SYNC_SCRIPT),
                "--check",
                "--tag",
                "v1.11.0-rc1",
                "--upstream-dir",
                str(self.submodule_repo),
            ],
            check=False,
        )
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("must be an exact stable release tag matching vX.Y.Z", proc.stderr)

    def test_update_compatible_tag_runs_clean_patch_check(self) -> None:
        proc = run_cmd(
            [
                "bash",
                str(SYNC_SCRIPT),
                "--update",
                "--tag",
                "v1.10.0",
                "--upstream-dir",
                str(self.submodule_repo),
                "--patch-dir",
                str(self.patch_dir),
            ]
        )
        self.assertIn("PATCH-DRIFT CHECK: PASSED", proc.stdout)
        new_head = run_cmd(["git", "rev-parse", "HEAD"], cwd=self.submodule_repo).stdout.strip()
        expected = run_cmd(
            ["git", "rev-parse", "v1.10.0^{commit}"], cwd=self.submodule_repo
        ).stdout.strip()
        self.assertEqual(new_head, expected)

    def test_update_drifted_tag_fails_patch_drift_check(self) -> None:
        proc = run_cmd(
            [
                "bash",
                str(SYNC_SCRIPT),
                "--update",
                "--tag",
                "v2.0.0",
                "--upstream-dir",
                str(self.submodule_repo),
                "--patch-dir",
                str(self.patch_dir),
            ],
            check=False,
        )
        self.assertEqual(proc.returncode, 1)
        self.assertIn("Patch drift detected: 01-test-seam.patch", proc.stderr)

    def test_update_refuses_dirty_upstream_worktree(self) -> None:
        dirty_file = self.submodule_repo / "hindsight-control-plane" / "dirty.txt"
        dirty_file.write_text("dirty", encoding="utf-8")
        proc = run_cmd(
            [
                "bash",
                str(SYNC_SCRIPT),
                "--update",
                "--tag",
                "v1.10.0",
                "--upstream-dir",
                str(self.submodule_repo),
                "--patch-dir",
                str(self.patch_dir),
            ],
            check=False,
        )
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("refusing to update dirty upstream repository", proc.stderr)

    def test_patch_drift_script_checks_ref_without_mutating_head(self) -> None:
        run_cmd(["git", "fetch", "--tags", "origin"], cwd=self.submodule_repo)
        before_head = run_cmd(["git", "rev-parse", "HEAD"], cwd=self.submodule_repo).stdout.strip()

        clean = run_cmd(
            [
                "bash",
                str(SYNC_SCRIPT),
                "--patch-drift-ref",
                "v1.10.0",
                "--upstream-dir",
                str(self.submodule_repo),
                "--patch-dir",
                str(self.patch_dir),
            ]
        )
        self.assertIn("PATCH-DRIFT CHECK: PASSED", clean.stdout)

        drifted = run_cmd(
            [
                "bash",
                str(SYNC_SCRIPT),
                "--patch-drift-ref",
                "v2.0.0",
                "--upstream-dir",
                str(self.submodule_repo),
                "--patch-dir",
                str(self.patch_dir),
            ],
            check=False,
        )
        self.assertEqual(drifted.returncode, 1)
        self.assertIn("Patch drift detected: 01-test-seam.patch", drifted.stderr)

        after_head = run_cmd(["git", "rev-parse", "HEAD"], cwd=self.submodule_repo).stdout.strip()
        self.assertEqual(before_head, after_head)

    def test_relative_patch_dir_and_inherited_git_env_vars(self) -> None:
        import os

        env = os.environ.copy()
        env.update(ENV_GIT)
        # Simulate invocation inside a git hook or nested git call with decoy env vars
        env["GIT_DIR"] = str(self.bare)
        env["GIT_WORK_TREE"] = str(self.author_repo)
        env["GIT_INDEX_FILE"] = str(self.root / "nonexistent-index")

        sync_proc = subprocess.run(
            [
                "bash",
                str(SYNC_SCRIPT),
                "--check",
                "--offline",
                "--tag",
                "v1.2.0",
                "--check-patches",
                "--upstream-dir",
                "upstream-local",
                "--patch-dir",
                "patches",
            ],
            cwd=self.root,
            env=env,
            text=True,
            capture_output=True,
            check=True,
        )
        self.assertIn("Current        : v1.2.0", sync_proc.stdout)
        self.assertIn("PATCH-DRIFT CHECK: PASSED", sync_proc.stdout)

    def test_rejects_uninitialized_subdir_inside_parent_git_repo(self) -> None:
        empty_subdir = self.author_repo / "uninitialized-submodule"
        empty_subdir.mkdir()

        sync_proc = run_cmd(
            ["bash", str(SYNC_SCRIPT), "--check", "--upstream-dir", str(empty_subdir)],
            check=False,
        )
        self.assertNotEqual(sync_proc.returncode, 0)
        self.assertIn("upstream git repository not found", sync_proc.stderr)

        drift_proc = run_cmd(
            [
                "bash",
                str(SYNC_SCRIPT),
                "--patch-drift-ref",
                "HEAD",
                "--upstream-dir",
                str(empty_subdir),
            ],
            check=False,
        )
        self.assertNotEqual(drift_proc.returncode, 0)
        self.assertIn("upstream git repository not found", drift_proc.stderr)

    def test_invalid_remote_exits_cleanly_without_traceback(self) -> None:
        proc = run_cmd(
            [
                "bash",
                str(SYNC_SCRIPT),
                "--check",
                "--remote",
                "nonexistent",
                "--upstream-dir",
                str(self.submodule_repo),
            ],
            check=False,
        )
        self.assertEqual(proc.returncode, 1)
        self.assertIn("Error: git command failed", proc.stderr)
        self.assertNotIn("Traceback", proc.stderr)


if __name__ == "__main__":
    unittest.main()
