"""Behavioral tests for scripts/check_extension_hygiene.py and ci/audit-non-invasive.sh Gate 3."""

from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

from scripts.check_extension_hygiene import (
    check_cross_extension_imports,
    check_migration_hygiene,
    discover_core_tables,
    main as hygiene_main,
)

REPO_ROOT = Path(__file__).resolve().parent.parent


class ExtensionHygieneGateTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _write(self, rel_path: str, content: str) -> Path:
        path = self.root / rel_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        return path

    def test_current_repository_baseline_passes(self) -> None:
        self.assertEqual(check_cross_extension_imports(REPO_ROOT), [])
        self.assertEqual(check_migration_hygiene(REPO_ROOT), [])

    def test_cross_import_allows_shared_composite_and_seams_but_blocks_peer_imports(self) -> None:
        self._write(
            "extensions/billing/src/hindsight_ext_billing/ext.py",
            (
                "# Comment mentioning import hindsight_ext_audit should be ignored\n"
                "from hindsight_ext_composite import ExtensionPackageManifest\n"
                "from hindsight_ext_billing.models import Quota\n"
            ),
        )
        self._write(
            "extensions/audit/src/hindsight_ext_audit/ext.py",
            "from hindsight_ext_composite.migrations import run_extension_migrations\n",
        )
        self._write(
            "extensions/billing/ui/BillingView.tsx",
            (
                '// import { foo } from "@/extensions/audit/AuditView";\n'
                'import { resolveDataplaneHeaders } from "@/extensions/auth";\n'
                'import { Card } from "./Card";\n'
            ),
        )
        self._write(
            "control-plane/overlay/src/extensions/audit/AuditPanel.tsx",
            'import { isExtensionEnabled } from "@/extensions/runtime";\n',
        )
        self.assertEqual(check_cross_extension_imports(self.root), [])

        # Inject forbidden Python & frontend cross-extension imports
        self._write(
            "extensions/billing/src/hindsight_ext_billing/bad.py",
            "from hindsight_ext_audit.client import write_audit_log\n",
        )
        self._write(
            "extensions/billing/ui/BadTab.tsx",
            'import { AuditPanel } from "@/extensions/audit/AuditPanel";\n',
        )
        self._write(
            "control-plane/overlay/src/extensions/audit/BadRel.tsx",
            'import { Card } from "../billing/Card";\n',
        )
        violations = check_cross_extension_imports(self.root)
        self.assertEqual(len(violations), 3)
        joined = "\n".join(violations)
        self.assertIn("hindsight_ext_audit", joined)
        self.assertIn("@/extensions/audit/AuditPanel", joined)
        self.assertIn("../billing/Card", joined)

    def test_relative_parent_import_from_extensions_ui_to_sibling_caught(self) -> None:
        self._write(
            "extensions/audit/ui/Panel.tsx",
            'import { foo } from "../billing/Helper";\n',
        )
        violations = check_cross_extension_imports(self.root)
        self.assertEqual(len(violations), 1)
        self.assertIn("resolves to 'billing'", violations[0])

    def test_migration_hygiene_rejects_core_alembic_locations_and_core_fks(self) -> None:
        # Clean isolated extension
        self._write(
            "extensions/billing/src/hindsight_ext_billing/models.py",
            (
                "from sqlalchemy import Column, ForeignKey, String\n"
                "from sqlalchemy.orm import declarative_base\n"
                "Base = declarative_base()\n"
                "class Ledger(Base):\n"
                "    __tablename__ = 'ext_billing_ledger'\n"
                "    account_id = Column(String, ForeignKey('ext_billing_accounts.id'))\n"
                "    bank_id = Column(String, index=True)\n"
            ),
        )
        self._write(
            "extensions/billing/src/hindsight_ext_billing/ext.py",
            (
                "from hindsight_ext_composite.migrations import run_extension_migrations\n"
                "class BillingExt:\n"
                "    @classmethod\n"
                "    def alembic_version_locations(cls):\n"
                "        return []\n"
                "    async def on_startup(self):\n"
                "        await run_extension_migrations('billing', __file__, version_table='alembic_version_ext_billing')\n"
            ),
        )
        self.assertEqual(check_migration_hygiene(self.root), [])

        # Violation 1: non-empty alembic_version_locations()
        self._write(
            "extensions/billing/src/hindsight_ext_billing/bad_loc.py",
            (
                "class BadExt:\n"
                "    @classmethod\n"
                "    def alembic_version_locations(cls):\n"
                "        return ['alembic']\n"
            ),
        )
        # Violation 2: physical FK to core table 'banks' and 'documents'
        self._write(
            "extensions/billing/src/hindsight_ext_billing/bad_fk.py",
            (
                "from sqlalchemy import Column, ForeignKey, ForeignKeyConstraint, String\n"
                "from alembic import op\n"
                "col = Column(String, ForeignKey('banks.bank_id'))\n"
                "fkc = ForeignKeyConstraint(['doc_id'], ['public.documents.id'])\n"
                "op.create_foreign_key('fk_bad', 'ext_tbl', 'memory_units', ['u'], ['id'])\n"
                "op.execute('ALTER TABLE ext_tbl ADD CONSTRAINT fk FOREIGN KEY (e) REFERENCES entities (id)')\n"
            ),
        )
        # Violation 3: version_table='alembic_version'
        self._write(
            "extensions/billing/src/hindsight_ext_billing/bad_ver.py",
            (
                "from alembic import context\n"
                "context.configure(connection=None, version_table='alembic_version')\n"
            ),
        )
        violations = check_migration_hygiene(self.root)
        self.assertEqual(len(violations), 6)
        joined = "\n".join(violations)
        self.assertIn("alembic_version_locations()", joined)
        self.assertIn("'banks'", joined)
        self.assertIn("'documents'", joined)
        self.assertIn("'memory_units'", joined)
        self.assertIn("'entities'", joined)
        self.assertIn("version_table='alembic_version'", joined)

    def test_custom_env_without_version_table_and_ini_violation(self) -> None:
        self._write(
            "extensions/billing/alembic.ini",
            "[alembic]\nscript_location = migrations\nversion_table = alembic_version\n",
        )
        self._write(
            "extensions/billing/migrations/env.py",
            "from alembic import context\ncontext.configure(connection=None)\n",
        )
        violations = check_migration_hygiene(self.root)
        self.assertEqual(len(violations), 2)
        self.assertEqual(hygiene_main(["--root", str(self.root), "--migration-hygiene"]), 1)

    def test_audit_non_invasive_script_fails_on_cross_extension_import(self) -> None:
        # Mirror minimal clean submodule + extensions dir to test ci/audit-non-invasive.sh Gate 3 end-to-end
        sub = self.root / "upstream" / "hindsight"
        sub.mkdir(parents=True)
        subprocess.run(["git", "init", "-q"], cwd=sub, check=True)
        (sub / "README.md").write_text("ok\n", encoding="utf-8")
        subprocess.run(["git", "add", "."], cwd=sub, check=True)
        subprocess.run(
            [
                "git",
                "-c", "user.name=Test",
                "-c", "user.email=test@example.com",
                "commit", "-q", "-m", "init",
            ],
            cwd=sub,
            check=True,
        )
        self._write(
            "extensions/alpha/src/hindsight_ext_alpha/a.py",
            "from hindsight_ext_beta import secret\n",
        )
        full_env = os.environ.copy()
        full_env["OH_MY_HINDSIGHT_ROOT"] = str(self.root)
        proc = subprocess.run(
            ["bash", str(REPO_ROOT / "ci" / "audit-non-invasive.sh")],
            env=full_env,
            text=True,
            capture_output=True,
            check=False,
        )
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("Gate 3: Cross-Extension Import Guard", proc.stdout)
        self.assertIn("hindsight_ext_beta", proc.stderr)

    def test_semicolonless_ts_imports_shared_stem_subpath_disk_escape_and_symlinks(self) -> None:
        self._write(
            "extensions/billing/ui/Page.tsx",
            (
                'import "./local.css"\n'
                'import "@/extensions/audit/side-effect"\n'
                'import { Card } from "./Card"\n'
                'import { Secret } from "@/extensions/auth/Secret"\n'
                'import { RelSecret } from "../auth/Secret"\n'
                'import { Sibling } from "../../audit/ui/Foo"\n'
                'import { OverlayExt } from "../../../control-plane/overlay/src/extensions/audit/Foo"\n'
            ),
        )
        self._write("extensions/audit/ui/Foo.tsx", "export const Foo = 1;\n")
        self._write(
            "control-plane/overlay/src/extensions/audit/Foo.tsx",
            "export const Foo = 1;\n",
        )
        self._write(
            "extensions/billing/src/hindsight_ext_billing/dyn.py",
            (
                "import importlib\n"
                "m1 = __import__('hindsight_ext_audit')\n"
                "m2 = importlib.import_module(name='hindsight_ext_quota')\n"
            ),
        )
        # External directory symlink inside extensions/billing/src pointing to audit
        symlink_dir = self.root / "extensions" / "billing" / "src" / "linked_audit"
        symlink_dir.symlink_to(self.root / "extensions" / "audit" / "ui")

        violations = check_cross_extension_imports(self.root)
        joined = "\n".join(violations)
        self.assertIn("@/extensions/audit/side-effect", joined)
        self.assertIn("@/extensions/auth/Secret", joined)
        self.assertIn("../auth/Secret", joined)
        self.assertIn("../../audit/ui/Foo", joined)
        self.assertIn("control-plane/overlay/src/extensions/audit/Foo", joined)
        self.assertIn("hindsight_ext_audit", joined)
        self.assertIn("hindsight_ext_quota", joined)
        self.assertIn("external symlink target", joined)

    def test_dynamic_core_tables_fstring_pk_implicit_refs_and_env_comment_bypass(self) -> None:
        core_tables = discover_core_tables(REPO_ROOT)
        for tbl in ("audit_log", "kb_documents", "mental_models", "pinned_reflections"):
            self.assertIn(tbl, core_tables)

        self._write(
            "extensions/billing/src/hindsight_ext_billing/fstr_fk.py",
            (
                "from alembic import op\n"
                "def upgrade(schema):\n"
                "    op.execute(f'ALTER TABLE {schema}ext_t ADD FOREIGN KEY (b) REFERENCES {schema}banks(bank_id)')\n"
                "    op.execute(statement='ALTER TABLE ext_t ADD FOREIGN KEY (u) REFERENCES documents')\n"
            ),
        )
        self._write(
            "extensions/billing/migrations/env.py",
            (
                "from alembic import context\n"
                "# version_table mentioned in comment only\n"
                "context.configure(connection=None)\n"
            ),
        )
        violations = check_migration_hygiene(self.root)
        joined = "\n".join(violations)
        self.assertIn("'banks'", joined)
        self.assertIn("'documents'", joined)
        self.assertIn("context.configure() must explicitly set version_table", joined)

    def test_r2_path_traversal_broken_symlinks_schema_dot_and_dict_literal(self) -> None:
        # 1. @/ path traversal
        self._write(
            "extensions/billing/ui/Traversal.tsx",
            (
                'import { Foo } from "@/extensions/billing/../audit/Foo";\n'
                'import { Bar } from "@/app/../extensions/audit/Bar";\n'
            ),
        )
        # 2. Broken symlink must fail cleanly without FileNotFoundError
        broken = self.root / "extensions" / "billing" / "src" / "broken.py"
        broken.parent.mkdir(parents=True, exist_ok=True)
        broken.symlink_to(self.root / "extensions" / "audit" / "nonexistent.py")

        self.assertEqual(hygiene_main(["--root", str(self.root), "--cross-import"]), 1)
        cross_violations = "\n".join(check_cross_extension_imports(self.root))
        self.assertIn("@/extensions/billing/../audit/Foo", cross_violations)
        self.assertIn("@/app/../extensions/audit/Bar", cross_violations)
        self.assertIn("external symlink target", cross_violations)

        # 3. {schema}.banks f-string & 4. dict-literal version_table in env.py
        self._write(
            "extensions/billing/src/hindsight_ext_billing/schema_dot.py",
            (
                "from alembic import op\n"
                "def upgrade(schema):\n"
                "    op.execute(f'ALTER TABLE ext_t ADD FOREIGN KEY (b) REFERENCES {schema}.banks(bank_id)')\n"
                "    op.execute(f'ALTER TABLE ext_t ADD FOREIGN KEY (d) REFERENCES \"{schema}\".documents(id)')\n"
            ),
        )
        self._write(
            "extensions/billing/migrations/env.py",
            (
                "from alembic import context\n"
                "opts = {'version_table': 'alembic_version'}\n"
                "context.configure(**opts)\n"
            ),
        )
        mig_violations = "\n".join(check_migration_hygiene(self.root))
        self.assertIn("'banks'", mig_violations)
        self.assertIn("'documents'", mig_violations)
        self.assertIn("version_table='alembic_version'", mig_violations)
        self.assertIn("external symlink target", mig_violations)

    def test_migration_shape_requires_downgrade_bans_commit_and_requires_autocommit(self) -> None:
        # Non-migration directory named versions/ under src/ must NOT trigger revision checks
        self._write(
            "extensions/billing/src/hindsight_ext_billing/api/versions/v1.py",
            "API_VERSION = 'v1'\n",
        )
        # Valid revision with upgrade(), downgrade(), helper called inside autocommit_block,
        # and postgresql_concurrently=True inside autocommit_block
        self._write(
            "extensions/billing/migrations/versions/001_init.py",
            (
                "from alembic import op\n"
                "revision = '001'\n"
                "down_revision = None\n"
                "def _create_idx():\n"
                "    op.create_index('idx_b', 'ext_billing', ['id'], postgresql_concurrently=True)\n"
                "def upgrade():\n"
                "    with op.get_context().autocommit_block():\n"
                "        _create_idx()\n"
                "def downgrade():\n"
                "    with op.get_context().autocommit_block():\n"
                "        op.drop_index('idx_b', 'ext_billing', postgresql_concurrently=True)\n"
            ),
        )
        # Non-migration runtime DB/storage code (e.g. MemoriesExtension) may run
        # CONCURRENTLY or COMMIT on its own autocommit connection outside Alembic
        self._write(
            "extensions/memories/src/hindsight_ext_memories/store.py",
            (
                "from sqlalchemy import text\n"
                "def ensure_bank_storage(conn):\n"
                "    conn.execute(text('CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_m ON ext_mem(id)'))\n"
                "    conn.execute(text('COMMIT'))\n"
            ),
        )
        self.assertEqual(check_migration_hygiene(self.root), [])

        # Missing sync downgrade (async def rejected), manual COMMIT, and unguarded downgrade CONCURRENTLY
        self._write(
            "extensions/billing/migrations/versions/002_bad.py",
            (
                "from alembic import op\n"
                "revision = '002'\n"
                "down_revision = '001'\n"
                "def upgrade():\n"
                "    op.execute('-- comment\\nCOMMIT;')\n"
                "    with op.get_context().autocommit_block():\n"
                "        op.create_index('idx_ok', 'ext_billing', ['a'], postgresql_concurrently=True)\n"
                "async def downgrade():\n"
                "    op.drop_index('idx_ok', 'ext_billing', postgresql_concurrently=True)\n"
            ),
        )
        # op.execute(text(...)) in src/ must still be caught while conn.execute(text(...)) passes
        self._write(
            "extensions/billing/src/hindsight_ext_billing/bad_op.py",
            (
                "import sqlalchemy as sa\n"
                "from alembic import op\n"
                "def run_bad():\n"
                "    op.execute(sa.text('COMMIT'))\n"
                "    op.execute(sa.text('CREATE INDEX CONCURRENTLY idx_x ON ext_billing(id)'))\n"
            ),
        )
        violations = "\n".join(check_migration_hygiene(self.root))
        self.assertIn("downgrade()", violations)
        self.assertIn("manual execute('COMMIT') is forbidden", violations)
        self.assertIn("CONCURRENTLY DDL at line(s) 9", violations)
        self.assertIn("bad_op.py:4: manual execute('COMMIT') is forbidden", violations)
        self.assertIn("bad_op.py:5: CONCURRENTLY DDL at line(s) 5", violations)

    def test_alembic_single_head_graph_and_rolling_upgrade_safety(self) -> None:
        # 1. Valid linear chain + valid merge revision ending in a single head + opt-out contract step
        self._write(
            "extensions/billing/migrations/versions/001_init.py",
            (
                "from alembic import op\n"
                "revision = '001_init'\n"
                "down_revision = None\n"
                "def upgrade():\n"
                "    op.execute('CREATE TABLE ext_billing (id TEXT PRIMARY KEY)')\n"
                "def downgrade():\n"
                "    op.execute('DROP TABLE IF EXISTS ext_billing')\n"
            ),
        )
        self._write(
            "extensions/billing/migrations/versions/002_a.py",
            (
                "from alembic import op\n"
                "revision = '002_a'\n"
                "down_revision = '001_init'\n"
                "def upgrade():\n"
                "    op.execute('ALTER TABLE ext_billing ADD COLUMN IF NOT EXISTS a TEXT')\n"
                "def downgrade():\n"
                "    op.execute('ALTER TABLE ext_billing DROP COLUMN IF EXISTS a')\n"
            ),
        )
        self._write(
            "extensions/billing/migrations/versions/002_b.py",
            (
                "from alembic import op\n"
                "revision = '002_b'\n"
                "down_revision = '001_init'\n"
                "def upgrade():\n"
                "    op.execute('ALTER TABLE ext_billing ADD COLUMN IF NOT EXISTS b TEXT')\n"
                "def downgrade():\n"
                "    op.execute('ALTER TABLE ext_billing DROP COLUMN IF EXISTS b')\n"
            ),
        )
        # Before merging 002_a and 002_b -> multiple heads must be flagged
        forked = "\n".join(check_migration_hygiene(self.root))
        self.assertIn("multiple Alembic heads detected", forked)
        self.assertIn("002_a", forked)
        self.assertIn("002_b", forked)

        # Adding a merge revision with explicit opt-out contract steps (inline, multiline sa.text, preceding comment)
        self._write(
            "extensions/billing/migrations/versions/003_merge.py",
            (
                "import sqlalchemy as sa\n"
                "from alembic import op\n"
                "revision = '003_merge'\n"
                "down_revision = ('002_a', '002_b')\n"
                "def upgrade():\n"
                "    op.execute('ALTER TABLE ext_billing DROP COLUMN IF EXISTS legacy_col')  # omh-allow-destructive-upgrade: retired in v2\n"
                "    op.execute(  # omh-allow-destructive-upgrade: multiline wrapped sa.text\n"
                "        sa.text('ALTER TABLE ext_billing DROP COLUMN IF EXISTS legacy_col_2')\n"
                "    )\n"
                "    # omh-allow-destructive-upgrade: preceding comment line\n"
                "    op.drop_column('ext_billing', 'legacy_col_3')\n"
                "def downgrade():\n"
                "    pass\n"
            ),
        )
        self.assertEqual(check_migration_hygiene(self.root), [])

        # 2. Destructive upgrade DDL (direct, wrapped sa.text once-only, via helper), dangling down_revision
        self._write(
            "extensions/billing/migrations/versions/004_destructive.py",
            (
                "import sqlalchemy as sa\n"
                "from alembic import op\n"
                "revision = '004_destructive'\n"
                "down_revision = '003_merge'\n"
                "def _helper():\n"
                "    op.execute(sa.text('ALTER TABLE ext_billing RENAME COLUMN a TO a2'))\n"
                "def _pg_cb():\n"
                "    op.drop_column('ext_billing', 'cb_col')\n"
                "def upgrade():\n"
                "    op.drop_column('ext_billing', 'b')\n"
                "    op.alter_column('ext_billing', 'a', new_column_name='a3')\n"
                "    _helper()\n"
                "    run_for_dialect(pg=_pg_cb)\n"
                "def downgrade():\n"
                "    op.drop_table('ext_billing')\n"
            ),
        )
        self._write(
            "extensions/audit/migrations/versions/001_dangling.py",
            (
                "revision = '001_dangling'\n"
                "down_revision = 'missing_parent'\n"
                "def upgrade():\n"
                "    pass\n"
                "def downgrade():\n"
                "    pass\n"
            ),
        )
        violation_list = check_migration_hygiene(self.root)
        violations = "\n".join(violation_list)
        self.assertEqual(sum(1 for v in violation_list if "op.drop_column()" in v), 2)
        self.assertIn("op.alter_column(..., new_column_name=...)", violations)
        self.assertIn("SQL 'RENAME COLUMN'", violations)
        # Wrapped op.execute(sa.text(...)) must report exactly once, not twice
        self.assertEqual(sum(1 for v in violation_list if "SQL 'RENAME COLUMN'" in v), 1)
        self.assertNotIn("op.drop_table()", violations)  # downgrade() is allowed
        self.assertIn("down_revision 'missing_parent' does not exist", violations)

    def test_shorthand_drop_rename_batch_alter_and_multiline_conn_execute_opt_out(self) -> None:
        # 1. Safe DDL + opted-out multiline conn.execute(sa.text(...)) + opted-out batch_alter_table must pass
        self._write(
            "extensions/billing/migrations/versions/001_safe.py",
            (
                "import sqlalchemy as sa\n"
                "from alembic import op\n"
                "revision = '001_safe'\n"
                "down_revision = None\n"
                "def upgrade():\n"
                "    conn = op.get_bind()\n"
                "    op.execute('ALTER TABLE ext_billing DROP CONSTRAINT IF EXISTS ck_old')\n"
                "    op.execute('ALTER TABLE ext_billing ALTER COLUMN status DROP DEFAULT')\n"
                "    op.execute('ALTER TABLE ext_billing ALTER COLUMN status DROP NOT NULL')\n"
                "    op.execute('ALTER TABLE ext_billing RENAME CONSTRAINT ck_a TO ck_b')\n"
                "    op.execute('ALTER TABLE ext_billing ADD COLUMN x TEXT; DROP INDEX IF EXISTS idx_old')\n"
                "    op.execute('ALTER INDEX idx_old RENAME TO idx_new')\n"
                "    op.execute(\"ALTER TABLE ext_billing ADD COLUMN note TEXT DEFAULT 'drop old value'\")\n"
                "    conn.execute(  # omh-allow-destructive-upgrade: retired in v2\n"
                "        sa.text('ALTER TABLE ext_billing DROP COLUMN legacy')\n"
                "    )\n"
                "    with op.batch_alter_table('ext_billing') as batch_op:\n"
                "        batch_op.drop_column('legacy_2')  # omh-allow-destructive-upgrade: retired in v2\n"
                "def downgrade():\n"
                "    pass\n"
            ),
        )
        self.assertEqual(check_migration_hygiene(self.root), [])

        # 2. Shorthand PG DROP/RENAME without COLUMN, batch_alter_table ops, and un-opted conn.execute(sa.text)
        self._write(
            "extensions/billing/migrations/versions/002_shorthand_and_batch.py",
            (
                "import sqlalchemy as sa\n"
                "from alembic import op\n"
                "revision = '002_shorthand_and_batch'\n"
                "down_revision = '001_safe'\n"
                "def upgrade():\n"
                "    conn = op.get_bind()\n"
                "    op.execute('ALTER TABLE _omh_pkg.tbl DROP IF EXISTS old_col')\n"
                "    op.execute('ALTER TABLE _omh_pkg.tbl DROP old_col_2')\n"
                "    op.execute('ALTER TABLE _omh_pkg.tbl DROP type')\n"
                "    op.execute('ALTER TABLE _omh_pkg.tbl RENAME old_col_3 TO new_col_3')\n"
                "    op.execute('ALTER TABLE _omh_pkg.tbl RENAME TO tbl_v2')\n"
                "    conn.execute(sa.text('ALTER TABLE ext_billing DROP COLUMN legacy_3'))\n"
                "    with op.batch_alter_table('ext_billing') as batch_op:\n"
                "        batch_op.drop_column('batch_dropped')\n"
                "        batch_op.alter_column('a', new_column_name='a_renamed')\n"
                "def downgrade():\n"
                "    pass\n"
            ),
        )
        violation_list = check_migration_hygiene(self.root)
        joined = "\n".join(violation_list)
        self.assertEqual(len(violation_list), 8, msg=joined)
        self.assertIn("DROP IF EXISTS OLD_COL", joined)
        self.assertIn("DROP OLD_COL_2", joined)
        self.assertIn("DROP TYPE", joined)
        self.assertIn("RENAME OLD_COL_3 TO", joined)
        self.assertIn("RENAME TO", joined)
        self.assertIn("SQL 'DROP COLUMN'", joined)
        self.assertIn("batch_op.drop_column()", joined)
        self.assertIn("batch_op.alter_column(..., new_column_name=...)", joined)


if __name__ == "__main__":
    unittest.main()
