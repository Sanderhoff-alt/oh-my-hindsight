"""Behavioral tests for scripts/check_extension_hygiene.py and ci/audit-non-invasive.sh Gate 3."""

from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

from scripts.check_extension_hygiene import (
    check_cross_extension_imports, check_migration_hygiene, discover_core_tables, main as hygiene_main,
)

REPO_ROOT = Path(__file__).resolve().parent.parent


class ExtensionHygieneGateTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _write_tree(self, files: dict[str, str]) -> None:
        for rel_path, content in files.items():
            path = self.root / rel_path
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding="utf-8")

    def test_current_repository_baseline_passes(self) -> None:
        self.assertEqual(check_cross_extension_imports(REPO_ROOT), [])
        self.assertEqual(check_migration_hygiene(REPO_ROOT), [])

    def test_cross_import_allows_shared_composite_and_seams_but_blocks_peer_imports(self) -> None:
        self._write_tree({
            "extensions/billing/src/hindsight_ext_billing/ext.py": (
                "# Comment mentioning import hindsight_ext_audit should be ignored\n"
                "from hindsight_ext_composite import ExtensionPackageManifest\nfrom hindsight_ext_billing.models import Quota\n"
            ),
            "extensions/audit/src/hindsight_ext_audit/ext.py": "from hindsight_ext_composite.migrations import run_extension_migrations\n",
            "extensions/billing/ui/BillingView.tsx": (
                '// import { foo } from "@/extensions/audit/AuditView";\n'
                'import { resolveDataplaneHeaders } from "@/extensions/auth";\nimport { Card } from "./Card";\n'
            ),
            "control-plane/overlay/src/extensions/audit/AuditPanel.tsx": 'import { isExtensionEnabled } from "@/extensions/runtime";\n',
        })
        self.assertEqual(check_cross_extension_imports(self.root), [])

        self._write_tree({
            "extensions/billing/src/hindsight_ext_billing/bad.py": "from hindsight_ext_audit.client import write_audit_log\n",
            "extensions/billing/ui/BadTab.tsx": 'import { AuditPanel } from "@/extensions/audit/AuditPanel";\n',
            "control-plane/overlay/src/extensions/audit/BadRel.tsx": 'import { Card } from "../billing/Card";\n',
            "extensions/audit/ui/Panel.tsx": 'import { foo } from "../billing/Helper";\n',
        })
        violations = check_cross_extension_imports(self.root)
        self.assertEqual(len(violations), 4)
        joined = "\n".join(violations)
        for token in ("hindsight_ext_audit", "@/extensions/audit/AuditPanel", "../billing/Card", "resolves to 'billing'"):
            self.assertIn(token, joined)

    def test_semicolonless_ts_imports_traversal_dynamic_imports_and_symlinks(self) -> None:
        self._write_tree({
            "extensions/billing/ui/Page.tsx": (
                'import "./local.css"\nimport "@/extensions/audit/side-effect"\nimport { Card } from "./Card"\n'
                'import { Secret } from "@/extensions/auth/Secret"\nimport { RelSecret } from "../auth/Secret"\n'
                'import { Sibling } from "../../audit/ui/Foo"\n'
                'import { OverlayExt } from "../../../control-plane/overlay/src/extensions/audit/Foo"\n'
                'import { Trav1 } from "@/extensions/billing/../audit/Foo";\nimport { Trav2 } from "@/app/../extensions/audit/Bar";\n'
            ),
            "extensions/audit/ui/Foo.tsx": "export const Foo = 1;\n",
            "control-plane/overlay/src/extensions/audit/Foo.tsx": "export const Foo = 1;\n",
            "extensions/billing/src/hindsight_ext_billing/dyn.py": (
                "import importlib\nm1 = __import__('hindsight_ext_audit')\nm2 = importlib.import_module(name='hindsight_ext_quota')\n"
            ),
        })
        (self.root / "extensions/billing/src/linked_audit").symlink_to(self.root / "extensions/audit/ui")
        (self.root / "extensions/billing/src/broken.py").symlink_to(self.root / "extensions/audit/nonexistent.py")

        self.assertEqual(hygiene_main(["--root", str(self.root), "--cross-import"]), 1)
        violations = check_cross_extension_imports(self.root)
        joined = "\n".join(violations)
        self.assertEqual(len(violations), 11, msg=joined)
        for expected in (
            "@/extensions/audit/side-effect", "@/extensions/auth/Secret", "../auth/Secret", "../../audit/ui/Foo",
            "control-plane/overlay/src/extensions/audit/Foo", "@/extensions/billing/../audit/Foo",
            "@/app/../extensions/audit/Bar", "hindsight_ext_audit", "hindsight_ext_quota",
            "linked_audit: external symlink target", "broken.py: external symlink target",
        ):
            self.assertIn(expected, joined)

        mig_joined = "\n".join(check_migration_hygiene(self.root))
        for symlink_expected in ("linked_audit: external symlink target", "broken.py: external symlink target"):
            self.assertIn(symlink_expected, mig_joined)

    def test_audit_non_invasive_script_fails_on_cross_extension_import(self) -> None:
        sub = self.root / "upstream" / "hindsight"
        sub.mkdir(parents=True)
        subprocess.run(["git", "init", "-q"], cwd=sub, check=True)
        (sub / "README.md").write_text("ok\n", encoding="utf-8")
        subprocess.run(["git", "add", "."], cwd=sub, check=True)
        subprocess.run(["git", "-c", "user.name=Test", "-c", "user.email=t@e.com", "commit", "-q", "-m", "init"], cwd=sub, check=True)
        self._write_tree({"extensions/alpha/src/hindsight_ext_alpha/a.py": "from hindsight_ext_beta import secret\n"})

        proc = subprocess.run(
            ["bash", str(REPO_ROOT / "ci" / "audit-non-invasive.sh")],
            env={**os.environ, "OH_MY_HINDSIGHT_ROOT": str(self.root)}, text=True, capture_output=True, check=False,
        )
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("Gate 3: Cross-Extension Import Guard", proc.stdout)
        self.assertIn("hindsight_ext_beta", proc.stderr)

    def test_migration_hygiene_core_tables_fks_and_version_table(self) -> None:
        core_tables = discover_core_tables(REPO_ROOT)
        for tbl in ("audit_log", "kb_documents", "mental_models", "pinned_reflections"):
            self.assertIn(tbl, core_tables)

        self._write_tree({
            "extensions/billing/src/hindsight_ext_billing/models.py": (
                "from sqlalchemy import Column, ForeignKey, String\nfrom sqlalchemy.orm import declarative_base\n"
                "Base = declarative_base()\nclass Ledger(Base):\n    __tablename__ = 'ext_billing_ledger'\n"
                "    account_id = Column(String, ForeignKey('ext_billing_accounts.id'))\n    bank_id = Column(String, index=True)\n"
            ),
            "extensions/billing/src/hindsight_ext_billing/ext.py": (
                "from hindsight_ext_composite.migrations import run_extension_migrations\nclass BillingExt:\n"
                "    @classmethod\n    def alembic_version_locations(cls):\n        return []\n"
                "    async def on_startup(self):\n        await run_extension_migrations('billing', __file__, version_table='alembic_version_ext_billing')\n"
            ),
        })
        self.assertEqual(check_migration_hygiene(self.root), [])

        self._write_tree({
            "extensions/billing/src/hindsight_ext_billing/bad_loc.py": "class BadExt:\n    @classmethod\n    def alembic_version_locations(cls):\n        return ['alembic']\n",
            "extensions/billing/src/hindsight_ext_billing/bad_fk.py": (
                "from sqlalchemy import Column, ForeignKey, ForeignKeyConstraint, String\nfrom alembic import op\n"
                "col = Column(String, ForeignKey('banks.bank_id'))\n"
                "fkc = ForeignKeyConstraint(['doc_id'], ['public.documents.id'])\n"
                "op.create_foreign_key('fk_bad', 'ext_tbl', 'memory_units', ['u'], ['id'])\n"
                "op.execute('ALTER TABLE ext_tbl ADD CONSTRAINT fk FOREIGN KEY (e) REFERENCES entities (id)')\n"
                "def upgrade(schema):\n"
                "    op.execute(f'ALTER TABLE {schema}ext_t ADD FOREIGN KEY (b) REFERENCES {schema}banks(bank_id)')\n"
                "    op.execute(statement='ALTER TABLE ext_t ADD FOREIGN KEY (u) REFERENCES documents')\n"
                "    op.execute(f'ALTER TABLE ext_t ADD FOREIGN KEY (b2) REFERENCES {schema}.banks(bank_id)')\n"
                "    op.execute(f'ALTER TABLE ext_t ADD FOREIGN KEY (d2) REFERENCES \"{schema}\".documents(id)')\n"
            ),
            "extensions/billing/src/hindsight_ext_billing/bad_ver.py": "from alembic import context\ncontext.configure(connection=None, version_table='alembic_version')\n",
            "extensions/billing/alembic.ini": "[alembic]\nscript_location = migrations\nversion_table = alembic_version\n",
            "extensions/billing/migrations/env.py": "from alembic import context\n# version_table mentioned in comment only\ncontext.configure(connection=None)\n",
            "extensions/audit/migrations/env.py": "from alembic import context\nopts = {'version_table': 'alembic_version'}\ncontext.configure(**opts)\n",
        })
        self.assertEqual(hygiene_main(["--root", str(self.root), "--migration-hygiene"]), 1)
        violations = check_migration_hygiene(self.root)
        joined = "\n".join(violations)
        self.assertEqual(len(violations), 13, msg=joined)
        for expected in (
            "bad_loc.py:3: alembic_version_locations()",
            "bad_fk.py:3: physical ForeignKey to core table 'banks'",
            "bad_fk.py:4: ForeignKeyConstraint to core table 'documents'",
            "bad_fk.py:5: create_foreign_key to core table 'memory_units'",
            "bad_fk.py:6: SQL REFERENCES core table 'entities'",
            "bad_fk.py:8: SQL REFERENCES core table 'banks'",
            "bad_fk.py:9: SQL REFERENCES core table 'documents'",
            "bad_fk.py:10: SQL REFERENCES core table 'banks'",
            "bad_fk.py:11: SQL REFERENCES core table 'documents'",
            "alembic.ini: alembic.ini version_table='alembic_version'",
            "audit/migrations/env.py:2: version_table='alembic_version'",
            "bad_ver.py:2: version_table='alembic_version'",
            "billing/migrations/env.py:3: custom Alembic env.py context.configure() must explicitly set version_table",
        ):
            self.assertIn(expected, joined)

    def test_migration_shape_requires_downgrade_bans_commit_and_requires_autocommit(self) -> None:
        self._write_tree({
            "extensions/billing/src/hindsight_ext_billing/api/versions/v1.py": "API_VERSION = 'v1'\n",
            "extensions/billing/migrations/versions/001_init.py": (
                "from alembic import op\nrevision = '001'\ndown_revision = None\n"
                "def _create_idx():\n    op.create_index('idx_b', 'ext_billing', ['id'], postgresql_concurrently=True)\n"
                "def upgrade():\n    with op.get_context().autocommit_block():\n        _create_idx()\n"
                "def downgrade():\n    with op.get_context().autocommit_block():\n        op.drop_index('idx_b', 'ext_billing', postgresql_concurrently=True)\n"
            ),
            "extensions/memories/src/hindsight_ext_memories/store.py": (
                "from sqlalchemy import text\ndef ensure_bank_storage(conn):\n"
                "    conn.execute(text('CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_m ON ext_mem(id)'))\n    conn.execute(text('COMMIT'))\n"
            ),
        })
        self.assertEqual(check_migration_hygiene(self.root), [])

        self._write_tree({
            "extensions/billing/migrations/versions/002_bad.py": (
                "from alembic import op\nrevision = '002'\ndown_revision = '001'\n"
                "def upgrade():\n    op.execute('-- comment\\nCOMMIT;')\n"
                "    with op.get_context().autocommit_block():\n        op.create_index('idx_ok', 'ext_billing', ['a'], postgresql_concurrently=True)\n"
                "async def downgrade():\n    op.drop_index('idx_ok', 'ext_billing', postgresql_concurrently=True)\n"
            ),
            "extensions/billing/src/hindsight_ext_billing/bad_op.py": (
                "import sqlalchemy as sa\nfrom alembic import op\ndef run_bad():\n"
                "    op.execute(sa.text('COMMIT'))\n    op.execute(sa.text('CREATE INDEX CONCURRENTLY idx_x ON ext_billing(id)'))\n"
            ),
        })
        joined = "\n".join(check_migration_hygiene(self.root))
        for expected in (
            "downgrade()", "manual execute('COMMIT') is forbidden", "CONCURRENTLY DDL at line(s) 9",
            "bad_op.py:4: manual execute('COMMIT') is forbidden", "bad_op.py:5: CONCURRENTLY DDL at line(s) 5",
        ):
            self.assertIn(expected, joined)

    def test_alembic_single_head_graph_and_rolling_upgrade_safety(self) -> None:
        self._write_tree({
            "extensions/billing/migrations/versions/001_init.py": (
                "from alembic import op\nrevision = '001_init'\ndown_revision = None\n"
                "def upgrade():\n    op.execute('CREATE TABLE ext_billing (id TEXT PRIMARY KEY)')\n"
                "def downgrade():\n    op.execute('DROP TABLE IF EXISTS ext_billing')\n"
            ),
            "extensions/billing/migrations/versions/002_a.py": (
                "from alembic import op\nrevision = '002_a'\ndown_revision = '001_init'\n"
                "def upgrade():\n    op.execute('ALTER TABLE ext_billing ADD COLUMN IF NOT EXISTS a TEXT')\n"
                "def downgrade():\n    op.execute('ALTER TABLE ext_billing DROP COLUMN IF EXISTS a')\n"
            ),
            "extensions/billing/migrations/versions/002_b.py": (
                "from alembic import op\nrevision = '002_b'\ndown_revision = '001_init'\n"
                "def upgrade():\n    op.execute('ALTER TABLE ext_billing ADD COLUMN IF NOT EXISTS b TEXT')\n"
                "def downgrade():\n    op.execute('ALTER TABLE ext_billing DROP COLUMN IF EXISTS b')\n"
            ),
        })
        forked = "\n".join(check_migration_hygiene(self.root))
        for expected in ("multiple Alembic heads detected", "002_a", "002_b"):
            self.assertIn(expected, forked)

        self._write_tree({
            "extensions/billing/migrations/versions/003_merge.py": (
                "import sqlalchemy as sa\nfrom alembic import op\nrevision = '003_merge'\ndown_revision = ('002_a', '002_b')\n"
                "def upgrade():\n"
                "    op.execute('ALTER TABLE ext_billing DROP COLUMN IF EXISTS legacy_col')  # omh-allow-destructive-upgrade: retired\n"
                "    op.execute(  # omh-allow-destructive-upgrade: multiline wrapped sa.text\n"
                "        sa.text('ALTER TABLE ext_billing DROP COLUMN IF EXISTS legacy_col_2')\n    )\n"
                "    # omh-allow-destructive-upgrade: preceding comment line\n"
                "    op.drop_column('ext_billing', 'legacy_col_3')\n"
                "def downgrade():\n    pass\n"
            )
        })
        self.assertEqual(check_migration_hygiene(self.root), [])

        self._write_tree({
            "extensions/billing/migrations/versions/004_destructive.py": (
                "import sqlalchemy as sa\nfrom alembic import op\nrevision = '004_destructive'\ndown_revision = '003_merge'\n"
                "def _helper():\n    op.execute(sa.text('ALTER TABLE ext_billing RENAME COLUMN a TO a2'))\n"
                "def _pg_cb():\n    op.drop_column('ext_billing', 'cb_col')\n"
                "def upgrade():\n    op.drop_column('ext_billing', 'b')\n    op.alter_column('ext_billing', 'a', new_column_name='a3')\n"
                "    _helper()\n    run_for_dialect(pg=_pg_cb)\n"
                "def downgrade():\n    op.drop_table('ext_billing')\n"
            ),
            "extensions/audit/migrations/versions/001_dangling.py": "revision = '001_dangling'\ndown_revision = 'missing_parent'\ndef upgrade():\n    pass\ndef downgrade():\n    pass\n",
        })
        violation_list = check_migration_hygiene(self.root)
        joined = "\n".join(violation_list)
        self.assertEqual(sum(1 for v in violation_list if "op.drop_column()" in v), 2)
        self.assertEqual(sum(1 for v in violation_list if "SQL 'RENAME COLUMN'" in v), 1)
        self.assertIn("op.alter_column(..., new_column_name=...)", joined)
        self.assertNotIn("op.drop_table()", joined)
        self.assertIn("down_revision 'missing_parent' does not exist", joined)

    def test_shorthand_drop_rename_batch_alter_and_multiline_conn_execute_opt_out(self) -> None:
        self._write_tree({
            "extensions/billing/migrations/versions/001_safe.py": (
                "import sqlalchemy as sa\nfrom alembic import op\nrevision = '001_safe'\ndown_revision = None\n"
                "def upgrade():\n    conn = op.get_bind()\n"
                "    op.execute('ALTER TABLE ext_billing DROP CONSTRAINT IF EXISTS ck_old')\n"
                "    op.execute('ALTER TABLE ext_billing ALTER COLUMN status DROP DEFAULT')\n"
                "    op.execute('ALTER TABLE ext_billing ALTER COLUMN status DROP NOT NULL')\n"
                "    op.execute('ALTER TABLE ext_billing RENAME CONSTRAINT ck_a TO ck_b')\n"
                "    op.execute('ALTER TABLE ext_billing ADD COLUMN x TEXT; DROP INDEX IF EXISTS idx_old')\n"
                "    op.execute('ALTER INDEX idx_old RENAME TO idx_new')\n"
                "    op.execute(\"ALTER TABLE ext_billing ADD COLUMN note TEXT DEFAULT 'drop old value'\")\n"
                "    conn.execute(  # omh-allow-destructive-upgrade: retired\n        sa.text('ALTER TABLE ext_billing DROP COLUMN legacy')\n    )\n"
                "    with op.batch_alter_table('ext_billing') as batch_op:\n"
                "        batch_op.drop_column('legacy_2')  # omh-allow-destructive-upgrade: retired\n"
                "def downgrade():\n    pass\n"
            )
        })
        self.assertEqual(check_migration_hygiene(self.root), [])

        self._write_tree({
            "extensions/billing/migrations/versions/002_shorthand_and_batch.py": (
                "import sqlalchemy as sa\nfrom alembic import op\nrevision = '002_shorthand_and_batch'\ndown_revision = '001_safe'\n"
                "def upgrade():\n    conn = op.get_bind()\n"
                "    op.execute('ALTER TABLE _omh_pkg.tbl DROP IF EXISTS old_col')\n"
                "    op.execute('ALTER TABLE _omh_pkg.tbl DROP old_col_2')\n"
                "    op.execute('ALTER TABLE _omh_pkg.tbl DROP type')\n"
                "    op.execute('ALTER TABLE _omh_pkg.tbl RENAME old_col_3 TO new_col_3')\n"
                "    op.execute('ALTER TABLE _omh_pkg.tbl RENAME TO tbl_v2')\n"
                "    conn.execute(sa.text('ALTER TABLE ext_billing DROP COLUMN legacy_3'))\n"
                "    with op.batch_alter_table('ext_billing') as batch_op:\n"
                "        batch_op.drop_column('batch_dropped')\n        batch_op.alter_column('a', new_column_name='a_renamed')\n"
                "def downgrade():\n    pass\n"
            )
        })
        violation_list = check_migration_hygiene(self.root)
        joined = "\n".join(violation_list)
        self.assertEqual(len(violation_list), 8, msg=joined)
        for expected in (
            "DROP IF EXISTS OLD_COL", "DROP OLD_COL_2", "DROP TYPE", "RENAME OLD_COL_3 TO",
            "RENAME TO", "SQL 'DROP COLUMN'", "batch_op.drop_column()", "batch_op.alter_column(..., new_column_name=...)",
        ):
            self.assertIn(expected, joined)


if __name__ == "__main__":
    unittest.main()
