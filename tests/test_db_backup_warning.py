"""資料庫備份失敗頁首警示依賴的 API 欄位（last_error / last_error_at）。"""
from __future__ import annotations

import os
import sqlite3
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from app.services import db_backup
from main import app


class DbBackupWarningApiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("PYTEST_CURRENT_TEST", "1")
        cls.client = TestClient(app)

    def setUp(self):
        self.settings: dict[str, str] = {}
        self._patches = [
            patch("app.services.db_backup.db.get_setting", side_effect=lambda key, default=None: self.settings.get(key, default)),
            patch("app.services.db_backup.db.set_setting",
                  side_effect=lambda key, value: self.settings.__setitem__(key, value)),
            patch("app.services.db_backup.db.log_activity"),
            patch("app.services.db_backup.list_database_backups", return_value=[]),
        ]
        for item in self._patches:
            item.start()

    def tearDown(self):
        for item in reversed(self._patches):
            item.stop()

    def _overview(self) -> dict:
        response = self.client.get("/api/system/db-backups")
        self.assertEqual(response.status_code, 200)
        return response.json()

    def test_failure_is_reported_with_time_and_cleared_by_later_success(self):
        overview = self._overview()
        self.assertFalse(overview["last_error"])
        self.assertFalse(overview["last_error_at"])

        db_backup._remember_backup_failure(RuntimeError("磁碟已滿"))
        overview = self._overview()
        self.assertEqual(overview["last_error"], "磁碟已滿")
        self.assertTrue(overview["last_error_at"])
        datetime.fromisoformat(overview["last_error_at"])

        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "system.db"
            conn = sqlite3.connect(str(db_path))
            conn.execute("CREATE TABLE demo (id INTEGER)")
            conn.commit()
            conn.close()
            db_backup.create_database_backup(
                reason="manual",
                keep_count=3,
                backup_dir=Path(temp_dir) / "backups",
                database_path=db_path,
            )

        overview = self._overview()
        self.assertEqual(overview["last_error"], "")
        self.assertEqual(overview["last_error_at"], "")
        self.assertTrue(overview["last_backup_at"])

    def test_manual_backup_failure_is_recorded(self):
        with patch("app.services.db_backup.create_database_backup", side_effect=OSError("無法寫入備份資料夾")):
            response = self.client.post("/api/system/db-backups/run")
        self.assertEqual(response.status_code, 500)

        overview = self._overview()
        self.assertEqual(overview["last_error"], "無法寫入備份資料夾")
        self.assertTrue(overview["last_error_at"])


if __name__ == "__main__":
    unittest.main()
