"""副檔儲存 / 下載背景 job（v2026.12.09.7）。"""
from __future__ import annotations

import io
import os
import tempfile
import threading
import time
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

import openpyxl
from fastapi import HTTPException
from fastapi.testclient import TestClient

from app.services import draft_jobs
from main import app

XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"


def _make_xlsx(path: Path, value: str) -> None:
    wb = openpyxl.Workbook()
    wb.active["A1"] = value
    wb.save(path)
    wb.close()


class DraftJobApiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("PYTEST_CURRENT_TEST", "1")
        cls.client = TestClient(app)

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        with draft_jobs._JOB_LOCK:
            draft_jobs._JOBS.clear()
            draft_jobs._LATEST_BY_KIND.clear()

    def tearDown(self):
        with draft_jobs._JOB_LOCK:
            for job in draft_jobs._JOBS.values():
                draft_jobs._cleanup_job_dir(job)
            draft_jobs._JOBS.clear()
            draft_jobs._LATEST_BY_KIND.clear()
        self._tmp.cleanup()

    def _wait(self, job_id: str, timeout: float = 10.0) -> dict:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            response = self.client.get(f"/api/schedule/draft-jobs/{job_id}")
            self.assertEqual(response.status_code, 200)
            job = response.json()
            if job["status"] != "running":
                return job
            time.sleep(0.05)
        self.fail("draft job did not finish")

    def test_single_draft_download_job_returns_same_file_as_sync_endpoint(self):
        source = self.tmp / "draft.xlsx"
        _make_xlsx(source, "hello")
        entries = ([{"path": source, "download_name": "4500001_MODEL-A_副檔.xlsx"}], "副檔草稿")

        with patch("app.routers.schedule.collect_merge_draft_download", return_value=entries) as mock_collect, \
             patch("app.services.merge_drafts.collect_merge_draft_download", return_value=entries):
            start = self.client.get("/api/schedule/draft-download-job/draft/7?file_id=3")
            self.assertEqual(start.status_code, 200)
            body = start.json()
            self.assertEqual(body["status"], "running")
            self.assertTrue(body["ok"])
            job = self._wait(body["job_id"])
            sync = self.client.get("/api/schedule/drafts/7/download?file_id=3")

        mock_collect.assert_called_once_with(7, file_id=3)
        self.assertEqual(job["status"], "done")
        self.assertEqual(job["filename"], "4500001_MODEL-A_副檔.xlsx")
        self.assertEqual(job["download_url"], f"/api/schedule/draft-jobs/{body['job_id']}/file")

        fetched = self.client.get(job["download_url"])
        self.assertEqual(fetched.status_code, 200)
        self.assertEqual(fetched.content, source.read_bytes())
        self.assertEqual(fetched.content, sync.content)
        self.assertEqual(fetched.headers["content-type"], sync.headers["content-type"])
        self.assertEqual(fetched.headers["content-type"], XLSX)
        self.assertEqual(fetched.headers["content-disposition"], sync.headers["content-disposition"])

    def test_selected_drafts_download_job_builds_same_zip_as_sync_endpoint(self):
        first = self.tmp / "a.xlsx"
        second = self.tmp / "b.xlsx"
        _make_xlsx(first, "a")
        _make_xlsx(second, "b")
        entries = ([
            {"path": first, "download_name": "same.xlsx"},
            {"path": second, "download_name": "same.xlsx"},
        ], "副檔草稿")

        with patch("app.routers.schedule.collect_selected_merge_drafts_download", return_value=entries) as mock_collect, \
             patch("app.services.merge_drafts.collect_selected_merge_drafts_download", return_value=entries):
            start = self.client.get("/api/schedule/draft-download-job/selected?order_ids=1&order_ids=2")
            job = self._wait(start.json()["job_id"])
            sync = self.client.post("/api/schedule/drafts/download", json={"order_ids": [1, 2]})

        mock_collect.assert_called_once_with([1, 2])
        self.assertEqual(job["status"], "done")
        self.assertTrue(job["filename"].endswith(".zip"))
        self.assertIn("副檔草稿", job["filename"])
        fetched = self.client.get(job["download_url"])
        self.assertEqual(fetched.status_code, 200)
        self.assertEqual(fetched.headers["content-type"], "application/zip")

        def _zip_contents(content: bytes) -> dict:
            with zipfile.ZipFile(io.BytesIO(content)) as zf:
                return {name: zf.read(name) for name in zf.namelist()}

        job_zip = _zip_contents(fetched.content)
        self.assertEqual(job_zip, _zip_contents(sync.content))
        self.assertEqual(sorted(job_zip), ["same.xlsx", "same_1.xlsx"])
        self.assertEqual(job_zip["same.xlsx"], first.read_bytes())

    def test_completed_drafts_download_job_reports_failure_detail(self):
        with patch(
            "app.routers.schedule.collect_selected_committed_merge_drafts_download",
            side_effect=HTTPException(404, "部分已發料訂單沒有可下載的副檔"),
        ):
            start = self.client.get("/api/schedule/draft-download-job/completed?order_ids=5")
            job = self._wait(start.json()["job_id"])

        self.assertEqual(job["status"], "failed")
        self.assertEqual(job["error"], "部分已發料訂單沒有可下載的副檔")
        self.assertEqual(job["error_status"], 404)
        self.assertEqual(job["download_url"], "")
        self.assertEqual(self.client.get(f"/api/schedule/draft-jobs/{job['job_id']}/file").status_code, 404)

    def test_completed_drafts_download_job_maps_value_error_to_400(self):
        with patch(
            "app.routers.schedule.collect_selected_committed_merge_drafts_download",
            side_effect=ValueError("主檔批次欄不一致"),
        ):
            start = self.client.get("/api/schedule/draft-download-job/completed?order_ids=5")
            job = self._wait(start.json()["job_id"])

        self.assertEqual(job["status"], "failed")
        self.assertEqual(job["error"], "主檔批次欄不一致")
        self.assertEqual(job["error_status"], 400)

    def test_second_start_for_same_draft_while_running_returns_409_with_job_id(self):
        source = self.tmp / "draft.xlsx"
        _make_xlsx(source, "slow")
        release = threading.Event()

        def slow_collect(draft_id, file_id=None):
            release.wait(5)
            return [{"path": source, "download_name": "slow.xlsx"}], "副檔草稿"

        with patch("app.routers.schedule.collect_merge_draft_download", side_effect=slow_collect):
            first = self.client.get("/api/schedule/draft-download-job/draft/11")
            second = self.client.get("/api/schedule/draft-download-job/draft/11")
            other = self.client.get("/api/schedule/draft-download-job/draft/12")
            latest = self.client.get("/api/schedule/draft-jobs/latest?kind=draft-download").json()
            release.set()
            self._wait(first.json()["job_id"])
            self._wait(other.json()["job_id"])

        self.assertEqual(first.status_code, 200)
        self.assertEqual(second.status_code, 409)
        self.assertEqual(second.json()["detail"]["job_id"], first.json()["job_id"])
        self.assertEqual(other.status_code, 200)
        self.assertNotEqual(other.json()["job_id"], first.json()["job_id"])
        self.assertEqual(latest["job_id"], other.json()["job_id"])

    def test_save_job_runs_original_handler_and_returns_its_result(self):
        payload = {"ok": True, "draft": {"id": 3}, "refreshed_count": 1}
        with patch("app.routers.schedule.db.get_merge_draft", return_value={"id": 3, "status": "active", "order_id": 9}), \
             patch("app.routers.schedule.update_schedule_draft", return_value=payload) as mock_update:
            start = self.client.post("/api/schedule/drafts/3/save-job", json={"decisions": {}, "supplements": {"P-1": 5}})
            self.assertEqual(start.status_code, 200)
            job = self._wait(start.json()["job_id"])

        self.assertEqual(job["status"], "done")
        self.assertEqual(job["result"], payload)
        self.assertEqual(job["download_url"], "")
        args = mock_update.call_args[0]
        self.assertEqual(args[0], 3)
        self.assertEqual(args[1].supplements, {"P-1": 5})

    def test_save_job_for_missing_draft_returns_404_immediately(self):
        with patch("app.routers.schedule.db.get_merge_draft", return_value=None):
            response = self.client.post("/api/schedule/drafts/99/save-job", json={"decisions": {}, "supplements": {}})
        self.assertEqual(response.status_code, 404)

    def test_batch_save_job_runs_original_batch_handler(self):
        payload = {"ok": True, "count": 2, "draft_count": 2, "drafts": {}}
        with patch("app.routers.schedule.update_selected_schedule_drafts", return_value=payload) as mock_update:
            start = self.client.post("/api/schedule/drafts/save-job", json={"order_ids": [2, 1]})
            job = self._wait(start.json()["job_id"])

        self.assertEqual(job["status"], "done")
        self.assertEqual(job["result"], payload)
        self.assertEqual(job["key"], "drafts-save:1,2")
        self.assertEqual(mock_update.call_args[0][0].order_ids, [2, 1])

    def test_unknown_job_and_empty_latest(self):
        self.assertEqual(self.client.get("/api/schedule/draft-jobs/nope").status_code, 404)
        self.assertEqual(self.client.get("/api/schedule/draft-jobs/latest").json(), {"status": "none"})

    def test_old_jobs_are_pruned_and_temp_files_removed(self):
        source = self.tmp / "draft.xlsx"
        _make_xlsx(source, "x")
        entries = ([{"path": source, "download_name": "x.xlsx"}], "副檔草稿")
        job_ids = []
        with patch("app.routers.schedule.collect_merge_draft_download", return_value=entries):
            for draft_id in range(draft_jobs.MAX_KEPT_JOBS + 2):
                job_id = self.client.get(f"/api/schedule/draft-download-job/draft/{draft_id}").json()["job_id"]
                self._wait(job_id)
                job_ids.append(job_id)

        with draft_jobs._JOB_LOCK:
            self.assertLessEqual(len(draft_jobs._JOBS), draft_jobs.MAX_KEPT_JOBS + 1)
        self.assertEqual(self.client.get(f"/api/schedule/draft-jobs/{job_ids[0]}").status_code, 404)
        self.assertEqual(self.client.get(f"/api/schedule/draft-jobs/{job_ids[-1]}/file").status_code, 200)


if __name__ == "__main__":
    unittest.main()
