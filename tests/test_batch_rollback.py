import threading
import time
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient

from app.services import batch_rollback
from app.services.main_event_rollback import PreciseRollbackUnavailable

ORDERS = {
    1: {"id": 1, "po_number": "PO-1", "model": "M1", "status": "dispatched"},
    2: {"id": 2, "po_number": "PO-2", "model": "M2", "status": "dispatched"},
    3: {"id": 3, "po_number": "PO-3", "model": "M3", "status": "completed"},
    4: {"id": 4, "po_number": "PO-4", "model": "M4", "status": "pending"},
}
SESSIONS = {
    1: {"id": 11, "order_id": 1, "dispatched_at": "2026-11-01T08:00:00", "main_file_path": ""},
    2: {"id": 12, "order_id": 2, "dispatched_at": "2026-11-02T08:00:00", "main_file_path": ""},
    3: {"id": 13, "order_id": 3, "dispatched_at": "2026-11-03T08:00:00", "main_file_path": ""},
}


class FakeDb:
    def __init__(self):
        self.active = dict(SESSIONS)

    def get_order(self, oid):
        return ORDERS.get(oid)

    def get_active_dispatch_session(self, oid):
        return self.active.get(oid)


class BatchRollbackServiceTests(unittest.TestCase):
    def setUp(self):
        self.db = FakeDb()
        p = patch.object(batch_rollback, "db", self.db)
        p.start()
        self.addCleanup(p.stop)

    def _rollback(self, calls, fail_on=None, exc=None):
        def run(session):
            if session["order_id"] == fail_on:
                raise exc
            calls.append(session["order_id"])
            self.db.active.pop(session["order_id"], None)
            return {"ok": True, "main_backup_path": f"bk{session['order_id']}"}
        return run

    def test_plan_orders_newest_first_and_marks_full(self):
        evaluator = lambda s: {"ok": s["order_id"] != 2, "reason": "後面有盤點覆蓋"}
        plan = batch_rollback.plan([1, 2, 3], evaluator=evaluator)
        self.assertEqual([o["order_id"] for o in plan["orders"]], [3, 2, 1])
        self.assertEqual(plan["precise_count"], 2)
        self.assertTrue(plan["needs_full_restore"])
        self.assertEqual(plan["orders"][1]["mode"], "full")
        self.assertIn("盤點", plan["orders"][1]["reason"])

    def test_plan_rejects_non_dispatched_whole_batch(self):
        with self.assertRaises(batch_rollback.BatchRollbackError) as ctx:
            batch_rollback.plan([1, 4], evaluator=lambda s: {"ok": True})
        self.assertIn("整批未執行", ctx.exception.message)

    def test_execute_requires_confirm(self):
        calls = []
        with self.assertRaises(batch_rollback.BatchRollbackError):
            batch_rollback.execute([1], confirm=False, rollback_one=self._rollback(calls),
                                   evaluator=lambda s: {"ok": True})
        self.assertEqual(calls, [])

    def test_execute_all_precise_newest_first(self):
        calls = []
        after = []
        result = batch_rollback.execute([1, 3, 2], confirm=True, rollback_one=self._rollback(calls),
                                        after_each=lambda o, r: after.append(o["id"]),
                                        evaluator=lambda s: {"ok": True})
        self.assertTrue(result["ok"])
        self.assertEqual(calls, [3, 2, 1])
        self.assertEqual(after, [3, 2, 1])
        self.assertEqual(result["not_rolled_back"], [])

    def test_full_restore_needed_stops_before_anything(self):
        calls = []
        result = batch_rollback.execute([1, 2, 3], confirm=True, rollback_one=self._rollback(calls),
                                        evaluator=lambda s: {"ok": s["order_id"] != 1, "reason": "x"})
        self.assertFalse(result["executed"])
        self.assertTrue(result["stopped"])
        self.assertEqual(calls, [])

    def test_full_restore_acknowledged_skips_those_orders(self):
        calls = []
        result = batch_rollback.execute([1, 2, 3], confirm=True, acknowledge_full=True,
                                        rollback_one=self._rollback(calls),
                                        evaluator=lambda s: {"ok": s["order_id"] != 2, "reason": "x"})
        self.assertEqual(calls, [3, 1])
        self.assertEqual([i["order_id"] for i in result["skipped_full"]], [2])
        self.assertEqual([i["order_id"] for i in result["not_rolled_back"]], [])
        self.assertTrue(result["ok"])

    def test_midway_failure_stops_rest(self):
        for exc in (PreciseRollbackUnavailable("主檔欄位比對不符"), PermissionError("locked"), OSError("無法讀取主檔")):
            self.db.active = dict(SESSIONS)
            calls = []
            result = batch_rollback.execute([1, 2, 3], confirm=True, rollback_one=self._rollback(calls, 2, exc),
                                            evaluator=lambda s: {"ok": True})
            self.assertFalse(result["ok"])
            self.assertEqual(calls, [3])
            self.assertEqual([i["order_id"] for i in result["rolled_back"]], [3])
            self.assertEqual([i["order_id"] for i in result["not_rolled_back"]], [2, 1])
            self.assertEqual(result["failure"]["order_id"], 2)

    def test_session_changed_concurrently_stops(self):
        calls = []

        def run(session):
            calls.append(session["order_id"])
            self.db.active.pop(session["order_id"], None)
            self.db.active[2] = {**SESSIONS[2], "id": 99}  # 有人同時重新發料
            return {"ok": True}
        result = batch_rollback.execute([1, 2, 3], confirm=True, rollback_one=run, evaluator=lambda s: {"ok": True})
        self.assertEqual(calls, [3])
        self.assertIn("變動", result["failure"]["error"])

    def test_main_file_written_by_other_stops(self):
        import os, tempfile, time
        fd, path = tempfile.mkstemp()
        os.close(fd)
        self.addCleanup(os.remove, path)
        for oid in (1, 2, 3):
            self.db.active[oid] = {**SESSIONS[oid], "main_file_path": path}
        calls = []

        def run(session):
            calls.append(session["order_id"])
            self.db.active.pop(session["order_id"], None)
            return {"ok": True, "main_file_path": path}

        orig_exec = run
        def run_then_touch(session):
            r = orig_exec(session)
            def touch():
                st = os.stat(path)
                os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns + 5_000_000_000))
            self._touch = touch
            return r
        after = lambda o, r: self._touch()
        # after_each 在記錄 mtime 之後執行 → 模擬其他人寫入
        result = batch_rollback.execute([1, 2, 3], confirm=True, rollback_one=run_then_touch,
                                        after_each=after, evaluator=lambda s: {"ok": True})
        self.assertEqual(calls, [3])
        self.assertIn("其他人寫入", result["failure"]["error"])


class BatchRollbackApiTests(unittest.TestCase):
    def setUp(self):
        import main
        self.client = TestClient(main.app)
        p = patch("app.routers.schedule.batch_rollback.db", FakeDb())
        p.start()
        self.addCleanup(p.stop)
        batch_rollback._reset_jobs_for_tests()
        self.addCleanup(batch_rollback._reset_jobs_for_tests)
        self.edit = patch("app.services.edit_auth.request_requires_edit_auth", return_value=False)

    def test_plan_endpoint_read_only(self):
        with patch("app.services.batch_rollback.evaluate_precise_rollback", return_value={"ok": True}), \
             patch("app.routers.schedule._precise_rollback_dispatch_session") as do_rb:
            resp = self.client.post("/api/schedule/rollback-batch/plan", json={"order_ids": [1, 3]})
        if resp.status_code in (401, 403):
            self.skipTest("edit auth required in this env")
        self.assertEqual(resp.status_code, 200, resp.text)
        self.assertEqual([o["order_id"] for o in resp.json()["orders"]], [3, 1])
        do_rb.assert_not_called()

    def _wait(self, job_id, timeout=10):
        deadline = time.time() + timeout
        while time.time() < deadline:
            resp = self.client.get(f"/api/schedule/rollback-batch/status/{job_id}")
            self.assertEqual(resp.status_code, 200, resp.text)
            if resp.json()["status"] != "running":
                return resp.json()
            time.sleep(0.02)
        self.fail("job did not finish")

    def test_execute_endpoint_starts_job_and_polls_to_completion(self):
        fake = FakeDb()
        with patch("app.routers.schedule.batch_rollback.db", fake), \
             patch("app.services.batch_rollback.evaluate_precise_rollback", return_value={"ok": True}), \
             patch("app.routers.schedule._precise_rollback_dispatch_session", return_value={"ok": True, "precise": {}}) as do_rb, \
             patch("app.routers.schedule.db.log_activity") as log_act, \
             patch("app.routers.schedule.db.get_active_merge_drafts", return_value=[{"order_id": 9}]), \
             patch("app.routers.schedule.rebuild_merge_drafts") as rebuild:
            resp = self.client.post("/api/schedule/rollback-batch/execute",
                                    json={"order_ids": [1, 2], "confirm": True})
            if resp.status_code in (401, 403):
                self.skipTest("edit auth required in this env")
            self.assertEqual(resp.status_code, 200, resp.text)
            body = resp.json()
            self.assertEqual((body["ok"], body["status"], body["total"]), (True, "running", 2))
            job = self._wait(body["job_id"])
        self.assertEqual(job["status"], "done")
        self.assertEqual([c.args[0]["order_id"] for c in do_rb.call_args_list], [2, 1])
        self.assertTrue(job["result"]["ok"])
        self.assertEqual(job["done"], 2)
        self.assertEqual([i["order_id"] for i in job["rolled_back"]], [2, 1])
        self.assertEqual(job["message"], "已退回 2 筆")
        rebuild.assert_called_once_with([9])
        self.assertIn("order_rollback_batch", [c.args[0] for c in log_act.call_args_list])
        latest = self.client.get("/api/schedule/rollback-batch/status/latest").json()
        self.assertEqual(latest["job_id"], body["job_id"])
        self.assertEqual(latest["status"], "done")

    def test_second_execute_while_running_409_and_progress(self):
        fake = FakeDb()
        gate = threading.Event()
        entered = threading.Event()

        def slow_rollback(session, backup_dir=None):
            entered.set()
            gate.wait(10)
            fake.active.pop(session["order_id"], None)
            return {"ok": True, "precise": {}}
        with patch("app.routers.schedule.batch_rollback.db", fake), \
             patch("app.services.batch_rollback.evaluate_precise_rollback", return_value={"ok": True}), \
             patch("app.routers.schedule._precise_rollback_dispatch_session", side_effect=slow_rollback), \
             patch("app.routers.schedule.db.log_activity"), \
             patch("app.routers.schedule.db.get_active_merge_drafts", return_value=[]):
            resp = self.client.post("/api/schedule/rollback-batch/execute",
                                    json={"order_ids": [1, 3], "confirm": True})
            if resp.status_code in (401, 403):
                self.skipTest("edit auth required in this env")
            job_id = resp.json()["job_id"]
            try:
                self.assertTrue(entered.wait(5))
                status = self.client.get(f"/api/schedule/rollback-batch/status/{job_id}").json()
                self.assertEqual(status["status"], "running")
                self.assertEqual(status["current"]["order_id"], 3)
                self.assertEqual(status["done"], 0)
                latest = self.client.get("/api/schedule/rollback-batch/status/latest").json()
                self.assertEqual((latest["job_id"], latest["status"]), (job_id, "running"))
                second = self.client.post("/api/schedule/rollback-batch/execute",
                                          json={"order_ids": [2], "confirm": True})
                self.assertEqual(second.status_code, 409, second.text)
                self.assertEqual(second.json()["detail"]["job_id"], job_id)
                self.assertIn("正在執行", second.json()["detail"]["message"])
            finally:
                gate.set()
            job = self._wait(job_id)
        self.assertEqual(job["status"], "done")
        self.assertEqual([i["order_id"] for i in job["rolled_back"]], [3, 1])

    def test_partial_failure_reported_in_job(self):
        fake = FakeDb()

        def rollback(session, backup_dir=None):
            if session["order_id"] == 2:
                raise PermissionError("locked")
            fake.active.pop(session["order_id"], None)
            return {"ok": True, "precise": {}}
        with patch("app.routers.schedule.batch_rollback.db", fake), \
             patch("app.services.batch_rollback.evaluate_precise_rollback", return_value={"ok": True}), \
             patch("app.routers.schedule._precise_rollback_dispatch_session", side_effect=rollback), \
             patch("app.routers.schedule.db.log_activity"), \
             patch("app.routers.schedule.db.get_active_merge_drafts", return_value=[]):
            resp = self.client.post("/api/schedule/rollback-batch/execute",
                                    json={"order_ids": [1, 2, 3], "confirm": True})
            if resp.status_code in (401, 403):
                self.skipTest("edit auth required in this env")
            job = self._wait(resp.json()["job_id"])
        self.assertEqual(job["status"], "done")
        self.assertFalse(job["ok"])
        self.assertEqual([i["order_id"] for i in job["rolled_back"]], [3])
        self.assertEqual([i["order_id"] for i in job["not_rolled_back"]], [2, 1])
        self.assertIn("鎖定", job["result"]["failure"]["error"])
        self.assertIn("剩下的已停止", job["message"])

    def test_blocked_while_inventory_count_is_active(self):
        with patch("main.get_inventory_count_lock", return_value={"id": 7, "status": "active"}), \
             patch("app.routers.schedule._precise_rollback_dispatch_session") as rollback:
            resp = self.client.post("/api/schedule/rollback-batch/execute", json={"order_ids": [1], "confirm": True})
        self.assertEqual(resp.status_code, 423)
        self.assertEqual(resp.json()["code"], "inventory_count_locked")
        self.assertIsNone(batch_rollback.get_latest_job())
        rollback.assert_not_called()

    def test_count_started_midway_stops_remaining_orders(self):
        fake = FakeDb()
        counting = []

        def rollback(session, backup_dir=None):
            fake.active.pop(session["order_id"], None)
            counting.append({"id": 7})  # 第一筆退到一半時有人開始盤點
            return {"ok": True, "precise": {}}

        with patch("app.routers.schedule.batch_rollback.db", fake), \
             patch("app.services.batch_rollback.evaluate_precise_rollback", return_value={"ok": True}), \
             patch("app.routers.schedule._precise_rollback_dispatch_session", side_effect=rollback), \
             patch("main.get_inventory_count_lock", return_value=None), \
             patch("app.routers.schedule.get_inventory_count_lock", side_effect=lambda: counting[0] if counting else None), \
             patch("app.routers.schedule.db.log_activity"), \
             patch("app.routers.schedule.db.get_active_merge_drafts", return_value=[]):
            resp = self.client.post("/api/schedule/rollback-batch/execute",
                                    json={"order_ids": [1, 2, 3], "confirm": True})
            job = self._wait(resp.json()["job_id"])
        self.assertEqual([i["order_id"] for i in job["rolled_back"]], [3])
        self.assertEqual([i["order_id"] for i in job["not_rolled_back"]], [2, 1])
        self.assertIn("盤點進行中", job["result"]["failure"]["error"])

    def test_unexpected_crash_marks_failed_with_done_and_not_done(self):
        class CrashDb(FakeDb):
            def get_active_dispatch_session(self, oid):
                if oid == 1 and 3 not in self.active:
                    raise RuntimeError("disk gone")
                return super().get_active_dispatch_session(oid)
        fake = CrashDb()

        def rollback(session, backup_dir=None):
            fake.active.pop(session["order_id"], None)
            return {"ok": True, "precise": {}}
        with patch("app.routers.schedule.batch_rollback.db", fake), \
             patch("app.services.batch_rollback.evaluate_precise_rollback", return_value={"ok": True}), \
             patch("app.routers.schedule._precise_rollback_dispatch_session", side_effect=rollback), \
             patch("app.routers.schedule.db.log_activity"):
            resp = self.client.post("/api/schedule/rollback-batch/execute",
                                    json={"order_ids": [1, 3], "confirm": True})
            if resp.status_code in (401, 403):
                self.skipTest("edit auth required in this env")
            job = self._wait(resp.json()["job_id"])
        self.assertEqual(job["status"], "failed")
        self.assertFalse(job["ok"])
        self.assertEqual([i["order_id"] for i in job["rolled_back"]], [3])
        self.assertEqual([i["order_id"] for i in job["not_rolled_back"]], [1])
        self.assertIn("disk gone", job["message"])
        self.assertEqual([i["order_id"] for i in job["result"]["rolled_back"]], [3])

    def test_full_restore_needed_without_ack_job_stops_before_anything(self):
        fake = FakeDb()
        with patch("app.routers.schedule.batch_rollback.db", fake), \
             patch("app.services.batch_rollback.evaluate_precise_rollback",
                   side_effect=lambda s: {"ok": s["order_id"] != 1, "reason": "x"}), \
             patch("app.routers.schedule._precise_rollback_dispatch_session") as do_rb:
            resp = self.client.post("/api/schedule/rollback-batch/execute",
                                    json={"order_ids": [1, 3], "confirm": True})
            if resp.status_code in (401, 403):
                self.skipTest("edit auth required in this env")
            job = self._wait(resp.json()["job_id"])
        do_rb.assert_not_called()
        self.assertFalse(job["result"]["executed"])
        self.assertTrue(job["result"]["stopped"])

    def test_invalid_orders_rejected_synchronously(self):
        with patch("app.routers.schedule._precise_rollback_dispatch_session") as do_rb:
            resp = self.client.post("/api/schedule/rollback-batch/execute",
                                    json={"order_ids": [1, 4], "confirm": True})
        if resp.status_code in (401, 403):
            self.skipTest("edit auth required in this env")
        self.assertEqual(resp.status_code, 400)
        self.assertIn("整批未執行", resp.json()["detail"])
        do_rb.assert_not_called()
        self.assertEqual(self.client.get("/api/schedule/rollback-batch/status/latest").json()["status"], "none")

    def test_status_unknown_job_404(self):
        resp = self.client.get("/api/schedule/rollback-batch/status/nope")
        if resp.status_code in (401, 403):
            self.skipTest("edit auth required in this env")
        self.assertEqual(resp.status_code, 404)

    def test_execute_without_confirm_400(self):
        with patch("app.routers.schedule._precise_rollback_dispatch_session") as do_rb:
            resp = self.client.post("/api/schedule/rollback-batch/execute", json={"order_ids": [1]})
        if resp.status_code in (401, 403):
            self.skipTest("edit auth required in this env")
        self.assertEqual(resp.status_code, 400)
        do_rb.assert_not_called()


class BatchRollbackFrontendTests(unittest.TestCase):
    def test_button_and_handler_present(self):
        from pathlib import Path
        root = Path(__file__).resolve().parents[1]
        html = (root / "static/index.html").read_text(encoding="utf-8")
        js = (root / "static/modules/schedule.js").read_text(encoding="utf-8")
        self.assertIn('id="btn-completed-rollback-selected"', html)
        self.assertIn("退回選取的單", html)
        self.assertIn("/api/schedule/rollback-batch/plan", js)
        self.assertIn("/api/schedule/rollback-batch/execute", js)
        self.assertIn("/api/schedule/rollback-batch/status/", js)
        self.assertIn("/api/schedule/rollback-batch/status/latest", js)
        self.assertIn("ROLLBACK_BATCH_POLL_MS = 2000", js)
        self.assertIn("需整檔還原", js)
        self.assertIn("acknowledge_full", js)


if __name__ == "__main__":
    unittest.main()
