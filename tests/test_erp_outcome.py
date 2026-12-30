"""開 Invoice、開採購單、缺料採購、一鍵調撥送出時斷線：查得出有沒有寫進正航，而且不會重複寫入。"""
from __future__ import annotations

import json
import sqlite3
import time
import unittest
from contextlib import contextmanager
from datetime import datetime, timedelta
from unittest.mock import patch

from app import database as db
from app.services import (
    erp_bill_exists, erp_invoice as inv, erp_purchase as ep, erp_transfer as et, po_duplicates, shortage_purchase as sp,
)
from app.services.erp_stock import ErpUnavailable
from tests.test_erp_invoice import InvoicePlanTests
from tests import test_erp_purchase as tp

REQ = tp.REQ
LOCKED = sqlite3.OperationalError("database is locked")


class Bills:
    """假正航：只記單號 → 明細列；commit 前的寫入在 staged。"""

    def __init__(self):
        self.saved, self.staged, self.lose, self.down = {}, {}, None, False

    def connect(self, *_):
        if self.down:
            raise ErpUnavailable("無法連線 ERP")
        return self

    def cursor(self):
        return self

    def execute(self, sql, params=()):
        self.rows = self.saved.get(params[0], [])

    def fetchall(self):
        return self.rows

    def commit(self):
        if self.lose != "rolled_back":
            self.saved.update(self.staged)
        self.staged = {}
        if self.lose:
            raise RuntimeError("connection lost")

    def rollback(self):
        self.staged = {}

    def close(self):
        pass


class MemoryDbCase(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 10, 28, 10, 0)
        self.conn = sqlite3.connect(":memory:", check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(db._CREATE_SQL)

        @contextmanager
        def temp_conn():
            yield self.conn
            self.conn.commit()

        self.erp = Bills()
        self.patch(db, "get_conn", temp_conn)
        self.patch(db, "local_now", lambda: self.now)
        self.patch(ep, "_connect_write", self.erp.connect)
        self.patch(ep, "_check_db_name", lambda *a: None)

    def patch(self, *args):
        p = patch.object(*args)
        p.start()
        self.addCleanup(p.stop)

    def statuses(self, table):
        return [r["status"] for r in self.conn.execute(f"SELECT status FROM {table} ORDER BY id")]


class InvoiceOutcomeTests(MemoryDbCase):
    def setUp(self):
        super().setUp()
        self.patch(inv, "local_now", lambda: self.now)
        self.patch(inv, "resolve_target", lambda t: ("CHIComp13", {}))
        self.patch(inv, "_load_context", lambda cur, target, req, lock: {
            **InvoicePlanTests._rate_ctx({"MO-1": 31.505, "MO-2": 32.0}), "req_exch_rate": req["exch_rate"]})
        self.patch(inv, "_load_rollup_state", lambda *a: None)
        self.patch(inv, "next_invoice_serial", lambda *a: len(self.erp.saved) + 1)
        self.patch(inv, "existing_numbers", lambda *a, **k: [])
        self.patch(inv, "_verify", lambda *a: {})
        self.patch(inv.er, "_execute_plan", lambda cur, plan: self.erp.staged.update(
            {plan["bill_no"]: [(l["sc_no"], l["sc_row"]) for l in plan["lines"]]}))

    def create(self, token="a", **kw):
        return inv.create_invoice({"inv_date": 20261028, "lines": [{"sc_no": "MO-1", "row_no": 1, "qty": 1000}],
                                   "client_token": token, **kw})

    def lose(self, how="written"):
        self.erp.lose = how
        with self.assertRaisesRegex(ErpUnavailable, "結果不確定"):
            self.create()
        self.erp.lose = None

    def test_lost_response_is_found_and_not_written_twice(self):
        self.lose()
        self.assertEqual(self.statuses(inv.TABLE), ["pending"])
        r = inv.check_invoice("a")
        self.assertEqual((r["status"], r["bill_no"]), ("written", "ST-2026001"))
        for key in ("target_label", "customer", "currency", "totals", "invoice_id"):  # 畫面要用
            self.assertTrue(r[key], key)
        self.now += timedelta(minutes=5)
        with self.assertRaises(ep.DuplicateSubmitError):
            self.create()

    def test_resend_with_new_token_asks_first_even_without_check(self):
        self.lose()
        self.now += timedelta(hours=20)
        with self.assertRaises(inv.InvoiceRepeatWarning) as cm:
            self.create("b", exch_rate=31)
        self.assertEqual([(i["bill_no"], i["sc_no"], i["row_no"]) for i in cm.exception.items], [("ST-2026001", "MO-1", 1)])
        self.assertEqual(len(self.erp.saved), 1)
        self.assertEqual(self.create("b", exch_rate=31, confirm_repeat=True)["bill_no"], "ST-2026002")

    def test_confirmed_repeat_still_asks_about_a_bill_just_found(self):
        self.lose()
        with self.assertRaises(inv.InvoiceRepeatWarning):
            self.create("b", exch_rate=31, confirm_repeat=True)

    def test_rolled_back_can_be_sent_again(self):
        self.lose("rolled_back")
        self.assertEqual(inv.check_invoice("a")["status"], "not_written")
        self.assertEqual(self.create()["bill_no"], "ST-2026001")
        self.assertEqual(self.statuses(inv.TABLE), ["error", "ok"])

    def test_number_used_by_someone_else_is_not_ours(self):
        self.lose("rolled_back")
        self.erp.saved["ST-2026001"] = [("MO-9", 1)]
        self.assertEqual(inv.check_invoice("a")["status"], "not_written")

    def test_nothing_is_decided_or_written_while_erp_is_down(self):
        self.lose()
        self.erp.down = True
        with self.assertRaises(ErpUnavailable):
            inv.check_invoice("a")
        with self.assertRaises(ErpUnavailable):
            self.create("b")
        self.assertEqual(self.statuses(inv.TABLE), ["pending"])

    def test_local_failure_after_commit_is_still_success(self):
        with patch.object(db, "finish_erp_attempt", side_effect=LOCKED), patch.object(db, "log_activity", side_effect=LOCKED):
            self.assertTrue(self.create()["ok"])
        self.assertEqual(inv.check_invoice("a")["status"], "written")

    def test_local_failure_before_commit_writes_nothing(self):
        with patch.object(db, "add_erp_invoice", side_effect=LOCKED), self.assertRaisesRegex(ErpUnavailable, "已 rollback"):
            self.create()
        self.assertEqual(self.erp.saved, {})
        self.assertEqual(inv.check_invoice("a"), {"status": "not_written", "error": ""})

    def test_running_while_still_writing(self):
        seen = []
        with patch.object(inv, "_verify", lambda *a: seen.append(inv.check_invoice("a")["status"]) or {}):
            self.create()
        self.assertEqual(seen, ["running"])

    def test_token_is_required(self):
        with self.assertRaises(inv.InvoiceValidationError):
            inv.check_invoice(" ")


class PurchaseOutcomeTests(tp.WriteFlowCase):
    def setUp(self):
        super().setUp()
        self.now = datetime(2026, 10, 29, 10, 0)
        self.bills, self.erp_down = {}, False

        def line_keys(target, numbers):
            if self.erp_down:
                return None
            return {(n, *line) for n in numbers for line in self.bills.get(n, ())}

        for p in (patch.object(erp_bill_exists, "po_line_keys", line_keys), patch.object(ep, "local_now", lambda: self.now),
                  patch.object(db, "local_now", lambda: self.now), patch.object(po_duplicates, "local_now", lambda: self.now)):
            p.start()
            self.addCleanup(p.stop)
        self.how = None
        self.tgt.commit = self.commit

    def commit(self):
        main = next(i[1] for i in self.tgt.inserted if i[0] == "ordBillMain")
        if self.how != "rolled_back":
            self.bills[main["BillNO"]] = {("P0175", i[1]["ProdID"]) for i in self.tgt.inserted if i[0] == "ordBillSub"}
            self.tgt.max_bill = main["BillNO"]
        self.tgt.inserted.clear()
        if self.how:
            raise RuntimeError("connection lost")

    def create(self, token="a", **kw):
        return ep.create_po({**REQ, "confirm": True, "client_token": token, **kw})

    def lose(self, how="written", **kw):
        self.how = how
        with self.assertRaisesRegex(ErpUnavailable, "結果不確定"):
            self.create(**kw)
        self.how = None

    def statuses(self):
        return [r["status"] for r in self.conn.execute("SELECT status FROM erp_purchase_orders ORDER BY id")]

    def test_lost_response_is_found_with_order_allocations(self):
        self.conn.execute("INSERT INTO orders(id, code, model, status) VALUES(7, '10-9', 'M', 'dispatched')")
        line = {**REQ["lines"][0], "allocations": [{"order_id": 7, "qty": 10, "kind": "order"}]}
        self.lose(lines=[line], alloc_source="shortage_po")
        self.assertEqual(db.get_po_line_allocations(), [])  # 還不確定，不能影響缺料計算
        r = ep.check_po("a")
        self.assertEqual((r["status"], r["bill_no"], r["supplier"]["id"], r["totals"]["total"], r["currency"]),
                         ("written", "PO-20261029001", "P0175", 105.0, "NTD"))
        saved, = db.get_po_line_allocations()
        self.assertEqual((saved["order_id"], saved["source"], saved["bill_no"]), (7, "shortage_po", "PO-20261029001"))

    def test_resend_next_day_asks_even_if_duplicates_were_allowed(self):
        self.lose()
        self.now += timedelta(days=1)
        with self.assertRaises(ep.DuplicateWarning) as cm:
            self.create("b", allow_duplicate=True)  # 確認時還沒看過斷線那張
        self.assertEqual(cm.exception.items[0]["matches"][0]["bill_no"], "PO-20261029001")
        self.assertEqual(len(self.bills), 1)
        self.assertTrue(self.create("b", allow_duplicate=True)["ok"])

    def test_lost_bill_found_weeks_later_still_asks(self):
        self.lose()
        self.now += timedelta(days=20)
        with self.assertRaises(ep.DuplicateWarning):
            self.create("b")
        self.assertEqual(len(self.bills), 1)

    def test_another_request_settling_a_just_written_bill_keeps_one_allocation(self):
        """A 已 commit、還沒改成 ok 時，B 先查到並補存分配；分配不可變兩份（缺料採購會多買）。"""
        self.conn.execute("INSERT INTO orders(id, code, model, status) VALUES(7, '10-9', 'M', 'dispatched')")
        line = {**REQ["lines"][0], "allocations": [{"order_id": 7, "qty": 10, "kind": "order"}]}
        finish = ep._finish_written

        def settle_first(*args):
            ep.settle_pending("CHIComp01")
            finish(*args)

        with patch.object(ep, "_finish_written", settle_first):
            self.create(lines=[line], alloc_source="shortage_po")
        self.assertEqual([(a["qty"], a["source"]) for a in db.get_po_line_allocations()], [(10, "shortage_po")])

    def test_manual_repeat_warning_covers_three_days(self):
        self.create()
        self.now += timedelta(days=3)
        with self.assertRaises(ep.DuplicateWarning):
            self.create("b")
        self.now += timedelta(days=1)
        self.assertTrue(self.create("b")["ok"])

    def test_same_submission_is_never_written_twice(self):
        self.create()
        self.now += timedelta(hours=1)
        with self.assertRaisesRegex(ep.DuplicateSubmitError, "PO-20261029001"):
            self.create(allow_duplicate=True)

    def test_rolled_back_can_be_sent_again(self):
        self.lose("rolled_back")
        self.assertEqual(ep.check_po("a")["status"], "not_written")
        self.assertTrue(self.create("b")["ok"])
        self.assertEqual(self.statuses(), ["error", "ok"])

    def test_nothing_is_decided_or_written_while_erp_is_down(self):
        self.lose()
        self.erp_down = True
        for action in (lambda: ep.check_po("a"), lambda: self.create("b", allow_duplicate=True)):
            with self.assertRaises(ErpUnavailable):
                action()
        self.assertEqual(self.statuses(), ["pending"])

    def test_local_failure_after_commit_is_still_success(self):
        with patch.object(db, "finish_erp_attempt", side_effect=LOCKED), patch.object(db, "log_activity", side_effect=LOCKED):
            self.assertTrue(self.create()["ok"])
        self.assertEqual(ep.check_po("a")["status"], "written")

    def test_shortage_batch_reports_each_bill(self):
        groups = [REQ, {**REQ, "supplier_id": "P0999"}]
        self.assertEqual({r["error"] for r in sp.check_many(groups, "t")["results"]}, {"送出時連線中斷，沒有寫進正航"})
        self.how = "written"
        with patch.object(ep, "get_target", lambda kind="": "CHIComp01"):
            results = sp.create_many(groups[:1], token="t")
        self.assertEqual([(r["ok"], r["pending"]) for r in results], [(False, True)])  # 前端據此接著查證
        r = sp.check_many(groups, "t")
        self.assertEqual(r["status"], "not_written")
        first, second = r["results"]
        self.assertEqual((first["ok"], first["bill_no"], first["supplier_id"], first["lines"][0]["part_number"]),
                         (True, "PO-20261029001", "P0175", "AC-40838B"))
        self.assertEqual((second["ok"], second["supplier_id"], second["part_numbers"]), (False, "P0999", ["AC-40838B"]))
        self.assertEqual(sp.check_many(groups[:1], "t")["status"], "written")

    def test_shortage_check_counts_same_part_split_by_currency(self):
        self.how = "written"
        with patch.object(ep, "get_target", lambda kind="": "CHIComp01"):
            sp.create_many([REQ], token="t")
        r = sp.check_many([REQ, {**REQ, "currency": "USD"}], "t")
        self.assertEqual((r["status"], [x["ok"] for x in r["results"]]), ("not_written", [True, False]))

    def test_shortage_check_is_running_until_whole_batch_ends(self):
        po_duplicates.claim(sp.token_key("t"))
        self.addCleanup(po_duplicates.release, sp.token_key("t"))
        self.assertEqual(sp.check_many([REQ], "t"), {"status": "running"})


for _name in [n for n in vars(tp.WriteFlowCase) if n.startswith("test_")]:
    setattr(PurchaseOutcomeTests, _name, None)  # 只借用假正航，不重跑原本的測試


class TransferOutcomeTests(MemoryDbCase):
    def setUp(self):
        super().setUp()
        self.patch(et, "resolve_target", lambda: ("CHIComp13", {}))
        self.patch(et, "plan", lambda cur, target, lock=False: self.plan())
        self.patch(et, "execute_bill", self.execute_bill)
        self.patch(et, "_PREVIEWS", {})
        self.patch(et.pending, "main_batch_models", lambda: {})

    def plan(self):
        done = {r["batch_key"]: r for r in db.successful_erp_transfers("CHIComp13")}
        return {"target": "CHIComp13", "date": 20261028, "batches": [
            {"key": k, "code": k, "already": done.get(k), "rows": [{"part": f"P-{k}", "pending": 5, "transfer": 5, "cost": 1}]}
            for k in ("A", "B")]}

    def execute_bill(self, cur, target, batch, today, **kw):
        number = f"RM-{today}{len(self.erp.saved) + 1:03d}"
        self.erp.staged[number] = [(r["part"],) for r in batch["rows"]]
        return {"move_no": number, "move_date": today, "sum_qty": 5,
                "lines_json": json.dumps([{"part": r["part"], "qty": 5} for r in batch["rows"]])}

    def request(self, *keys):
        return {"batches": list(keys), "client_token": "t", "preview_token": et.preview()["preview_token"]}

    def lose(self, how="written"):
        req = self.request("A", "B")
        self.erp.lose = how
        r = et.create(req)
        self.erp.lose = None
        self.assertEqual([(x["batch_key"], x["ok"], x["pending"]) for x in r["results"]], [("A", False, True)])
        self.assertEqual(r["stopped"], ["B"])
        return req

    def test_lost_response_is_found_per_batch(self):
        r = et.check(self.lose())
        self.assertEqual(r["status"], "not_written")
        self.assertEqual([(x["batch_key"], x["ok"], x.get("move_no")) for x in r["results"]],
                         [("A", True, "RM-20261028001"), ("B", False, None)])

    def test_preview_marks_the_lost_batch_as_done(self):
        req = self.lose()
        self.assertEqual([bool(b["already"]) for b in et.preview()["batches"]], [True, False])
        with self.assertRaisesRegex(ep.DuplicateSubmitError, "RM-20261028001"):
            et.create({**req, "client_token": "new"})
        self.assertEqual(len(self.erp.saved), 1)

    def test_bill_partly_edited_in_erp_is_still_ours(self):
        two = [("P-A",), ("P-X",)]
        with patch.object(et, "execute_bill", lambda cur, target, batch, today, **kw: self.erp.staged.update({"RM-1": two}) or {
                "move_no": "RM-1", "lines_json": json.dumps([{"part": p, "qty": 5} for p, in two])}):
            req = self.lose()
        self.erp.saved["RM-1"] = [("P-A",)]
        self.assertTrue(et.check(req)["results"][0]["ok"])

    def test_rolled_back_batch_can_be_sent_again(self):
        self.assertFalse(any(x["ok"] for x in et.check(self.lose("rolled_back"))["results"]))
        r = et.create({**self.request("A", "B"), "client_token": "new"})
        self.assertEqual([x["move_no"] for x in r["results"]], ["RM-20261028001", "RM-20261028002"])
        self.assertEqual(self.statuses(et.TABLE), ["error", "ok", "ok"])

    def test_number_used_by_someone_else_is_not_ours(self):
        req = self.lose("rolled_back")
        self.erp.saved["RM-20261028001"] = [("OTHER",)]
        self.assertFalse(et.check(req)["results"][0]["ok"])

    def test_nothing_is_decided_while_erp_is_down(self):
        req = self.lose()
        self.erp.down = True
        with self.assertRaises(ErpUnavailable):
            et.check(req)
        with self.assertRaises(ErpUnavailable):
            et.create(req)
        self.assertEqual(self.statuses(et.TABLE), ["pending"])

    def test_local_failure_after_commit_is_still_success(self):
        req = self.request("A")
        with patch.object(db, "finish_erp_attempt", side_effect=LOCKED):
            self.assertTrue(et.create(req)["results"][0]["ok"])
        self.assertEqual(et.check(req)["status"], "written")


class RouteTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from fastapi.testclient import TestClient
        from main import app
        cls.client = TestClient(app)

    def test_check_routes(self):
        with patch.object(inv, "check_invoice", return_value={"status": "running"}) as m:
            self.assertEqual(self.client.post("/api/erp-invoice/check", json={"client_token": "t"}).json(), {"status": "running"})
            m.assert_called_once_with("t")
        with patch.object(ep, "check_po", side_effect=ErpUnavailable("連不上")):
            self.assertEqual(self.client.post("/api/erp/po/check", json={"client_token": "t"}).status_code, 503)
        body = {"groups": [REQ], "order_ids": [], "confirm": True, "client_token": "t"}
        with patch.object(sp, "check_many", return_value={"status": "running"}) as m:
            self.assertEqual(self.client.post("/api/shortage-po/check", json=body).status_code, 200)
            self.assertEqual(m.call_args.args[1], "t")
        with patch.object(et, "check", side_effect=ErpUnavailable("連不上")):
            self.assertEqual(self.client.post("/api/shortage-po/transfer/check", json={"batches": ["A"]}).status_code, 503)

    def test_invoice_repeat_warning_is_not_an_error(self):
        with patch.object(inv, "create_invoice", side_effect=inv.InvoiceRepeatWarning([{"bill_no": "ST-1"}])):
            r = self.client.post("/api/erp-invoice/create", json={"lines": []})
        self.assertEqual((r.status_code, r.json()), (200, {"ok": False, "repeat_warning": [{"bill_no": "ST-1"}]}))


if __name__ == "__main__":
    unittest.main()
