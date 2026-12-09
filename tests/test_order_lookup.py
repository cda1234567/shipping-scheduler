import sqlite3
import unittest
from contextlib import contextmanager
from unittest.mock import patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app import database as db
from app.models import CreateOrderRequest
from app.services import erp_stock
from app.services import order_lookup


class _FakeCursor:
    def __init__(self, conn):
        self.conn = conn

    def execute(self, sql, params=()):
        self.conn.executed.append((sql, params))
        if self.conn.error:
            raise self.conn.error

    def fetchall(self):
        return list(self.conn.rows)


class _FakeErpConn:
    def __init__(self, rows=(), error=None):
        self.rows = rows
        self.error = error
        self.executed = []
        self.closed = False
        self.rolled_back = False

    def cursor(self):
        return _FakeCursor(self)

    def rollback(self):
        self.rolled_back = True

    def close(self):
        self.closed = True


def _zh_row(bill_no="A5352000", ref="12345", item="PCB-A1109", desc="TEST 主板", qty=250, day=20270305):
    return (bill_no, ref, item, desc, qty, day)


class _DbCase(unittest.TestCase):
    def setUp(self):
        self.conn = sqlite3.connect(":memory:", check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(db._CREATE_SQL)

        @contextmanager
        def connection():
            try:
                yield self.conn
                self.conn.commit()
            except Exception:
                self.conn.rollback()
                raise

        self.patches = [patch.object(db, "get_conn", connection),
                        patch.object(db, "_get_bom_model_groups", return_value={})]
        for item in self.patches:
            item.start()

    def tearDown(self):
        for item in reversed(self.patches):
            item.stop()
        self.conn.close()

    def add_order(self, po="999", model="TEST", pcb="PCB-1", code="", status="pending", archived_at=""):
        row = db.create_manual_order(CreateOrderRequest(
            po_number=po, model=model, pcb=pcb, order_qty=10, delivery_date="2026-10-01", code=code).dict())
        self.conn.execute("UPDATE orders SET status=?, archived_at=? WHERE id=?", (status, archived_at, row["id"]))
        self.conn.commit()
        return row


class OrderLookupTests(_DbCase):
    def lookup(self, po="12345", model="TEST", erp=None):
        if erp is None:
            erp = patch.object(erp_stock, "_connect", side_effect=erp_stock.ErpNotConfigured("未設定"))
        with erp:
            return order_lookup.lookup_order_defaults(po, model)

    def test_site_only_single_pcb_is_filled(self):
        self.add_order(model=" test ", pcb="PCB-1", status="dispatched", archived_at="2026-01-01")
        self.add_order(model="TEST", pcb="PCB-1")
        result = self.lookup()
        self.assertEqual(result["pcb"], "PCB-1")
        self.assertEqual(result["pcb_source"], "site")
        self.assertEqual(result["pcb_candidates"], [{"pcb": "PCB-1", "source": "site"}])
        self.assertEqual(result["zh"]["matches"], [])
        self.assertTrue(any("正航未設定" in note for note in result["notes"]))

    def test_erp_single_match_fills_pcb_when_site_has_none(self):
        conn = _FakeErpConn(rows=[_zh_row(), _zh_row(item="OTHER", desc="TESTX 主板"), _zh_row(item="X-TAB")])
        result = self.lookup(erp=patch.object(erp_stock, "_connect", return_value=conn))
        self.assertEqual(result["pcb"], "PCB-A1109")
        self.assertEqual(result["pcb_source"], "zhenghang")
        self.assertEqual(result["zh"]["matches"], [{
            "bill_no": "A5352000", "ref": "12345", "item_no": "PCB-A1109", "description": "TEST 主板",
            "qty": 250.0, "onboard_day": "2027-03-05"}])
        self.assertTrue(conn.closed and conn.rolled_back)
        sql, params = conn.executed[0]
        self.assertTrue(sql.lstrip().upper().startswith("SELECT"))
        self.assertIn("m.Flag = 2", sql)
        self.assertEqual(params, ("12345", "12345-%", "TEST%"))

    def test_ambiguous_candidates_leave_pcb_empty(self):
        self.add_order(pcb="PCB-1")
        self.add_order(pcb="PCB-2")
        result = self.lookup()
        self.assertEqual(result["pcb"], "")
        self.assertEqual([c["pcb"] for c in result["pcb_candidates"]], ["PCB-1", "PCB-2"])
        # 網站 1 個、正航是另一個 → 衝突，不猜
        self.conn.execute("DELETE FROM orders WHERE pcb='PCB-2'")
        conn = _FakeErpConn(rows=[_zh_row(item="PCB-9")])
        result = self.lookup(erp=patch.object(erp_stock, "_connect", return_value=conn))
        self.assertEqual(result["pcb"], "")
        self.assertEqual(result["pcb_candidates"], [{"pcb": "PCB-1", "source": "site"},
                                                    {"pcb": "PCB-9", "source": "zhenghang"}])
        # 正航 2 個不同料號 → 不猜
        self.conn.execute("DELETE FROM orders")
        conn = _FakeErpConn(rows=[_zh_row(item="PCB-8"), _zh_row(item="PCB-9")])
        self.assertEqual(self.lookup(erp=patch.object(erp_stock, "_connect", return_value=conn))["pcb"], "")

    def test_site_and_erp_agree_is_filled(self):
        self.add_order(pcb="PCB-A1109")
        conn = _FakeErpConn(rows=[_zh_row()])
        result = self.lookup(erp=patch.object(erp_stock, "_connect", return_value=conn))
        self.assertEqual((result["pcb"], result["pcb_source"]), ("PCB-A1109", "site"))
        self.assertEqual(result["pcb_candidates"], [{"pcb": "PCB-A1109", "source": "site+zhenghang"}])

    def test_none_found(self):
        self.add_order(model="OTHER", pcb="PCB-1")
        result = self.lookup(erp=patch.object(erp_stock, "_connect", return_value=_FakeErpConn()))
        self.assertEqual((result["pcb"], result["pcb_candidates"]), ("", []))
        self.assertTrue(any("請自行輸入" in note for note in result["notes"]))

    def test_tab_excluded_everywhere(self):
        self.add_order(pcb="PCB-1-tab")
        conn = _FakeErpConn(rows=[_zh_row(item="PCB-2-TAB ")])
        result = self.lookup(erp=patch.object(erp_stock, "_connect", return_value=conn))
        self.assertEqual((result["pcb"], result["pcb_candidates"], result["zh"]["matches"]), ("", [], []))

    def test_erp_error_falls_back_to_site_data(self):
        self.add_order(pcb="PCB-1")
        conn = _FakeErpConn(error=RuntimeError("boom"))
        result = self.lookup(erp=patch.object(erp_stock, "_connect", return_value=conn))
        self.assertEqual(result["pcb"], "PCB-1")
        self.assertTrue(conn.closed and conn.rolled_back)
        self.assertTrue(any("正航查詢失敗" in note for note in result["notes"]))
        result = self.lookup(erp=patch.object(erp_stock, "_connect", side_effect=erp_stock.ErpUnavailable("無法連線 ERP")))
        self.assertEqual(result["pcb"], "PCB-1")

    def test_duplicates_exclude_cancelled(self):
        kept = self.add_order(po="12345", model="test", code="10-0")
        self.add_order(po="12345", model="TEST", status="cancelled")
        self.add_order(po="55555", model="TEST")
        result = self.lookup()
        self.assertEqual([d["id"] for d in result["duplicates"]], [kept["id"]])
        self.assertEqual(result["duplicates"][0]["code"], "10-0")

    def test_http_endpoint(self):
        from app.routers.schedule import router
        app = FastAPI()
        app.include_router(router, prefix="/api")
        self.add_order(pcb="PCB-1")
        with patch.object(erp_stock, "_connect", side_effect=erp_stock.ErpNotConfigured("未設定")), TestClient(app) as client:
            response = client.get("/api/schedule/orders/lookup", params={"po": "12345", "model": "TEST"})
        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertEqual(set(body), {"pcb", "pcb_source", "pcb_candidates", "zh", "duplicates", "notes"})
        self.assertEqual(body["pcb"], "PCB-1")


class MinimalCreateOrderTests(_DbCase):
    def test_four_fields_plus_pcb_fill_defaults(self):
        row = db.create_manual_order(CreateOrderRequest(
            po_number="12345", model="TEST", pcb="PCB-1", order_qty=250, delivery_date="2027-03-05").dict())
        self.assertEqual(row["code"], "")
        self.assertEqual(row["ship_date"], "2027-03-05")
        self.assertEqual(row["delivery_date"], "2027-03-05")
        self.assertEqual(row["balance_qty"], 250)
        self.assertEqual(row["remark"], "")
        self.assertEqual(row["insert_before_code"], "")
        self.assertEqual((row["status"], row["is_manual"]), ("pending", 1))

    def test_two_empty_code_orders_coexist_and_http(self):
        from app.routers.schedule import router
        app = FastAPI()
        app.include_router(router, prefix="/api")
        payload = {"po_number": "12345", "model": "TEST", "pcb": "PCB-1", "order_qty": 100, "delivery_date": "2027-03-05"}
        with TestClient(app) as client:
            first = client.post("/api/schedule/orders", json=payload)
            second = client.post("/api/schedule/orders", json=payload)
            self.assertEqual(client.post("/api/schedule/orders", json={**payload, "pcb": " "}).status_code, 422)
        self.assertEqual((first.status_code, second.status_code), (201, 201))
        self.assertEqual(first.json()["code"], "")
        self.assertEqual(second.json()["code"], "")

    def test_full_field_create_still_works(self):
        data = dict(code="10-0", po_number="12345", model="TEST", pcb="PCB", order_qty=100,
                    balance_qty=80, ship_date="2026-10-01", delivery_date="2026-09-25", remark="手填")
        row = db.create_manual_order(CreateOrderRequest(**data).dict())
        for key, value in data.items():
            self.assertEqual(row[key], value)
        with self.assertRaises(ValueError):
            db.create_manual_order(CreateOrderRequest(**data).dict())
        inserted = db.create_manual_order(CreateOrderRequest(**{**data, "insert_before_code": "10-0"}).dict())
        self.assertEqual(inserted["code"], "10-0")
        with self.assertRaises(ValueError):
            db.create_manual_order(CreateOrderRequest(**{**data, "code": "", "insert_before_code": "10-0"}).dict())


if __name__ == "__main__":
    unittest.main()
