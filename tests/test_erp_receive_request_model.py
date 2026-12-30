"""ErpReceiveRequest 與 /preview、/create 路由：前端送的 exch_rate 不可被 pydantic 丟掉。"""
import os
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient

from app.models import ErpReceiveRequest


# 與 static/modules/erp_receive.js buildBody() 送出的欄位一致
BODY = {
    "target": None,
    "rm_date": 20261109,
    "lines": [{"po_no": "PO-1", "row_no": 1, "qty": 3000, "price": 6.6}],
    "confirm": False,
    "confirm_repeat": True,  # 最近收過同一筆、使用者確認後 handleCreate() 才加
    "client_token": "tok",
    "update_cost": True,
    "exch_rate": 32.77,
    "entry_ccy": "NTD",
    "price_ntd": True,
}


class ErpReceiveRequestModelTests(unittest.TestCase):
    def test_model_keeps_every_field_frontend_sends(self):
        req = ErpReceiveRequest(**BODY).dict()
        self.assertEqual(set(req), set(BODY))
        self.assertEqual(set(req["lines"][0]), set(BODY["lines"][0]))
        self.assertEqual(req["exch_rate"], 32.77)
        self.assertEqual(req["entry_ccy"], "NTD")
        self.assertIs(req["price_ntd"], True)

    def test_exch_rate_defaults_to_none(self):
        self.assertIsNone(ErpReceiveRequest(lines=[]).dict()["exch_rate"])
        self.assertIsNone(ErpReceiveRequest(lines=[]).dict()["entry_ccy"])
        self.assertIs(ErpReceiveRequest(lines=[]).dict()["price_ntd"], False)

    def test_entry_ccy_usd_kept(self):
        # v2026.11.26.1：「使用幣別」下拉選 USD 時照送（沒選 = None，後端預設 NTD）
        req = ErpReceiveRequest(**{**BODY, "entry_ccy": "USD", "price_ntd": False, "exch_rate": None}).dict()
        self.assertEqual((req["entry_ccy"], req["exch_rate"]), ("USD", None))


class ErpReceiveRouteTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("PYTEST_CURRENT_TEST", "1")  # 繞過 edit_auth
        from main import app
        cls.client = TestClient(app)

    def test_preview_passes_exch_rate_to_service(self):
        seen = {}

        def fake_preview(req):
            seen.update(req)
            return {"ok": True}

        with patch("app.services.erp_receive.preview_receive", side_effect=fake_preview):
            res = self.client.post("/api/erp-receive/preview", json=BODY)
        self.assertEqual(res.status_code, 200, res.text)
        self.assertEqual(seen["exch_rate"], 32.77)
        self.assertEqual(seen["entry_ccy"], "NTD")
        self.assertIs(seen["price_ntd"], True)

    def test_create_passes_exch_rate_to_service(self):
        seen = {}

        def fake_create(req, actor, ip):
            seen.update(req)
            return {"ok": True}

        with patch("app.services.erp_receive.create_receive", side_effect=fake_create):
            res = self.client.post("/api/erp-receive/create", json={**BODY, "confirm": True})
        self.assertEqual(res.status_code, 200, res.text)
        self.assertEqual(seen["exch_rate"], 32.77)
        self.assertIs(seen["confirm"], True)
        self.assertEqual(seen["entry_ccy"], "NTD")
        self.assertIs(seen["price_ntd"], True)

    def test_old_client_without_entry_ccy_still_accepted(self):
        seen = {}

        def fake_preview(req):
            seen.update(req)
            return {"ok": True}

        body = {k: v for k, v in BODY.items() if k not in ("entry_ccy", "price_ntd")}
        with patch("app.services.erp_receive.preview_receive", side_effect=fake_preview):
            res = self.client.post("/api/erp-receive/preview", json=body)
        self.assertEqual(res.status_code, 200, res.text)
        self.assertIsNone(seen["entry_ccy"])
        self.assertIs(seen["price_ntd"], False)


if __name__ == "__main__":
    unittest.main()
