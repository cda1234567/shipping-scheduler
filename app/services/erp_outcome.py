"""寫入正航的結果查證（開 Invoice、開採購單、一鍵調撥共用）。

commit 前一刻先存一筆待確認（pending）的本機紀錄，內含單號；commit 成功後改成 ok。
斷線或網站重啟後，照單號到正航核對，把 pending 改成 ok 或 error。做法與一次收料（erp_receive）相同。
"""
from __future__ import annotations

import logging
from typing import Any, Callable, Dict

from .. import database as db
from . import po_duplicates

logger = logging.getLogger(__name__)

NOT_WRITTEN = "送出時連線中斷，沒有寫進正航"
UNCERTAIN = "結果不確定"  # commit 回應遺失時錯誤訊息一定含這幾個字，前端據此改走查證

Row = Dict[str, Any]


def quietly(func: Callable[..., Any], *args: Any) -> None:
    """正航寫完後的本機紀錄失敗只寫 log，不可蓋掉正航的結果。"""
    try:
        func(*args)
    except Exception:
        logger.exception("正航單據的本機紀錄失敗：%s", getattr(func, "__name__", func))


def finish(table: str, row: Row, written: bool) -> Row:
    """依正航查證結果結束一筆待確認紀錄，回傳更新後的紀錄。first = 是這次改的，不是別的請求先查清的。"""
    status, error = ("ok", "") if written else ("error", NOT_WRITTEN)
    first = db.finish_erp_attempt(table, row["id"], status, error)
    return {**row, "status": status, "error": error, "first": first}


def check(table: str, token: str, claim_key: str, settle: Callable[[Row], Row]) -> Dict[str, Any]:
    """查一次送出的結果：running / written（附 row）/ not_written。settle 查不到正航要丟例外，不可當成沒寫入。"""
    if po_duplicates.is_inflight(claim_key):
        return {"status": "running"}
    rows = db.list_erp_attempts(table, token)
    row = next((r for s in ("ok", "pending") for r in rows if r["status"] == s), rows[0] if rows else None)
    if po_duplicates.is_inflight(claim_key):
        return {"status": "running"}
    if row and row["status"] == "pending":
        row = settle(row)
    if row and row["status"] == "ok":
        return {"status": "written", "row": row}
    return {"status": "not_written", "error": row["error"] if row else ""}  # 沒有紀錄 = 沒走到 commit
