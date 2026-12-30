from __future__ import annotations

import re
from functools import wraps
from typing import Callable, TypeVar

from fastapi import HTTPException

from .. import database as db
from .main_file_lock import hold_main_file_lock

_T = TypeVar("_T")


INVENTORY_COUNT_LOCKED_MESSAGE = (
    "盤點進行中，庫存異動已暫停。請先完成或取消盤點後再操作。"
)

_SCHEDULE_DYNAMIC_RE = re.compile(
    r"^/api/schedule/(?:orders/\d+/(?:dispatch|rollback)|drafts/\d+/commit|completed/\d+/code)$"
)


def is_inventory_mutation_request(method: str, path: str) -> bool:
    verb = str(method or "").upper()
    normalized_path = str(path or "").rstrip("/")
    if verb not in {"POST", "PUT", "PATCH", "DELETE"}:
        return False

    if normalized_path in {
        "/api/main-file/upload",
        "/api/main-file/rollover",
        "/api/main-file/snapshot",
        "/api/main-file/cell",
        "/api/main-file/vendor",
        "/api/system/db-backups/restore",
        "/api/system/st-inventory/upload",
        "/api/system/st-inventory/erp-sync",
        "/api/schedule/batch-dispatch",
        "/api/schedule/rollback-batch/execute",
        "/api/schedule/update-and-commit-drafts",
        "/api/schedule/supplement-part",
    }:
        return True
    if _SCHEDULE_DYNAMIC_RE.fullmatch(normalized_path):
        return True

    if normalized_path.startswith("/api/defectives"):
        if verb == "DELETE":
            return True
        safe_preview_suffixes = ("/preview", "-preview")
        return verb == "POST" and not normalized_path.endswith(safe_preview_suffixes)
    return False


def get_inventory_count_lock() -> dict | None:
    return db.get_active_inventory_count_session("st")


def main_file_write_unless_counting(func: Callable[..., _T]) -> Callable[..., _T]:
    """會改庫存的寫入：拿到主檔鎖後再查一次盤點，盤點中就不寫。

    main.py 只在請求進來時檢查；排隊等主檔的期間可能有人開始盤點。
    只在最外層檢查：已經開始的寫入要做完（或完整還原），不能停在一半。
    """

    @wraps(func)
    def wrapped(*args, **kwargs):
        with hold_main_file_lock() as outermost:
            if outermost and get_inventory_count_lock():
                raise HTTPException(423, INVENTORY_COUNT_LOCKED_MESSAGE)
            return func(*args, **kwargs)

    return wrapped
