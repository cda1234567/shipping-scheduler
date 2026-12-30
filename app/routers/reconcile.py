from __future__ import annotations

import json
import logging
import re
from pathlib import Path
from typing import Annotated
from uuid import uuid4

from fastapi import APIRouter, File, Form, HTTPException, UploadFile
from pydantic import BaseModel

from .. import database as db
from ..config import DATA_DIR
from ..models import InventoryCountCancelRequest, InventoryCountStartRequest
from ..services.main_file_lock import serialized_main_file_write
from ..services.st_reconcile import (
    StaleReconcilePreviewError,
    build_st_reconcile_preview,
    commit_st_reconcile_stop_loss,
    normalize_reconcile_part_mappings,
    resolve_cutoff_batch,
)

# 端點都用 def（在工作執行緒跑）：讀寫主檔要好幾秒，用 async def 會卡住整個網站。
# 提交、取消、復原再加主檔鎖，和寫主檔、改儲存格排隊，也避免同一次盤點連送兩次。
# 開始盤點不能排隊：要立刻生效，等待期間才不會有新的庫存異動進來。
router = APIRouter()
log = logging.getLogger(__name__)

RECONCILE_UPLOAD_DIR = DATA_DIR / "st_reconcile"
RECONCILE_UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
MAX_RECONCILE_UPLOAD_BYTES = 10 * 1024 * 1024
CUTOFF_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _format_batch_label(option: dict) -> str:
    stamp = str(option.get("dispatched_at") or "").replace("T", " ")[:16]
    return f"{option.get('code')}（{stamp} 發料）" if stamp else str(option.get("code") or "")


def _resolve_cutoff(cutoff_date: str | None, cutoff_batch_code: str | None) -> tuple[str, str]:
    """回傳 (cutoff_text, batch_label)。批次優先；否則沿用日期。"""
    batch = str(cutoff_batch_code or "").strip()
    if batch:
        try:
            option = resolve_cutoff_batch(batch)
        except ValueError as error:
            raise HTTPException(400, str(error)) from error
        return str(option.get("cutoff_at") or option["dispatched_at"]), str(option["code"])
    text = str(cutoff_date or "").strip()
    if not text:
        raise HTTPException(400, "請選擇停損批次或輸入盤點截止日")
    if not CUTOFF_DATE_RE.fullmatch(text):
        raise HTTPException(400, "盤點截止日格式需為 YYYY-MM-DD")
    return text, ""


@router.get("/reconcile/st/cutoff-options")
def get_st_reconcile_cutoff_options():
    options = db.get_st_reconcile_cutoff_batch_options()
    return {
        "options": [
            {
                "code": option["code"],
                "dispatched_at": option["dispatched_at"],
                "label": _format_batch_label(option),
            }
            for option in options
        ]
    }


@router.get("/reconcile/st/session")
def get_st_inventory_count_session():
    return {"active": db.get_active_inventory_count_session("st")}


@router.post("/reconcile/st/session/start")
def start_st_inventory_count_session(req: InventoryCountStartRequest):
    cutoff_text, batch_label = _resolve_cutoff(req.cutoff_date, req.cutoff_batch_code)
    existing = db.get_active_inventory_count_session("st")
    if existing:
        if str(existing.get("cutoff_at") or "") == cutoff_text:
            return {"ok": True, "session": existing}
        raise HTTPException(409, "已有盤點正在進行，請先完成或取消後再開始新的盤點")
    session = db.start_inventory_count_session(
        cutoff_at=cutoff_text,
        cutoff_code=batch_label,
        scope="st",
    )
    if str(session.get("cutoff_at") or "") != cutoff_text:  # 剛好有人同時開始了另一個截止點
        raise HTTPException(409, "已有盤點正在進行，請先完成或取消後再開始新的盤點")
    db.log_activity("inventory_count_started", f"盤點開始，截止點 {batch_label or cutoff_text}")
    return {"ok": True, "session": session}


@router.post("/reconcile/st/session/cancel")
@serialized_main_file_write
def cancel_st_inventory_count_session(req: InventoryCountCancelRequest | None = None):
    """只取消畫面上那一次盤點；沒取消成時回傳它現在的狀態，讓畫面說明實際結果。"""
    session = db.get_active_inventory_count_session("st")
    wanted = req.session_id if req else None
    if not session or (wanted is not None and int(session["id"]) != wanted):
        status = db.get_inventory_count_session_status(wanted) if wanted is not None else ""
        return {"ok": True, "cancelled": False, "status": status}
    cancelled = db.finish_inventory_count_session(int(session["id"]), status="cancelled")
    if cancelled:
        db.log_activity("inventory_count_cancelled", f"取消盤點 #{session['id']}")
    return {"ok": True, "cancelled": cancelled}


def _normalize_part_numbers(values: list[str] | None) -> list[str] | None:
    if values is None:
        return None
    normalized = [
        part
        for value in values
        for part in [str(value or "").strip().upper()]
        if part and part != "[]"
    ]
    return list(dict.fromkeys(normalized))


def _parse_part_mappings(value: str) -> dict[str, str]:
    def unique_object(pairs):
        result = {}
        for source, target in pairs:
            if source in result:
                raise ValueError(f'原料號 {source} 有重複的料號對應')
            result[source] = target
        return result

    try:
        parsed = json.loads(value, object_pairs_hook=unique_object)
        if not isinstance(parsed, dict):
            raise ValueError('料號對應需為原料號與主檔料號的對照表')
        return normalize_reconcile_part_mappings(parsed)
    except (json.JSONDecodeError, TypeError, RecursionError) as error:
        raise HTTPException(400, '料號對應格式錯誤，請重新選擇料號後試算') from error
    except ValueError as error:
        raise HTTPException(400, f'料號對應格式錯誤：{error}') from error


@router.post("/reconcile/st/preview")
def preview_st_reconcile(
    cutoff_date: str | None = Form(None),
    cutoff_batch_code: str | None = Form(None),
    file: UploadFile = File(...),
    part_mappings: Annotated[str, Form()] = "{}",
):
    mappings = _parse_part_mappings(part_mappings)
    ext = Path(file.filename or "").suffix.lower()
    if ext not in {".xlsx", ".xls", ".xlsm"}:
        raise HTTPException(400, "盤點對帳只支援 xlsx / xls / xlsm")
    cutoff_text, batch_label = _resolve_cutoff(cutoff_date, cutoff_batch_code)

    content = file.file.read(MAX_RECONCILE_UPLOAD_BYTES + 1)
    if len(content) > MAX_RECONCILE_UPLOAD_BYTES:
        raise HTTPException(400, "盤點檔案超過 10MB，請縮小後再上傳")

    temp_path = RECONCILE_UPLOAD_DIR / f"preview_{uuid4().hex}{ext}"
    try:
        temp_path.write_bytes(content)
        return build_st_reconcile_preview(str(temp_path), cutoff_text,
                                          cutoff_batch_code=batch_label, source_filename=file.filename or '',
                                          part_mappings=mappings)
    except ValueError as error:
        raise HTTPException(400, str(error)) from error
    except Exception as error:
        raise HTTPException(400, f"盤點對帳試算失敗：{error}") from error
    finally:
        temp_path.unlink(missing_ok=True)


@router.post("/reconcile/st/commit")
@serialized_main_file_write
def commit_st_reconcile(
    cutoff_date: str | None = Form(None),
    cutoff_batch_code: str | None = Form(None),
    file: UploadFile = File(...),
    part_numbers: list[str] | None = Form(None),
    preview_token: str = Form(""),
    part_mappings: Annotated[str, Form()] = "{}",
):
    mappings = _parse_part_mappings(part_mappings)
    ext = Path(file.filename or "").suffix.lower()
    if ext not in {".xlsx", ".xls", ".xlsm"}:
        raise HTTPException(400, "盤點對帳只支援 xlsx / xls / xlsm")
    cutoff_text, batch_label = _resolve_cutoff(cutoff_date, cutoff_batch_code)
    active_session = db.get_active_inventory_count_session("st")
    if not active_session:
        raise HTTPException(409, "請先開始盤點並鎖定庫存，再建立停損點")
    if str(active_session.get("cutoff_at") or "") != cutoff_text:
        raise HTTPException(400, "盤點截止點與目前鎖定的盤點工作階段不一致")
    selected_parts = _normalize_part_numbers(part_numbers)
    if batch_label and not selected_parts:
        raise HTTPException(400, "請至少勾選 1 支料號再寫入主檔")
    if batch_label and not str(preview_token or "").strip():
        raise HTTPException(409, "找不到本次試算憑證，請重新試算後再按確認")

    content = file.file.read(MAX_RECONCILE_UPLOAD_BYTES + 1)
    if len(content) > MAX_RECONCILE_UPLOAD_BYTES:
        raise HTTPException(400, "盤點檔案超過 10MB，請縮小後再上傳")
    if part_numbers is not None and not selected_parts:
        raise HTTPException(400, "請至少勾選 1 支料號再建立停損點")

    temp_path = RECONCILE_UPLOAD_DIR / f"commit_{uuid4().hex}{ext}"
    try:
        temp_path.write_bytes(content)
        result = commit_st_reconcile_stop_loss(
            str(temp_path),
            cutoff_text,
            source_filename=file.filename or "",
            part_numbers=selected_parts,
            cutoff_label=batch_label,
            preview_token=preview_token,
            part_mappings=mappings,
        )
        if not result.get("session_completed"):
            db.finish_inventory_count_session(
                int(active_session["id"]),
                status="completed",
                alignment_id=int(result["summary"]["alignment_id"]),
                source_filename=file.filename or "",
            )
        try:
            db.log_activity(
                "inventory_count_completed",
                f"盤點 #{active_session['id']} 完成，對齊 {result['summary']['part_count']} 支料",
            )
        except Exception:
            log.exception("inventory count completed but activity log failed")
        return result
    except StaleReconcilePreviewError as error:
        raise HTTPException(409, str(error)) from error
    except ValueError as error:
        raise HTTPException(400, str(error)) from error
    except Exception as error:
        raise HTTPException(400, f"盤點停損點提交失敗：{error}") from error
    finally:
        temp_path.unlink(missing_ok=True)


class CountUndoRequest(BaseModel):
    token: str


@router.get('/reconcile/st/count-undo')
def get_count_undo_options():
    from ..services.count_undo import list_count_undo
    return list_count_undo()


@router.get('/reconcile/st/count-undo/{session_id}/backup')
def download_count_backup(session_id: int):
    from fastapi.responses import FileResponse
    from ..services.count_undo import count_undo_backup
    try:
        path = count_undo_backup(session_id)
        return FileResponse(path, filename=path.name)
    except ValueError as error:
        raise HTTPException(400, str(error)) from error


@router.post('/reconcile/st/count-undo/{session_id}')
@serialized_main_file_write
def undo_inventory_count(session_id: int, req: CountUndoRequest):
    from ..services.count_undo import undo_main_count
    try:
        return undo_main_count(session_id, req.token)
    except ValueError as error:
        raise HTTPException(409, str(error)) from error
