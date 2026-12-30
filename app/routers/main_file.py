from __future__ import annotations

import io
import json
import os
import threading
import uuid
from datetime import date, datetime, time, timedelta
from pathlib import Path
from urllib.parse import quote

import hashlib

import openpyxl
from fastapi import APIRouter, File, HTTPException, Request, Response, UploadFile
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from starlette.concurrency import run_in_threadpool
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter
from openpyxl.utils.datetime import to_excel
from pydantic import BaseModel, Field

from .. import database as db
from ..config import BACKUP_DIR, MAIN_FILE_DIR
from ..services.server_downloads import maybe_server_save_bytes_response, maybe_server_save_response
from ..models import UpdateMoqRequest
from ..services.main_negative_format import main_file_download_bytes
from ..services.main_preview import _format_cell_value, get_main_preview_json_bytes
from ..services.main_reader import (
    create_main_cell_resolver,
    find_legacy_snapshot_stock_fixes,
    read_moq,
    read_stock,
    read_vendors,
    update_vendor,
)
from ..services.local_time import local_now
import re as _re_main
from ..services.main_file_recalc import find_batch_col_for_cell, recalc_batch_balances_for_cell
from ..services.inventory_count_lock import main_file_write_unless_counting
from ..services.main_file_rollover import rollover_main_file
from ..services.merge_to_main import _save_workbook_atomically


def _compute_part_last_balance_batch(main_path: str) -> dict[str, str]:
    """讀主檔每個料件 row，找『第一個負結餘』cell 對應的批次 code（語意：X-X 開始缺料）。"""
    try:
        wb = openpyxl.load_workbook(main_path, data_only=True, read_only=True)
    except Exception:
        return {}
    try:
        ws = wb.worksheets[0]
        batch_code_re = _re_main.compile(r"^\d+-\d+$")
        batch_cols: list[tuple[int, str]] = []
        for col_idx, cell in enumerate(next(ws.iter_rows(min_row=1, max_row=1, values_only=True), ()), start=1):
            value = str(cell or "").strip()
            if batch_code_re.match(value):
                batch_cols.append((col_idx, value))
        if not batch_cols:
            return {}
        result: dict[str, str] = {}
        sorted_batches = sorted(batch_cols, key=lambda b: b[0])
        for row in ws.iter_rows(min_row=2, values_only=True):
            if not row:
                continue
            part = str(row[0] or "").strip().upper()
            if not part or part in result:
                continue
            # 從左往右找第一個負結餘
            for col_idx, code in sorted_batches:
                bal_idx = col_idx + 2 - 1
                if bal_idx >= len(row):
                    continue
                v = row[bal_idx]
                if v is None or str(v).strip() == "":
                    continue
                try:
                    if float(v) < 0:
                        result[part] = code
                        break
                except (TypeError, ValueError):
                    continue
        return result
    finally:
        wb.close()
from ..services.merge_drafts import rebuild_merge_drafts
from ..services.merge_to_main import backup_main_file
from ..snapshot_sync import refresh_snapshot_from_main

router = APIRouter()


@main_file_write_unless_counting
def _backup_and_update_vendor(main_path: str, part_number: str, vendor: str) -> dict:
    backup_main_file(main_path, str(BACKUP_DIR))
    return update_vendor(main_path, part_number, vendor)


# ── In-memory cache for main-file/data (avoids re-reading xlsx every request) ─
# 存成 (版本, 主檔 mtime, 回應)。每次清快取都換新版本：讀到一半時資料變了，
# 讀出來的那份版本對不上，不會被當成最新的留給後面的人。
_main_data_cache: tuple[object, float, dict] | None = None
_main_data_version = object()
_main_data_load_lock = threading.Lock()  # 快取失效時只讓一個人讀 Excel，其他人等結果


def invalidate_main_data_cache():
    global _main_data_cache, _main_data_version
    _main_data_version = object()
    _main_data_cache = None


def _cached_main_data(mtime: float) -> dict | None:
    cached = _main_data_cache
    if cached is None or cached[0] is not _main_data_version or cached[1] != mtime:
        return None
    return cached[2]


def _main_file_mtime(main_path: str) -> float:
    try:
        return Path(main_path).stat().st_mtime
    except OSError:
        return 0.0


def _repair_legacy_snapshot_if_needed(main_path: str, snapshot: dict[str, dict]) -> dict[str, dict]:
    if not snapshot:
        return snapshot

    fixes = find_legacy_snapshot_stock_fixes(main_path, snapshot)
    repaired = db.update_snapshot_stock(fixes)
    if repaired:
        db.log_activity("snapshot_repaired", f"修正舊快照庫存 {repaired} 筆")
        for part, qty in fixes.items():
            if part in snapshot:
                snapshot[part]["stock_qty"] = qty
    return snapshot


@router.post("/main-file/upload")
@main_file_write_unless_counting
def upload_main_file(file: UploadFile = File(...)):
    ext = Path(file.filename or "").suffix.lower()
    if ext not in {".xlsx", ".xls", ".xlsm"}:
        raise HTTPException(400, "只支援 xlsx / xls / xlsm")

    dest = MAIN_FILE_DIR / f"main{ext}"
    # 先寫暫存檔再一次替換，其他人讀主檔時不會讀到寫一半的檔
    staged = MAIN_FILE_DIR / f".upload-{uuid.uuid4().hex}{ext}"
    try:
        staged.write_bytes(file.file.read())
        os.replace(staged, dest)
    finally:
        staged.unlink(missing_ok=True)

    stock = read_stock(str(dest))
    moq = read_moq(str(dest))

    db.set_setting("main_file_path", str(dest))
    db.set_setting("main_filename", file.filename or dest.name)
    db.set_setting("main_loaded_at", local_now().isoformat(timespec="seconds"))
    db.set_setting("main_part_count", str(len(stock)))

    # 上傳主檔 = 新基準，永遠更新快照
    refresh_snapshot_from_main(str(dest))
    invalidate_main_data_cache()
    db.log_activity("main_file_upload", f"{file.filename}, {len(stock)} 筆")
    return {"ok": True, "part_count": len(stock), "filename": file.filename}


@router.post("/main-file/snapshot")
@main_file_write_unless_counting
def set_snapshot():
    """把目前主檔重新設成缺料計算的快照基準。"""
    main_path = db.get_setting("main_file_path")
    if not main_path or not Path(main_path).exists():
        raise HTTPException(400, "請先上傳主檔")

    manual_moq = db.get_manual_snapshot_moq()
    stock = read_stock(main_path)
    moq = read_moq(main_path)
    moq.update(manual_moq)
    db.save_snapshot(stock, moq, manual_moq_parts=set(manual_moq))
    db.set_setting("main_part_count", str(len(stock)))
    invalidate_main_data_cache()
    db.log_activity("snapshot_set", f"重設主檔快照，共 {len(stock)} 筆")
    return {"ok": True, "part_count": len(stock)}


@router.post("/main-file/rollover")
def rollover_to_new_main_file(period_label: str, file: UploadFile = File(...)):
    try:
        result = rollover_main_file(
            content=file.file.read(),
            filename=file.filename or "",
            period_label=period_label,
        )
    except ValueError as error:
        raise HTTPException(400, str(error)) from error
    invalidate_main_data_cache()
    return result


@router.get("/main-file/rollover/history")
async def get_main_file_rollover_history():
    return {
        "current_period_id": db.get_current_main_period_id(),
        "current_period_label": db.get_setting("main_file_period_label"),
        "periods": db.list_main_file_periods(),
    }


@router.get("/main-file/rollover/{period_id}/archive")
async def download_rollover_archive(period_id: int, request: Request):
    period = db.get_main_file_period(period_id)
    archive_path = Path(str((period or {}).get("archived_main_path") or ""))
    if not period or not archive_path.exists():
        raise HTTPException(404, "找不到年度封存主檔")
    return maybe_server_save_response(
        request,
        str(archive_path),
        archive_path.name,
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    )


@router.get("/main-file/data")
def get_main_data():
    """回傳主檔庫存與 MOQ（帶 mtime 快取，主檔未變時直接回傳）。"""
    main_path = db.get_setting("main_file_path")
    if not main_path or not Path(main_path).exists():
        raise HTTPException(404, "找不到主檔")

    cached = _cached_main_data(_main_file_mtime(main_path))
    if cached is not None:
        return cached
    with _main_data_load_lock:
        return _load_main_data()


def _load_main_data() -> dict:
    global _main_data_cache

    version = _main_data_version
    main_path = db.get_setting("main_file_path")
    current_mtime = _main_file_mtime(main_path)
    cached = _cached_main_data(current_mtime)
    if cached is not None:
        return cached

    try:
        live_stock = read_stock(main_path)
    except Exception as exc:
        raise HTTPException(422, f"主檔庫存讀取失敗：{exc}") from exc

    snapshot = db.get_snapshot()
    if snapshot:
        snapshot = _repair_legacy_snapshot_if_needed(main_path, snapshot)
        stock = {k: v["stock_qty"] for k, v in snapshot.items()}
        snapshot_moq = {k: v["moq"] for k, v in snapshot.items()}

        live_moq = read_moq(main_path)
        live_moq.update(snapshot_moq)
        moq = live_moq
    else:
        stock = dict(live_stock)
        moq = read_moq(main_path)
    try:
        vendors = read_vendors(main_path)
    except Exception:
        vendors = {}

    result = {
        "stock": stock,
        "moq": moq,
        "live_stock": live_stock,
        "vendors": vendors,
        "purchase_reminder_statuses": db.get_purchase_reminder_statuses(),
        "part_first_order": _compute_part_last_balance_batch(main_path) or db.get_part_first_dispatched_order_code(),
        "part_count": len(live_stock),
        "loaded_at": db.get_setting("main_loaded_at"),
        "filename": db.get_setting("main_filename") or Path(main_path).name,
        "has_snapshot": bool(snapshot),
    }
    _main_data_cache = (version, current_mtime, result)
    return result


def _to_supplement_qty(value) -> float | None:
    if value is None or str(value).strip() == "":
        return 0.0
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _merge_supplement_updates(order_id: int, part_number: str, supplement_qty: float) -> dict[int, dict[str, float]]:
    existing = db.get_order_supplements([order_id]).get(order_id) or {}
    merged = {
        str(part or "").strip().upper(): float(qty or 0)
        for part, qty in existing.items()
        if str(part or "").strip()
    }
    merged[part_number] = float(supplement_qty or 0)
    return {order_id: merged}


def _is_batch_supplement_cell(ws, *, row: int, col: int) -> bool:
    if row <= 1:
        return False
    return find_batch_col_for_cell(ws, col) == col


def _main_cell_write_value(ws, *, row: int, col: int, value):
    if _is_batch_supplement_cell(ws, row=row, col=col):
        supplement_qty = _to_supplement_qty(value)
        if supplement_qty == 0:
            return None
    return value if value != "" else None


def _sync_supplement_from_main_cell(ws, *, row: int, col: int, value) -> dict:
    """主檔補料欄是唯一真相；手動修改只同步補料紀錄，不改目前 ST 庫存。"""
    result = {
        "supplement_synced": False,
        "st_inventory_synced": False,
        "supplement_sync_reason": "not_batch_area",
        "batch_context": None,
    }
    if row <= 1:
        result["supplement_sync_reason"] = "header_row"
        return result

    batch_first_col = find_batch_col_for_cell(ws, col)
    if batch_first_col is None:
        return result

    batch_code = str(ws.cell(row=1, column=batch_first_col).value or "").strip()
    result["batch_context"] = {
        "batch_col": batch_first_col,
        "batch_code": batch_code,
        "part_number": str(ws.cell(row=row, column=1).value or "").strip().upper(),
        "edited_col": col,
    }
    if batch_first_col != col:
        result["supplement_sync_reason"] = "not_supplement_column"
        return result

    if not _re_main.match(r"^\d+-\d+$", batch_code):
        result["supplement_sync_reason"] = "invalid_batch_code"
        return result

    part_number = str(ws.cell(row=row, column=1).value or "").strip().upper()
    if not part_number:
        result["supplement_sync_reason"] = "missing_part_number"
        return result

    supplement_qty = _to_supplement_qty(value)
    if supplement_qty is None:
        result["supplement_sync_reason"] = "invalid_supplement_qty"
        return result

    order = db.get_order_by_code(batch_code)
    if not order or order.get("id") is None:
        result["supplement_sync_reason"] = "order_not_found"
        return result

    order_id = int(order["id"])
    db.replace_order_supplements(
        [order_id],
        _merge_supplement_updates(order_id, part_number, supplement_qty),
    )
    result["supplement_synced"] = True
    result["supplement_sync_reason"] = "synced"
    return result


@router.patch("/main-file/moq")
async def update_snapshot_moq(req: UpdateMoqRequest):
    part_number = str(req.part_number or "").strip().upper()
    if not part_number:
        raise HTTPException(400, "料號不可空白")

    saved_part = db.upsert_snapshot_moq(part_number, req.moq)
    invalidate_main_data_cache()
    db.log_activity("snapshot_moq_updated", f"{saved_part} MOQ -> {req.moq}")
    return {"ok": True, "part_number": saved_part, "moq": req.moq}


@router.get("/main-file/download")
async def download_main_file(request: Request):
    main_path = db.get_setting("main_file_path")
    if not main_path or not Path(main_path).exists():
        raise HTTPException(404, "找不到主檔")
    filename = db.get_setting("main_filename") or Path(main_path).name
    # 尚未被系統寫過的主檔也要帶負數紅字規則：只在記憶體套用，不改磁碟檔
    content = main_file_download_bytes(main_path)
    if content is not None:
        server_response = maybe_server_save_bytes_response(request, content, filename)
        if server_response:
            return server_response
        return StreamingResponse(
            io.BytesIO(content),
            media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            headers={"Content-Disposition": f"attachment; filename*=UTF-8''{quote(filename)}"},
        )
    return maybe_server_save_response(
        request,
        main_path,
        filename,
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    )


def _main_file_version(main_path: str) -> dict:
    """主檔檔案的 mtime / size，給前端判斷主檔有沒有被改過。"""
    try:
        stat = Path(main_path).stat()
        return {"mtime_ns": stat.st_mtime_ns, "file_size": stat.st_size}
    except OSError:
        return {"mtime_ns": 0, "file_size": 0}


@router.get("/main-file/preview")
async def get_main_preview(
    request: Request,
    sheet: str | None = None,
    compact: bool = False,
    meta: bool = False,
):
    main_path = db.get_setting("main_file_path")
    if not main_path or not Path(main_path).exists():
        raise HTTPException(404, "找不到主檔")

    # loaded_at 只代表上傳／載入時間；mtime_ns / file_size 跟著主檔檔案每次存檔變動
    file_version = _main_file_version(main_path)
    extra = {
        "filename": db.get_setting("main_filename") or Path(main_path).name,
        "loaded_at": db.get_setting("main_loaded_at"),
        **file_version,
    }
    # meta=1：前端切回分頁時只確認主檔檔案是否變動，不傳整張表
    if meta:
        return JSONResponse(content=extra, headers={"Cache-Control": "no-cache"})

    # ETag based on file mtime + sheet → 檔案沒變時回 304，瀏覽器跳過整個 download
    mtime_ns = file_version["mtime_ns"]
    etag_raw = f"{main_path}|{mtime_ns}|{sheet or ''}|{db.list_archived_orders()}|{int(compact)}"
    etag = 'W/"' + hashlib.md5(etag_raw.encode("utf-8")).hexdigest() + '"'

    if request.headers.get("if-none-match") == etag:
        return Response(status_code=304, headers={"ETag": etag, "Cache-Control": "no-cache"})

    # 組好的 JSON bytes 依主檔 mtime/size 快取，重複開預覽不再 deepcopy + 序列化 7 MB
    body = await run_in_threadpool(
        get_main_preview_json_bytes, main_path, sheet, extra=extra, compact=compact,
    )
    return Response(
        content=body,
        media_type="application/json",
        headers={"ETag": etag, "Cache-Control": "no-cache"},
    )


@router.get("/main-file/info")
async def get_main_info():
    main_path = db.get_setting("main_file_path")
    snapshot = db.get_snapshot()
    exists = bool(main_path and Path(main_path).exists())
    return {
        "loaded": exists,
        "filename": db.get_setting("main_filename") or (Path(main_path).name if main_path else ""),
        "part_count": len(snapshot) if snapshot else int(db.get_setting("main_part_count", "0")),
        "loaded_at": db.get_setting("main_loaded_at"),
        "has_snapshot": bool(snapshot),
        "period_label": db.get_setting("main_file_period_label"),
    }


class EditCellRequest(BaseModel):
    sheet: str = ""
    row: int = Field(..., ge=1)
    col: int = Field(..., ge=1)
    value: str = ""
    # 畫面上這列的料號、這欄（含）以左的欄標題 {欄號: 文字}；用來確認座標沒有因插欄 / 刪欄而指到別格
    expected_part: str | None = None
    expected_headers: dict[int, str] = Field(default_factory=dict)
    # 復原用：上次修改回應的 undo 原樣送回，此時不看 value
    undo: str = ""


class UpdateVendorRequest(BaseModel):
    part_number: str = ""
    vendor: str = ""


class PurchaseReminderStatusRequest(BaseModel):
    part_number: str = ""
    notified: bool | None = None
    ignored: bool | None = None
    note: str = ""


class PurchaseReminderExportItem(BaseModel):
    vendor: str = ""
    part_number: str = ""
    description: str = ""
    current_stock: float = 0
    main_stock: float = 0
    active_used_qty: float = 0
    projected_available: float = 0
    threshold: float = 0
    moq: float = 0
    suggested_qty: float = 0
    notified: bool = False
    notified_at: str = ""
    note: str = ""


class PurchaseReminderExportRequest(BaseModel):
    items: list[PurchaseReminderExportItem] = Field(default_factory=list)


def _clean_vendor(value: str) -> str:
    text = str(value or "").strip()
    return text or "未分類廠商"


def _build_purchase_reminder_export(items: list[PurchaseReminderExportItem]) -> bytes:
    normalized_items = sorted(
        [
            {
                "vendor": _clean_vendor(item.vendor),
                "part_number": str(item.part_number or "").strip().upper(),
                "description": str(item.description or "").strip(),
                "current_stock": float(item.current_stock or 0),
                "main_stock": float(item.main_stock or 0),
                "active_used_qty": float(item.active_used_qty or 0),
                "projected_available": float(item.projected_available or 0),
                "threshold": float(item.threshold or 0),
                "moq": float(item.moq or 0),
                "suggested_qty": float(item.suggested_qty or 0),
                "notified": bool(item.notified),
                "notified_at": str(item.notified_at or "").replace("T", " ")[:16],
                "note": str(item.note or "").strip(),
            }
            for item in (items or [])
            if str(item.part_number or "").strip()
        ],
        key=lambda row: (row["vendor"], row["notified"], row["part_number"]),
    )

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "買料提醒"
    summary_ws = wb.create_sheet("廠商彙總")

    title_fill = PatternFill("solid", fgColor="1F4E78")
    header_fill = PatternFill("solid", fgColor="D9EAF7")
    notified_fill = PatternFill("solid", fgColor="E7F5E9")
    warning_fill = PatternFill("solid", fgColor="FFF2CC")
    thin = Side(style="thin", color="D9E2F3")
    border = Border(left=thin, right=thin, top=thin, bottom=thin)

    ws.merge_cells("A1:M1")
    title = ws["A1"]
    title.value = "IC / OC / UC ST 買料提醒"
    title.font = Font(bold=True, color="FFFFFF", size=14)
    title.fill = title_fill
    title.alignment = Alignment(horizontal="center")

    ws["A2"] = f"匯出時間：{local_now().isoformat(timespec='minutes').replace('T', ' ')}"
    ws["A2"].font = Font(color="666666")

    headers = ["廠商", "通知狀態", "料號", "說明", "ST 庫存", "主檔庫存", "目前排程用量", "排程後可用", "安全線", "MOQ", "建議購買量", "通知時間", "備註"]
    for col, header in enumerate(headers, start=1):
        cell = ws.cell(row=4, column=col, value=header)
        cell.font = Font(bold=True)
        cell.fill = header_fill
        cell.border = border
        cell.alignment = Alignment(horizontal="center", vertical="center")

    if normalized_items:
        for row_idx, item in enumerate(normalized_items, start=5):
            values = [
                item["vendor"],
                "已通知採購" if item["notified"] else "待通知",
                item["part_number"],
                item["description"],
                item["current_stock"],
                item["main_stock"],
                item["active_used_qty"],
                item["projected_available"],
                item["threshold"],
                item["moq"],
                item["suggested_qty"],
                item["notified_at"],
                item["note"],
            ]
            for col, value in enumerate(values, start=1):
                cell = ws.cell(row=row_idx, column=col, value=value)
                cell.border = border
                cell.alignment = Alignment(vertical="top", wrap_text=(col in {4, 13}))
                if item["notified"]:
                    cell.fill = notified_fill
                elif col in {2, 5, 11}:
                    cell.fill = warning_fill
        ws.auto_filter.ref = f"A4:M{len(normalized_items) + 4}"
    else:
        ws.merge_cells("A5:M5")
        ws["A5"] = "目前沒有買料提醒。"
        ws["A5"].alignment = Alignment(horizontal="center")

    widths = [18, 13, 24, 32, 12, 12, 14, 14, 12, 10, 14, 18, 28]
    for idx, width in enumerate(widths, start=1):
        ws.column_dimensions[get_column_letter(idx)].width = width
    ws.freeze_panes = "A5"

    summary_headers = ["廠商", "待通知", "已通知", "合計", "建議購買量合計"]
    for col, header in enumerate(summary_headers, start=1):
        cell = summary_ws.cell(row=1, column=col, value=header)
        cell.font = Font(bold=True)
        cell.fill = header_fill
        cell.border = border
        cell.alignment = Alignment(horizontal="center")

    vendor_summary: dict[str, dict[str, float]] = {}
    for item in normalized_items:
        summary = vendor_summary.setdefault(
            item["vendor"],
            {"pending": 0, "notified": 0, "suggested": 0.0},
        )
        if item["notified"]:
            summary["notified"] += 1
        else:
            summary["pending"] += 1
        summary["suggested"] += item["suggested_qty"]

    for row_idx, (vendor, summary) in enumerate(sorted(vendor_summary.items()), start=2):
        values = [
            vendor,
            int(summary["pending"]),
            int(summary["notified"]),
            int(summary["pending"] + summary["notified"]),
            float(summary["suggested"]),
        ]
        for col, value in enumerate(values, start=1):
            cell = summary_ws.cell(row=row_idx, column=col, value=value)
            cell.border = border
            if col in {2, 5} and summary["pending"] > 0:
                cell.fill = warning_fill

    for idx, width in enumerate([18, 12, 12, 12, 18], start=1):
        summary_ws.column_dimensions[get_column_letter(idx)].width = width
    summary_ws.freeze_panes = "A2"

    buffer = io.BytesIO()
    wb.save(buffer)
    wb.close()
    return buffer.getvalue()


@router.patch("/main-file/vendor")
def update_main_vendor(req: UpdateVendorRequest):
    main_path = db.get_setting("main_file_path")
    if not main_path or not Path(main_path).exists():
        raise HTTPException(404, "找不到主檔")

    part_number = str(req.part_number or "").strip().upper()
    if not part_number:
        raise HTTPException(400, "料號不可空白")

    try:
        result = _backup_and_update_vendor(main_path, part_number, req.vendor)
    except KeyError:
        raise HTTPException(404, f"主檔找不到料號 {part_number}") from None
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc

    invalidate_main_data_cache()
    db.log_activity("main_vendor_updated", f"{part_number}: {result['old_vendor']} -> {result['vendor']}")
    return {"ok": True, **result}


@router.patch("/main-file/purchase-reminder-status")
async def update_purchase_reminder_status(req: PurchaseReminderStatusRequest):
    part_number = str(req.part_number or "").strip().upper()
    if not part_number:
        raise HTTPException(400, "料號不可空白")

    if req.notified is True:
        status = db.set_purchase_reminder_status(part_number, True, req.note)
        log_detail = f"{part_number}: 已通知採購"
    elif req.ignored is True:
        status = db.set_purchase_reminder_ignored(part_number, True)
        log_detail = f"{part_number}: 已忽略買料提醒"
    elif req.notified is False and req.ignored is False:
        status = db.set_purchase_reminder_status(part_number, False, req.note)
        log_detail = f"{part_number}: 清除買料提醒狀態"
    elif req.ignored is False:
        status = db.set_purchase_reminder_ignored(part_number, False)
        log_detail = f"{part_number}: 取消忽略買料提醒"
    else:
        status = db.set_purchase_reminder_status(part_number, False, req.note)
        log_detail = f"{part_number}: 取消通知"

    invalidate_main_data_cache()
    db.log_activity("purchase_reminder_status", log_detail)
    return {"ok": True, "status": status}


@router.post("/main-file/purchase-reminders/export")
async def export_purchase_reminders(request: Request, req: PurchaseReminderExportRequest):
    content = _build_purchase_reminder_export(req.items)
    filename = f"ST買料提醒_{local_now().strftime('%Y%m%d_%H%M')}.xlsx"
    server_response = maybe_server_save_bytes_response(request, content, filename)
    if server_response:
        return server_response
    return StreamingResponse(
        io.BytesIO(content),
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f"attachment; filename*=UTF-8''{quote(filename)}"},
    )


def _cell_moved(ws, req: EditCellRequest) -> bool:
    """畫面送來的料號 / 欄標題和目前主檔不同，代表等待期間有人插欄或刪欄，座標已指到別格。"""
    checks = [(1, col, text) for col, text in req.expected_headers.items() if col >= 1]
    if req.expected_part is not None:
        checks.append((req.row, 1, req.expected_part))
    for row, col, expected in checks:
        if (row, col) == (req.row, req.col):
            continue
        cell = ws.cell(row=row, column=col)
        if cell.data_type == "f":
            continue  # 公式的顯示值這裡讀不到，無法比對
        if _format_cell_value(cell.value, cell.number_format).strip() != expected.strip():
            return True
    return False


def _raw_cell_value(value) -> list | None:
    """儲存格原始值轉成可存成 JSON 的 [型別, 值]；不支援的型別回 None。"""
    if value is None or isinstance(value, (str, bool, int, float)):
        return ["raw", value]
    for kind in (datetime, date, time):  # datetime 也是 date，要先比
        if isinstance(value, kind):
            return [kind.__name__, value.isoformat()]
    return None


def _comparable(value) -> str:
    """存檔再讀回後仍相同的寫法：日期格式的數字會讀成日期，小數尾數會少幾位。"""
    if value is None or value == "":
        return ""
    if isinstance(value, (date, time, timedelta)):
        value = to_excel(value)
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return f"n{int(value)}" if float(value).is_integer() else f"n{value:.11g}"
    return f"{type(value).__name__}:{value if isinstance(value, (str, bool)) else ''}"


def _row_state(ws, row: int) -> str:
    """這列加上第 1 列標題的內容指紋；插欄、刪欄、新增批次或改數字都會變。"""
    parts = []
    for r in (1, row):
        values = [_comparable(cell.value) for cell in ws[r]]
        while values and not values[-1]:
            values.pop()
        parts.append(values)
    return hashlib.md5(json.dumps(parts, ensure_ascii=False).encode("utf-8")).hexdigest()


def _undo_token(ws, row: int, before: dict, stock: list | None) -> str:
    """這次改到的每一格（含重算的結餘）原始值；空字串代表無法復原。用文字傳，避免瀏覽器改到精度。"""
    cells = []
    for col in range(1, ws.max_column + 1):
        old = before.get(col)
        new = ws.cell(row=row, column=col).value
        if type(old) is type(new) and old == new:
            continue
        raw = _raw_cell_value(old)
        if raw is None:
            return ""
        cells.append([col, *raw])
    return json.dumps(
        {"row": row, "sheet": ws.title, "cells": cells, "state": _row_state(ws, row), "stock": stock},
        ensure_ascii=False,
    )


def _apply_undo(ws, req: EditCellRequest) -> tuple[list[int], list | None]:
    """把上次改到的格子全部寫回原始值；之後有人再改過這列就拒絕，避免留下對不起來的結餘。"""
    try:
        data = json.loads(req.undo)
        parsers = {"datetime": datetime, "date": date, "time": time}
        restored = {
            int(col): value if kind == "raw" else parsers[kind].fromisoformat(value)
            for col, kind, value in data["cells"]
        }
        state, stock, target = data["state"], data["stock"], (data["row"], data["sheet"])
        if stock is not None:
            stock = [str(stock[0]), float(stock[1]), float(stock[2])]
        if restored and min(restored) < 1:
            raise ValueError("col")
    except (ValueError, KeyError, TypeError, IndexError) as exc:
        raise HTTPException(400, "復原資料格式錯誤") from exc
    if target != (req.row, ws.title) or _row_state(ws, req.row) != state:
        raise HTTPException(409, "這列或欄標題後來又有變動，沒有復原，請重新整理主檔預覽確認")
    for col, value in restored.items():
        ws.cell(row=req.row, column=col).value = value
    return sorted(restored), stock


def _numeric_cell_value(ws, *, row: int, col: int):
    """公式格現算出數字，其他原樣回傳。"""
    value = ws.cell(row=row, column=col).value
    if not (isinstance(value, str) and value.strip().startswith("=")):
        return value
    max_row, max_col = ws.max_row, ws.max_column
    resolver = create_main_cell_resolver(
        lambda r, c: ws.cell(row=r + 1, column=c + 1).value if 0 <= r < max_row and 0 <= c < max_col else None,
    )
    return resolver(row - 1, col - 1)


def _undo_display(cell):
    if cell.value is None or isinstance(cell.value, (int, float)):
        return cell.value
    return _format_cell_value(cell.value, cell.number_format)


@router.patch("/main-file/cell")
@main_file_write_unless_counting
def edit_main_cell(req: EditCellRequest):
    """修改主檔指定 cell 的值（自動備份）。"""
    main_path = db.get_setting("main_file_path")
    if not main_path or not Path(main_path).exists():
        raise HTTPException(404, "找不到主檔")

    is_xlsm = Path(main_path).suffix.lower() == ".xlsm"
    wb = openpyxl.load_workbook(main_path, keep_vba=is_xlsm)

    if req.sheet:
        ws = wb[req.sheet] if req.sheet in wb.sheetnames else wb.active
    else:
        ws = wb.active

    if _cell_moved(ws, req):
        wb.close()
        raise HTTPException(409, "主檔欄位剛才已變動，這格沒有儲存，請重新整理主檔預覽後再改")

    cell = ws.cell(row=req.row, column=req.col)
    old_value = cell.value

    if not req.undo:
        # 嘗試轉數字，否則存字串
        new_value = req.value.strip()
        try:
            new_value = float(new_value)
            if new_value == int(new_value):
                new_value = int(new_value)
        except (ValueError, TypeError):
            pass

    snapshot = db.get_snapshot()
    snapshot_stock = {
        str(part).strip().upper(): float(values.get("stock_qty") or 0)
        for part, values in (snapshot or {}).items()
        if str(part).strip()
    }

    row_before = {c.column: c.value for c in ws[req.row]}
    if req.undo:
        # 直接寫回當時的內容，不重算：原本的結餘不一定剛好等於重算結果
        try:
            restored_cols, stock = _apply_undo(ws, req)
        except HTTPException:
            wb.close()
            raise
        new_value = cell.value
        recalc_result = {
            "affected_cells": [
                {"row": req.row, "col": col, "value": _undo_display(ws.cell(row=req.row, column=col))}
                for col in restored_cols if col != req.col
            ],
            "recalculated": stock is not None,
        }
        if stock is not None and abs(snapshot_stock.get(stock[0], float("inf")) - stock[2]) < 1e-6:
            recalc_result.update(part_number=stock[0], current_stock=stock[1])
    else:
        cell.value = _main_cell_write_value(ws, row=req.row, col=req.col, value=new_value)
        try:
            recalc_result = recalc_batch_balances_for_cell(
                ws,
                row=req.row,
                col=req.col,
                snapshot_stock=snapshot_stock,
            )
        except ValueError as exc:
            wb.close()
            raise HTTPException(400, f"沒有儲存：{exc}") from exc
    backup_main_file(main_path, str(BACKUP_DIR))
    _save_workbook_atomically(wb, main_path)
    supplement_sync = _sync_supplement_from_main_cell(
        ws,
        row=req.row,
        col=req.col,
        value=_numeric_cell_value(ws, row=req.row, col=req.col) if req.undo else cell.value,
    )
    undo = ""
    if not req.undo:
        part = str(recalc_result.get("part_number") or "").strip().upper()
        after = recalc_result.get("current_stock")
        stock = None
        if recalc_result.get("recalculated"):
            # 庫存快照也要能改回去；當時沒有快照值就留 0，復原時會改讀主檔
            known = part in snapshot_stock and after is not None
            stock = [part, snapshot_stock[part], float(after)] if known else ["", 0, 0]
        undo = _undo_token(ws, req.row, row_before, stock)
    try:
        from ..services.merge_to_main import PART_COL
        edited_part = str(ws.cell(row=req.row, column=PART_COL).value or "").strip().upper()
    except Exception:
        edited_part = ""
    wb.close()

    part_number = str(recalc_result.get("part_number") or "").strip().upper()
    current_stock = recalc_result.get("current_stock")
    if recalc_result.get("recalculated") and part_number and current_stock is not None:
        updated_snapshot_rows = db.update_snapshot_stock({part_number: float(current_stock)})
        if not updated_snapshot_rows:
            refresh_snapshot_from_main(main_path)
    else:
        refresh_snapshot_from_main(main_path)
    invalidate_main_data_cache()

    schedule_refresh_required = False
    if recalc_result.get("recalculated"):
        active_order_ids = [
            int(item["order_id"])
            for item in db.get_active_merge_drafts()
            if item.get("order_id") is not None
        ]
        if active_order_ids:
            rebuild_merge_drafts(active_order_ids)
            schedule_refresh_required = True

    db.log_activity(
        "主檔編輯",
        f"[{req.sheet or 'Sheet1'}] R{req.row}C{req.col}: {old_value} → {new_value}"
        + ("（復原）" if req.undo else "")
        + (f"（料號 {edited_part}）" if edited_part else ""),
    )
    return {
        "ok": True,
        "old_value": str(old_value or ""),
        "new_value": "" if new_value is None else str(new_value),
        "undo": undo,
        "affected_cells": recalc_result.get("affected_cells") or [],
        "supplement_synced": supplement_sync["supplement_synced"],
        "st_inventory_synced": supplement_sync["st_inventory_synced"],
        "supplement_sync_reason": supplement_sync.get("supplement_sync_reason"),
        "batch_context": supplement_sync.get("batch_context"),
        "schedule_refresh_required": schedule_refresh_required,
        **_main_file_version(main_path),
    }
