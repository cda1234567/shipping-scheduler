from __future__ import annotations

from pathlib import Path

from fastapi.concurrency import run_in_threadpool
from fastapi import APIRouter, File, HTTPException, Request, Response, UploadFile
from pydantic import BaseModel

from .. import database as db
from ..config import ST_INVENTORY_DIR
from ..models import (
    DatabaseBackupRestoreRequest,
    DatabaseBackupSettingsRequest,
    EditAuthLoginRequest,
    StPackageUpdateRequest,
)
from ..services.edit_auth import (
    EDIT_AUTH_REQUIRED_MESSAGE,
    apply_edit_auth_cookie,
    clear_edit_auth_cookie,
    get_edit_auth_status,
    verify_edit_password,
)
from ..services import db_backup
from ..services.local_time import local_now
from ..services.inventory_count_lock import (
    INVENTORY_COUNT_LOCKED_MESSAGE,
    get_inventory_count_lock,
    main_file_write_unless_counting,
)
from ..services.server_downloads import is_server_download_available, user_download_file_response
from ..services.st_package_breakdowns import (
    build_missing_moq_package_rows,
    save_missing_moq_package_text,
)
from ..services import erp_stock, st_erp_sync
from ..services.st_inventory import ST_SOURCE_EXCEL, ST_SOURCE_ERP, apply_st_inventory_snapshot, parse_st_inventory_file
from ..version_info import get_app_meta
from .main_file import invalidate_main_data_cache

router = APIRouter()


@router.get("/system/app-meta")
async def get_system_app_meta():
    return get_app_meta()


@router.get("/system/edit-auth/status")
async def get_system_edit_auth_status(request: Request):
    session = get_edit_auth_status(request)
    return {
        "authenticated": session.authenticated,
        "readonly": not session.authenticated,
        "expires_at": session.expires_at,
    }


@router.post("/system/edit-auth/login")
async def login_system_edit_auth(req: EditAuthLoginRequest, request: Request, response: Response):
    if not verify_edit_password(req.password):
        raise HTTPException(401, "登入失敗，密碼不正確。")
    expires_at = apply_edit_auth_cookie(response, request)
    return {
        "ok": True,
        "authenticated": True,
        "readonly": False,
        "expires_at": expires_at,
    }


@router.post("/system/edit-auth/logout")
async def logout_system_edit_auth(response: Response):
    clear_edit_auth_cookie(response)
    return {
        "ok": True,
        "authenticated": False,
        "readonly": True,
        "detail": EDIT_AUTH_REQUIRED_MESSAGE,
    }


@router.post("/system/st-inventory/upload")
async def upload_st_inventory(file: UploadFile = File(...)):
    ext = Path(file.filename or "").suffix.lower()
    if ext not in {".xlsx", ".xls", ".xlsm"}:
        raise HTTPException(400, "ST 庫存只支援 xlsx / xls / xlsm")

    dest = ST_INVENTORY_DIR / f"st_inventory{ext}"
    dest.write_bytes(await file.read())

    try:
        parsed = parse_st_inventory_file(str(dest))
    except Exception as error:
        dest.unlink(missing_ok=True)
        raise HTTPException(400, f"ST 庫存解析失敗：{error}") from error

    if get_inventory_count_lock():  # 上傳和解析期間可能有人開始盤點
        raise HTTPException(423, INVENTORY_COUNT_LOCKED_MESSAGE)
    filename = file.filename or dest.name
    applied = apply_st_inventory_snapshot(
        parsed["stock"],
        parsed["descriptions"],
        source=ST_SOURCE_EXCEL,
        filename=filename,
        file_path=str(dest),
        activity_detail=f"{file.filename}, {parsed['part_count']} 筆",
    )
    loaded_at = applied["loaded_at"]

    return {
        "ok": True,
        "filename": file.filename or dest.name,
        "part_count": parsed["part_count"],
        "sheet_name": parsed["sheet_name"],
        "loaded_at": loaded_at,
    }


@router.post("/system/st-inventory/erp-sync")
async def sync_st_inventory_from_erp():
    """從正航 ERP 更新 ST 庫存快照（等同上傳一份新 Excel）。失敗時不動任何本機資料。"""
    try:
        return await run_in_threadpool(st_erp_sync.sync_st_inventory_from_erp)
    except st_erp_sync.StErpSyncError as exc:
        raise HTTPException(503, str(exc)) from None


@router.get("/system/st-inventory/info")
async def get_st_inventory_info():
    file_path = str(db.get_setting("st_inventory_file_path") or "").strip()
    filename = str(db.get_setting("st_inventory_filename") or "").strip()
    source = str(db.get_setting("st_inventory_source") or "").strip() or ST_SOURCE_EXCEL
    return {
        "loaded": bool(filename and db.get_st_inventory_snapshot()),
        "filename": filename or (Path(file_path).name if file_path else ""),
        "part_count": int(db.get_setting("st_inventory_part_count", "0")),
        "loaded_at": db.get_setting("st_inventory_loaded_at"),
        "source": source,
        "source_label": "正航 ERP" if source == ST_SOURCE_ERP else "Excel 上傳",
        "last_sync_error": str(db.get_setting("st_inventory_last_sync_error") or ""),
        "last_sync_error_at": str(db.get_setting("st_inventory_last_sync_error_at") or ""),
        "erp_configured": erp_stock.is_configured(),
        "auto_sync_minutes": st_erp_sync.parse_auto_sync_minutes(),
    }


@router.get("/system/st-inventory/data")
async def get_st_inventory_data():
    snapshot = db.get_st_inventory_snapshot()
    return {
        "stock": {part: float(item.get("stock_qty") or 0) for part, item in snapshot.items()},
        "descriptions": {part: str(item.get("description") or "") for part, item in snapshot.items()},
        "part_count": len(snapshot),
        "loaded_at": db.get_setting("st_inventory_loaded_at"),
        "filename": db.get_setting("st_inventory_filename"),
    }


@router.get("/system/st-inventory/audit")
async def get_st_inventory_audit(part_number: str | None = None, limit: int = 200):
    rows = db.get_st_inventory_audit_log(part_number=part_number, limit=limit)
    return {"rows": rows, "count": len(rows)}


@router.get("/system/st-packages/missing-moq")
async def get_missing_moq_st_packages():
    rows = build_missing_moq_package_rows()
    return {
        "rows": rows,
        "count": len(rows),
        "loaded_at": db.get_setting("main_loaded_at"),
        "filename": db.get_setting("main_filename"),
    }


@router.put("/system/st-packages/{part_number}")
async def update_missing_moq_st_package(part_number: str, req: StPackageUpdateRequest):
    try:
        row = save_missing_moq_package_text(part_number, req.package_text)
    except ValueError as error:
        raise HTTPException(400, str(error)) from error
    db.log_activity("st_package_breakdown_update", f"{part_number} 包裝已更新")
    return {"ok": True, "row": row}


@router.get("/system/db-backups")
async def get_database_backups():
    return db_backup.get_database_backup_overview()


@router.put("/system/db-backups/settings")
async def update_database_backup_settings(req: DatabaseBackupSettingsRequest):
    settings = db_backup.update_database_backup_settings(
        enabled=req.enabled,
        hour=req.hour,
        minute=req.minute,
        keep_count=req.keep_count,
    )
    return {"ok": True, **settings}


@router.post("/system/db-backups/run")
async def run_database_backup():
    try:
        backup = db_backup.create_database_backup(reason="manual")
    except Exception as error:
        try:
            db_backup._remember_backup_failure(error)
        except Exception:
            pass
        raise HTTPException(500, f"建立資料庫備份失敗：{error}") from error
    return {"ok": True, "backup": backup}


@router.post("/system/db-backups/restore")
@main_file_write_unless_counting  # 寫主檔到一半不能換掉資料庫；盤點中換掉會讓盤點紀錄和鎖定消失
def restore_database_backup(req: DatabaseBackupRestoreRequest):
    try:
        result = db_backup.restore_database_backup(req.backup_name)
    except FileNotFoundError as error:
        raise HTTPException(404, str(error)) from error
    except Exception as error:
        raise HTTPException(500, f"還原資料庫備份失敗：{error}") from error
    invalidate_main_data_cache()  # 主檔沒變但庫存快照換了，不清的話頁面會一直顯示還原前的庫存
    return {"ok": True, "requires_reload": True, **result}


class ServerDownloadDirUpdateRequest(BaseModel):
    enabled: bool


@router.get("/system/server-download-dir")
async def get_server_download_dir():
    available = is_server_download_available()
    enabled_setting = db.get_setting("server_download_enabled")
    if enabled_setting is None:
        enabled = available
    else:
        enabled = enabled_setting == "1"
    display_path = db.get_setting("server_download_display_path") or "D:\\Download\\excel"
    return {"available": available, "enabled": enabled, "display_path": display_path}


@router.put("/system/server-download-dir")
async def update_server_download_dir(req: ServerDownloadDirUpdateRequest):
    db.set_setting("server_download_enabled", "1" if req.enabled else "0")
    return {"ok": True, "enabled": req.enabled}


@router.get("/download-file")
async def download_server_saved_file(name: str):
    # 伺服器下載資料夾內的檔案交給瀏覽器下載到使用者電腦
    return user_download_file_response(name)
