"""
排程與訂單管理路由 — 四階段狀態 + 已發料隔離 + 批次 merge。

訂單狀態: pending → merged → dispatched → completed
                                    ↘ cancelled
"""
from __future__ import annotations
import hashlib
import json
import logging
import threading
import time
import uuid
from datetime import datetime, date
from functools import wraps

log = logging.getLogger(__name__)
from dateutil.relativedelta import relativedelta
from pathlib import Path

from fastapi import APIRouter, UploadFile, File, HTTPException, Query, Request
from starlette.concurrency import run_in_threadpool
from ..config import SCHEDULE_DIR, BACKUP_DIR, cfg
from ..services.main_reader import find_legacy_snapshot_stock_fixes, read_moq, read_stock
from ..services.schedule_parser import parse_schedule
from ..services.calculator import run as calc_run
from ..services.merge_to_main import (
    merge_order_batches_to_main,
    merge_row_to_main,
    preview_order_batches,
    supplement_part_in_main,
)
from ..services.order_decisions import build_order_decision_allocations
from ..services.order_supplements import (
    build_order_supplement_allocations,
    merge_order_supplement_allocations as _merge_order_supplement_allocations_service,
)
from ..services.dispatch_pipeline import (
    DispatchContext,
    build_dispatch_rollback_availability,
    build_context_supplement_allocations,
    build_dispatch_plan,
    commit_dispatch_plan,
    current_main_signature as _current_main_signature,
    ensure_main_write_allowed as _ensure_main_write_allowed,
    execute_dispatch_context,
    get_dispatch_rollback_unavailable_reason,
    get_effective_moq as _get_effective_moq,
    normalize_decisions as _normalize_decisions,
    normalize_order_decisions as _normalize_order_decisions,
    normalize_order_ids as _normalize_order_ids,
    normalize_order_supplements as _normalize_order_supplements,
    normalize_order_supplement_updates as _normalize_order_supplement_updates,
    normalize_supplements as _normalize_supplements,
    prepare_dispatch_context as _prepare_dispatch_context,
    require_existing_main_path as _require_existing_main_path,
    rollback_dispatch_sessions as _rollback_dispatch_sessions,
    precise_rollback_dispatch_session as _precise_rollback_dispatch_session,
)
from ..services.inventory_count_lock import (
    INVENTORY_COUNT_LOCKED_MESSAGE,
    get_inventory_count_lock,
    main_file_write_unless_counting,
)
from ..services.inventory_restore_guard import ensure_dispatch_rollback_allowed
from ..services.main_file_lock import serialized_main_file_write
from ..services.dispatch_precise_rollback import PRECISE_ROLLBACK_LOG_ACTION, evaluate_precise_rollback
from ..services.main_event_rollback import PreciseRollbackUnavailable
from ..services.merge_drafts import (
    rebuild_merge_drafts,
    delete_merge_draft_and_refresh,
    serialized_draft_files,
    delete_order_and_refresh,
    get_schedule_draft_map,
    get_committed_schedule_draft_map,
    get_draft_detail,
    download_merge_draft,
    download_selected_merge_drafts,
    download_selected_committed_merge_drafts,
    collect_merge_draft_download,
    collect_selected_merge_drafts_download,
    collect_selected_committed_merge_drafts_download,
    build_download_file,
    build_draft_download_file,
)
from ..services import draft_jobs
from ..services.server_downloads import maybe_server_save_response
from ..snapshot_sync import refresh_snapshot_from_main
from ..models import (
    ReorderRequest, UpdateDeliveryRequest, UpdateOrderQtyRequest, UpdateOrderRemarkRequest, BatchMergeRequest,
    BatchDispatchRequest, DecisionRequest, RowCodeRequest, CompletedCodeRequest, UpdateModelRequest, AlertType,
    SupplementPartRequest, MoveCompletedFolderRequest, CreateOrderRequest, BatchRollbackRequest,
)
from ..services import batch_rollback
from ..services.customer_supplied import is_customer_supplied
from .. import database as db

router = APIRouter()

_COMMIT_JOBS: dict[str, dict] = {}
_COMMIT_JOBS_LOCK = threading.Lock()
_COMMIT_JOB_LIMIT = 10

# 端點改成同步 def 後由 threadpool 執行；原本 async（無 await）時同一程序內是依序執行，
# 寫入類端點用這把鎖維持依序（避免同一筆訂單被兩個請求同時發料 / 退回）。
_HANDLER_WRITE_LOCK = threading.RLock()


def _serialized_handler(func):
    @wraps(func)
    def wrapped(*args, **kwargs):
        with _HANDLER_WRITE_LOCK:
            return func(*args, **kwargs)
    return wrapped


def _utc_now_iso() -> str:
    return datetime.utcnow().isoformat(timespec="seconds") + "Z"


def _copy_commit_job(job: dict) -> dict:
    return {
        "job_id": job.get("job_id", ""),
        "status": job.get("status", "running"),
        "written": int(job.get("written") or 0),
        "total": int(job.get("total") or 0),
        "failures": list(job.get("failures") or []),
        "negative_shortages": list(job.get("negative_shortages") or []),
        "result": job.get("result"),
        "created_at": job.get("created_at", ""),
        "updated_at": job.get("updated_at", ""),
    }


def _store_commit_job(job_id: str, updates: dict) -> dict:
    with _COMMIT_JOBS_LOCK:
        job = _COMMIT_JOBS.setdefault(job_id, {
            "job_id": job_id,
            "status": "running",
            "written": 0,
            "total": 0,
            "failures": [],
            "negative_shortages": [],
            "result": None,
            "created_at": _utc_now_iso(),
            "updated_at": _utc_now_iso(),
        })
        job.update(updates)
        job["updated_at"] = _utc_now_iso()
        ordered = sorted(
            _COMMIT_JOBS.items(),
            key=lambda item: str(item[1].get("created_at") or ""),
            reverse=True,
        )
        for old_job_id, _old_job in ordered[_COMMIT_JOB_LIMIT:]:
            _COMMIT_JOBS.pop(old_job_id, None)
        return _copy_commit_job(job)


def _get_commit_job(job_id: str) -> dict | None:
    with _COMMIT_JOBS_LOCK:
        job = _COMMIT_JOBS.get(job_id)
        return _copy_commit_job(job) if job else None


def _normalize_folder_path(value: str | None) -> str:
    parts = [part.strip() for part in str(value or "").strip().strip("/").split("/") if part.strip()]
    return "/".join(parts)


def _folder_depth(value: str) -> int:
    normalized = _normalize_folder_path(value)
    return len(normalized.split("/")) if normalized else 0


def _repair_legacy_snapshot_if_needed(main_path: str) -> dict[str, dict]:
    snapshot = db.get_snapshot()
    fixes = find_legacy_snapshot_stock_fixes(main_path, snapshot)
    repaired = db.update_snapshot_stock(fixes)
    if repaired:
        db.log_activity("snapshot_repaired", f"自動修正舊版快照庫存 {repaired} 筆")
        for part, qty in fixes.items():
            if part in snapshot:
                snapshot[part]["stock_qty"] = qty
    return snapshot


def _get_active_dispatched_consumption() -> dict[str, float]:
    snapshot_at = db.get_snapshot_taken_at()
    return db.get_all_dispatched_consumption(snapshot_at)


def _get_st_inventory_stock() -> dict[str, float]:
    return db.get_st_inventory_stock()


def _build_wiped_defectives(cutoff: str) -> list[dict]:
    batches = db.get_defective_batch_summaries_after(cutoff)
    if not batches:
        return []

    records_by_batch: dict[int, list[dict]] = {}
    action_by_batch: dict[int, str] = {}
    records = db.get_defective_records_after(cutoff)
    for row in records:
        batch_id = int(row.get("batch_id") or 0)
        records_by_batch.setdefault(batch_id, []).append({
            "part_number": row.get("part_number", ""),
            "defective_qty": row.get("defective_qty", 0),
        })
        action = str(row.get("action_taken") or "").strip()
        if action and batch_id not in action_by_batch:
            action_by_batch[batch_id] = action

    wiped = []
    for batch in batches:
        batch_id = int(batch.get("id") or 0)
        items = records_by_batch.get(batch_id, [])
        if not items:
            continue
        wiped.append({
            "batch_id": batch_id,
            "filename": batch.get("filename", ""),
            "imported_at": batch.get("imported_at", ""),
            "action_taken": action_by_batch.get(batch_id, "不良品扣帳"),
            "items": items,
        })
    return wiped


def _build_overwritten_main_edits(cutoff: str) -> list[dict]:
    """強制退回會用備份覆蓋主檔：列出截止時間之後的手動「主檔編輯」（會被一起蓋掉）。"""
    from ..services.inventory_restore_guard import parse_main_edit_detail

    logs = db.get_activity_logs_after(cutoff, actions=("主檔編輯",), limit=100000) if cutoff else []
    edits: list[dict] = []
    for log in logs:
        parsed = parse_main_edit_detail(log.get("detail") or "") or {}
        edits.append({
            "created_at": str(log.get("created_at") or ""),
            "detail": str(log.get("detail") or ""),
            "sheet": parsed.get("sheet", ""),
            "row": parsed.get("row"),
            "col": parsed.get("col"),
            "part_number": parsed.get("part_number", ""),
            "column_header": "",
            "old_value": parsed.get("old_value", ""),
            "new_value": parsed.get("new_value", ""),
        })
    if not edits:
        return edits

    main_path = str(db.get_setting("main_file_path") or "").strip()
    if not main_path or not Path(main_path).is_file():
        return edits
    try:
        import openpyxl
        from ..services.merge_to_main import PART_COL

        wb = openpyxl.load_workbook(main_path, read_only=True)
        try:
            for edit in edits:
                if not edit.get("row") or not edit.get("col"):
                    continue
                ws = wb[edit["sheet"]] if edit.get("sheet") in wb.sheetnames else wb.worksheets[0]
                if not edit["part_number"]:
                    for values in ws.iter_rows(min_row=edit["row"], max_row=edit["row"],
                                               min_col=PART_COL, max_col=PART_COL, values_only=True):
                        edit["part_number"] = str(values[0] or "").strip().upper()
                for values in ws.iter_rows(min_row=1, max_row=1, min_col=edit["col"], max_col=edit["col"],
                                           values_only=True):
                    edit["column_header"] = str(values[0] or "").strip()
        finally:
            wb.close()
    except Exception as exc:  # 只是提示用，讀不到不影響退回
        log.warning("讀取被覆蓋的主檔編輯料號失敗：%s", exc)
    return edits


def _build_rollback_preview(order_id: int, *, force: bool = False) -> tuple[dict, dict, list[dict], list[dict], str]:
    order = db.get_order(order_id)
    if not order:
        raise HTTPException(404, "找不到此訂單")
    if order["status"] not in ("dispatched", "completed"):
        raise HTTPException(400, "只能反悔已發料訂單")

    session = db.get_active_dispatch_session(order_id)
    if not session:
        raise HTTPException(400, "找不到這筆訂單的發料歷史，無法反悔")
    unavailable_reason = get_dispatch_rollback_unavailable_reason(session)
    if unavailable_reason:
        raise HTTPException(400, unavailable_reason)
    if not force:
        ensure_dispatch_rollback_allowed(session)

    tail_sessions = db.get_dispatch_session_tail(int(session["id"]))
    if not tail_sessions:
        raise HTTPException(400, "找不到可反悔的發料紀錄")

    affected_orders = []
    for row in tail_sessions:
        target = db.get_order(int(row["order_id"]))
        if not target:
            continue
        affected_orders.append({
            "id": int(target["id"]),
            "po_number": target.get("po_number", ""),
            "model": target.get("model", ""),
            "status": target.get("status", ""),
            "restore_status": row.get("previous_status") or "merged",
        })

    if not affected_orders:
        raise HTTPException(400, "找不到可反悔的訂單資料")

    cutoff = str(tail_sessions[0].get("dispatched_at") or "")
    wiped_defectives = _build_wiped_defectives(cutoff) if force and cutoff else []

    return order, session, affected_orders, wiped_defectives, cutoff


def _merge_order_decision_allocations(
    order_ids: list[int],
    decisions: dict[str, str] | None = None,
    order_decisions: dict[int, dict[str, str]] | None = None,
    *,
    include_none: bool = False,
) -> dict[int, dict[str, str]]:
    merged = build_order_decision_allocations(
        order_ids,
        decisions or {},
        include_none=include_none,
    )
    persisted = db.get_order_decisions(order_ids)
    for order_id in order_ids:
        stored = _normalize_decisions((persisted or {}).get(order_id) or {})
        if stored:
            merged.setdefault(order_id, {}).update(stored)
        scoped = _normalize_decisions((order_decisions or {}).get(order_id) or {})
        if not scoped:
            merged.setdefault(order_id, {})
            continue
        merged.setdefault(order_id, {}).update(scoped)
    return merged


def _merge_order_supplement_allocations(
    order_ids: list[int],
    supplements: dict[str, float] | None = None,
    order_supplements: dict[int, dict[str, float]] | None = None,
) -> dict[int, dict[str, float]]:
    normalized_ids = _normalize_order_ids(order_ids)
    persisted = {
        order_id: _normalize_supplements((items or {}))
        for order_id, items in (db.get_order_supplements(normalized_ids) or {}).items()
    }
    requested = _merge_order_supplement_allocations_service(
        order_ids,
        supplements,
        order_supplements,
        allocator=build_order_supplement_allocations,
    )
    explicit_order_ids: set[int] = set()
    for raw_order_id in (order_supplements or {}).keys():
        try:
            explicit_order_ids.add(int(raw_order_id))
        except (TypeError, ValueError):
            continue

    has_global_supplements = bool(_normalize_supplements(supplements or {}))
    merged: dict[int, dict[str, float]] = {}
    for order_id in normalized_ids:
        if order_id in explicit_order_ids:
            merged[order_id] = dict(requested.get(order_id) or {})
        elif has_global_supplements:
            merged[order_id] = {
                **persisted.get(order_id, {}),
                **(requested.get(order_id) or {}),
            }
        else:
            merged[order_id] = dict(persisted.get(order_id) or requested.get(order_id) or {})
    return merged


def _merge_decision_updates(order_id: int, updates: dict[str, str] | None = None) -> dict[str, str]:
    merged = _normalize_decisions(db.get_order_decisions([order_id]).get(order_id, {}))
    for part, decision in (updates or {}).items():
        key = str(part or "").strip().upper()
        value = str(decision or "").strip() or "None"
        if not key:
            continue
        if value == "None":
            merged.pop(key, None)
            continue
        merged[key] = value
    return merged


def _merge_supplement_updates(order_id: int, updates: dict[str, float] | None = None) -> dict[str, float]:
    merged = _normalize_supplements((db.get_order_supplements([order_id]).get(order_id) or {}))
    for part, qty in (updates or {}).items():
        key = str(part or "").strip().upper()
        if not key:
            continue
        try:
            amount = float(qty or 0)
        except (TypeError, ValueError):
            amount = 0.0
        if amount <= 0:
            merged.pop(key, None)
            continue
        merged[key] = amount
    return merged


def _normalize_order_supplement_notes(value: dict | None = None) -> dict[int, dict[str, str]]:
    normalized: dict[int, dict[str, str]] = {}
    for raw_order_id, part_notes in (value or {}).items():
        try:
            order_id = int(raw_order_id)
        except (TypeError, ValueError):
            continue
        notes: dict[str, str] = {}
        for raw_part, raw_note in (part_notes or {}).items():
            part = str(raw_part or "").strip().upper()
            if not part:
                continue
            notes[part] = str(raw_note or "").strip()
        normalized[order_id] = notes
    return normalized


def _apply_request_overrides_to_contexts(
    contexts: list[DispatchContext],
    order_ids: list[int],
    req: BatchDispatchRequest,
) -> tuple[list[DispatchContext], dict[int, dict[str, float]]]:
    normalized_contexts = [DispatchContext.from_value(context) for context in contexts]
    if not normalized_contexts:
        return [], {}

    global_decision_allocations = build_order_decision_allocations(
        order_ids,
        req.decisions,
        include_none=True,
    )
    global_supplement_allocations = _merge_order_supplement_allocations_service(
        order_ids,
        _normalize_supplements(req.supplements),
        {},
        allocator=build_order_supplement_allocations,
    )
    scoped_decisions = _normalize_order_decisions(req.order_decisions)
    scoped_supplements = _normalize_order_supplements(req.order_supplements)
    sample_order_ids = set(_normalize_order_ids(req.sample_order_ids))
    if not global_decision_allocations and not global_supplement_allocations and not scoped_decisions and not scoped_supplements and not sample_order_ids:
        return normalized_contexts, build_context_supplement_allocations(normalized_contexts)

    updated_contexts: list[DispatchContext] = []
    for context in normalized_contexts:
        decisions = dict(context.decisions or {})
        supplements = dict(context.supplements or {})
        order_id = context.order_id
        order_decision_updates = {
            **global_decision_allocations.get(order_id, {}),
            **scoped_decisions.get(order_id, {}),
        }
        order_supplement_updates = {
            **global_supplement_allocations.get(order_id, {}),
            **scoped_supplements.get(order_id, {}),
        }

        for part, decision in order_decision_updates.items():
            if decision == "None":
                decisions.pop(part, None)
            else:
                decisions[part] = decision

        visible_parts = set(order_decision_updates) | set(order_supplement_updates)
        if visible_parts:
            for part in visible_parts:
                qty = float(order_supplement_updates.get(part, 0) or 0)
                decision = order_decision_updates.get(part, decisions.get(part, "None"))
                if qty > 0 and decision != "Shortage":
                    supplements[part] = qty
                else:
                    supplements.pop(part, None)

        updated_contexts.append(DispatchContext(
            draft=context.draft,
            order=context.order,
            groups=context.groups,
            all_components=context.all_components,
            decisions=decisions,
            supplements=supplements,
            is_sample=(order_id in sample_order_ids) if sample_order_ids else bool(context.is_sample),
        ))

    return updated_contexts, build_context_supplement_allocations(updated_contexts)


def _build_reset_batch_dispatch_contexts(
    req: BatchDispatchRequest,
    normalized_order_ids: list[int],
    main_path: str,
    *,
    sync_bom_files: bool = True,
):
    decisions = _normalize_decisions(req.decisions)
    supplements = _normalize_supplements(req.supplements)
    order_decisions = _normalize_order_decisions(req.order_decisions)
    order_supplements = _normalize_order_supplements(req.order_supplements)
    sample_order_ids = set(_normalize_order_ids(req.sample_order_ids))

    decision_allocations = build_order_decision_allocations(
        normalized_order_ids,
        decisions,
        include_none=True,
    )
    for order_id, scoped in order_decisions.items():
        decision_allocations.setdefault(order_id, {}).update(scoped)

    supplement_allocations = _merge_order_supplement_allocations_service(
        normalized_order_ids,
        supplements,
        order_supplements,
        allocator=build_order_supplement_allocations,
    )

    contexts = []
    for order_id in normalized_order_ids:
        order, groups, all_components = _prepare_dispatch_context(
            order_id,
            main_path,
            sync_bom_files=sync_bom_files,
        )
        contexts.append(DispatchContext(
            order=order,
            groups=groups,
            all_components=all_components,
            decisions={
                part: decision
                for part, decision in (decision_allocations.get(int(order["id"]), {}) or {}).items()
                if decision != "None"
            },
            supplements=supplement_allocations.get(int(order["id"]), {}),
            is_sample=int(order["id"]) in sample_order_ids,
        ))
    return contexts, supplement_allocations


def _execute_dispatch(
    order: dict,
    groups: list[dict],
    all_components: list[dict],
    main_path: str,
    decisions: dict[str, str],
    supplements: dict[str, float] | None = None,
    is_sample: bool = False,
) -> dict:
    return execute_dispatch_context(
        DispatchContext(
            order=order,
            groups=groups,
            all_components=all_components,
            decisions=decisions,
            supplements=supplements or {},
            is_sample=is_sample,
        ),
        main_path,
        merge_executor=merge_row_to_main,
        backup_dir=str(BACKUP_DIR),
    )


def _load_active_merge_draft_context(
    draft_id: int,
    main_path: str,
    *,
    sync_bom_files: bool = True,
):
    draft = db.get_merge_draft(draft_id)
    if not draft or draft.get("status") != "active":
        raise HTTPException(404, "找不到可提交的副檔草稿")

    resolved_main_path = db.resolve_managed_path(str(main_path or "").strip(), "main_file_path")
    draft_main_path = db.resolve_managed_path(str(draft.get("main_file_path") or "").strip(), "main_file_path")
    if draft_main_path and Path(draft_main_path) != Path(resolved_main_path):
        raise HTTPException(400, "主檔路徑已變更，請重新整理副檔後再提交")

    if str(draft.get("main_file_mtime_ns") or "") != _current_main_signature(resolved_main_path):
        raise HTTPException(400, "主檔內容已變更，請先重新整理副檔")

    order_id = int(draft["order_id"])
    order, groups, all_components = _prepare_dispatch_context(
        order_id,
        resolved_main_path,
        sync_bom_files=sync_bom_files,
    )
    return DispatchContext(
        draft=draft,
        order=order,
        groups=groups,
        all_components=all_components,
        decisions=_normalize_decisions(db.get_order_decisions([order_id]).get(order_id, {})),
        supplements=_normalize_supplements((db.get_order_supplements([order_id]).get(order_id) or {})),
        is_sample=bool(draft.get("is_sample")),
    )


def _resolve_single_order_dispatch_plan(order_id: int, req: DecisionRequest, main_path: str):
    order, groups, all_components = _prepare_dispatch_context(order_id, main_path)
    decisions = _normalize_decisions(req.decisions)
    supplements = _normalize_supplements(req.supplements)
    context = DispatchContext(
        order=order,
        groups=groups,
        all_components=all_components,
        decisions=decisions,
        supplements=supplements,
        is_sample=bool(req.is_sample),
    )
    supplement_allocations = (
        build_order_supplement_allocations([order_id], supplements)
        if supplements
        else None
    )
    return build_dispatch_plan(
        main_path,
        [context],
        preview_builder=preview_order_batches,
        moq_map=_get_effective_moq(main_path),
        st_inventory_stock=_get_st_inventory_stock(),
        supplement_allocations=supplement_allocations,
    )


def _resolve_batch_dispatch_plan(
    req: BatchDispatchRequest,
    normalized_order_ids: list[int],
    main_path: str,
    *,
    apply_request_overrides: bool = True,
    refresh_drafts: bool = True,
):
    sample_order_ids = set(_normalize_order_ids(req.sample_order_ids))
    draft_id_map = db.get_active_merge_draft_ids_by_order_ids(normalized_order_ids)
    missing_orders = [order_id for order_id in normalized_order_ids if order_id not in draft_id_map]
    if missing_orders and draft_id_map and not req.reset_stored:
        raise HTTPException(400, "有訂單還沒有副檔草稿，請先 merge 生成副檔")

    if req.reset_stored:
        contexts, supplement_allocations = _build_reset_batch_dispatch_contexts(
            req,
            normalized_order_ids,
            main_path,
            sync_bom_files=refresh_drafts,
        )
        use_drafts = False
    elif draft_id_map:
        if refresh_drafts:
            rebuild_merge_drafts(normalized_order_ids)
        contexts = [
            DispatchContext.from_value(_load_active_merge_draft_context(
                draft_id_map[order_id],
                main_path,
                sync_bom_files=refresh_drafts,
            ))
            for order_id in normalized_order_ids
        ]
        if apply_request_overrides:
            contexts, supplement_allocations = _apply_request_overrides_to_contexts(contexts, normalized_order_ids, req)
        else:
            supplement_allocations = build_context_supplement_allocations(contexts)
        use_drafts = True
    else:
        decisions = _normalize_decisions(req.decisions)
        supplements = _normalize_supplements(req.supplements)
        order_decisions = _normalize_order_decisions(req.order_decisions)
        order_supplements = _normalize_order_supplements(req.order_supplements)
        decision_allocations = _merge_order_decision_allocations(
            normalized_order_ids,
            decisions,
            order_decisions,
            include_none=True,
        )
        supplement_allocations = _merge_order_supplement_allocations(
            normalized_order_ids,
            supplements,
            order_supplements,
        )
        contexts = []
        for order_id in normalized_order_ids:
            order, groups, all_components = _prepare_dispatch_context(
                order_id,
                main_path,
                sync_bom_files=refresh_drafts,
            )
            contexts.append(DispatchContext(
                order=order,
                groups=groups,
                all_components=all_components,
                decisions=decision_allocations.get(int(order["id"]), {}),
                supplements=supplement_allocations.get(int(order["id"]), {}),
                is_sample=int(order["id"]) in sample_order_ids,
            ))
        use_drafts = False

    plan = build_dispatch_plan(
        main_path,
        contexts,
        preview_builder=preview_order_batches,
        moq_map=_get_effective_moq(main_path),
        st_inventory_stock=_get_st_inventory_stock(),
        use_drafts=use_drafts,
        supplement_allocations=supplement_allocations,
    )
    plan.reset_stored = bool(req.reset_stored)
    return plan


def _resolve_draft_commit_plan(draft_id: int, main_path: str):
    context = DispatchContext.from_value(_load_active_merge_draft_context(draft_id, main_path))
    return build_dispatch_plan(
        main_path,
        [context],
        preview_builder=preview_order_batches,
        moq_map=_get_effective_moq(main_path),
        st_inventory_stock=_get_st_inventory_stock(),
        use_drafts=True,
        supplement_allocations=build_context_supplement_allocations([context]),
    )


@serialized_draft_files
def _apply_batch_draft_updates(
    req: BatchDispatchRequest,
    *,
    write_files: bool = True,
    sync_bom_files: bool = True,
) -> tuple[list[int], list[dict], dict[int, dict]]:
    normalized_order_ids = _normalize_order_ids(req.order_ids)
    if not normalized_order_ids:
        raise HTTPException(400, "請先選擇要更新副檔的訂單")

    draft_id_map = db.get_active_merge_draft_ids_by_order_ids(normalized_order_ids)
    missing_orders = [order_id for order_id in normalized_order_ids if order_id not in draft_id_map]
    if missing_orders:
        raise HTTPException(400, "部分訂單已發料或尚未建立副檔，請重新整理頁面後再試")

    decision_updates = build_order_decision_allocations(
        normalized_order_ids,
        req.decisions,
        include_none=True,
    )
    scoped_decisions = _normalize_order_decisions(req.order_decisions)
    decision_allocations = {
        order_id: _merge_decision_updates(
            order_id,
            {
                **decision_updates.get(order_id, {}),
                **scoped_decisions.get(order_id, {}),
            },
        )
        for order_id in normalized_order_ids
    }
    supplement_allocations = _merge_order_supplement_allocations(
        normalized_order_ids,
        req.supplements,
        _normalize_order_supplements(req.order_supplements),
    )
    db.replace_order_decisions(normalized_order_ids, decision_allocations)
    db.replace_order_supplements(normalized_order_ids, supplement_allocations)
    db.set_merge_draft_sample_flags(
        normalized_order_ids,
        set(_normalize_order_ids(req.sample_order_ids)),
    )
    if write_files and sync_bom_files:
        refreshed = rebuild_merge_drafts(normalized_order_ids)
    else:
        refreshed = rebuild_merge_drafts(
            normalized_order_ids,
            write_files=write_files,
            sync_bom_files=sync_bom_files,
        )
    drafts = get_schedule_draft_map()
    return normalized_order_ids, refreshed, drafts


def _summarize_negative_shortages(shortages: list[dict]) -> list[dict]:
    grouped: dict[str, dict] = {}
    for item in shortages or []:
        part = str(item.get("part_number") or "").strip().upper()
        if not part:
            continue
        try:
            resulting_stock = float(item.get("resulting_stock"))
        except (TypeError, ValueError):
            continue
        if resulting_stock >= 0:
            continue

        current = grouped.setdefault(part, {
            "part_number": part,
            "description": str(item.get("description") or ""),
            "resulting_stock": resulting_stock,
            "shortage_amount": float(item.get("shortage_amount") or 0),
            "order_id": item.get("order_id"),
            "batch_code": str(item.get("batch_code") or ""),
            "model": str(item.get("model") or item.get("bom_model") or ""),
            "bom_model": str(item.get("bom_model") or ""),
            "po_number": str(item.get("po_number") or ""),
            "order_ids": [],
        })
        if resulting_stock < float(current["resulting_stock"]):
            current["resulting_stock"] = resulting_stock
            current["shortage_amount"] = float(item.get("shortage_amount") or 0)
        order_id = item.get("order_id")
        if order_id is not None and order_id not in current["order_ids"]:
            current["order_ids"].append(order_id)

    return sorted(grouped.values(), key=lambda row: row["part_number"])


# ── Upload schedule ───────────────────────────────────────────────────────────

@router.post("/schedule/orders", status_code=201)
def create_order(req: CreateOrderRequest):
    if req.insert_before_code:
        import openpyxl
        from ..services.main_insertion import validate_insertion_anchor
        workbook = openpyxl.load_workbook(_require_existing_main_path(), read_only=True)
        try:
            validate_insertion_anchor(workbook.active, req.insert_before_code)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        finally:
            workbook.close()
    try:
        order = db.create_manual_order(req.dict())
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    db.log_activity("新增單據", f"手動新增 {order['code']} / {order['po_number']} / {order['model']}")
    return order


@router.get("/schedule/orders/lookup")
def lookup_order(po: str = "", model: str = ""):
    """新增單據用：依 PO + 機種唯讀查網站與正航，帶出 PCB 候選、正航 S/C 資訊與重複單據提醒。"""
    from ..services.order_lookup import lookup_order_defaults
    return lookup_order_defaults(po, model)


@router.post("/schedule/upload")
async def upload_schedule(file: UploadFile = File(...)):
    ext = Path(file.filename or "").suffix.lower()
    if ext not in {".xlsx", ".xls", ".xlsm"}:
        raise HTTPException(400, "僅支援 xlsx / xls / xlsm")

    content = await file.read()
    return await run_in_threadpool(_import_schedule_upload, ext, file.filename, content)


@_serialized_handler
def _import_schedule_upload(ext: str, filename: str | None, content: bytes) -> dict:
    dest = SCHEDULE_DIR / f"schedule{ext}"
    dest.write_bytes(content)

    rows = parse_schedule(str(dest))
    row_dicts = [r.dict() for r in rows]
    diff = db.upsert_orders_from_schedule(row_dicts)

    db.set_setting("schedule_file_path", str(dest))
    db.set_setting("schedule_filename", filename or dest.name)
    db.set_setting("schedule_loaded_at", datetime.now().isoformat())

    summary_parts = [f"共 {len(rows)} 筆"]
    if diff["added"]:
        summary_parts.append(f"新增 {diff['added']}")
    if diff["updated"]:
        summary_parts.append(f"更新 {diff['updated']}")
    if diff["skipped"]:
        summary_parts.append(f"已發料跳過 {diff['skipped']}")
    if diff["removed"]:
        summary_parts.append(f"移除 {diff['removed']}")
    db.log_activity("schedule_upload", f"{filename}：{'、'.join(summary_parts)}")

    return {
        "ok": True,
        "row_count": len(rows),
        "filename": filename,
        "loaded_at": db.get_setting("schedule_loaded_at"),
        "diff": diff,
    }


# ── 清理重複 PO（pending 與已發料重複）────────────────────────────────────

@router.post("/schedule/dedup")
@_serialized_handler
def dedup_schedule():
    """比對 pending/merged 與已發料訂單，移除 PO 重複的待處理項。"""
    result = db.remove_duplicate_pending_orders()
    if result["removed"]:
        db.log_activity("排程清理", f"移除 {result['removed']} 筆重複 PO")
    return result


# ── Get orders by status ─────────────────────────────────────────────────────

@router.get("/schedule/orders/archived")
def archived_orders():
    return {"rows": db.list_archived_orders()}


@router.post("/schedule/orders/{order_id}/unarchive")
@_serialized_handler
def unarchive_order(order_id: int):
    if not db.unarchive_order(order_id):
        raise HTTPException(status_code=404, detail="找不到訂單")
    return {"ok": True}


@router.get("/schedule/rows")
def get_schedule_rows():
    """回傳未完成的訂單（pending + merged）。"""
    orders = db.get_orders(["pending", "merged"])
    dispatched_count = len(db.get_orders(["dispatched", "completed"]))
    order_ids = [int(order["id"]) for order in orders if order.get("id") is not None]
    return {
        "rows": orders,
        "loaded_at": db.get_setting("schedule_loaded_at"),
        "filename": db.get_setting("schedule_filename"),
        "completed_count": dispatched_count,
        "dispatched_consumption": _get_active_dispatched_consumption(),
        "decisions": db.get_all_decisions(),
        "merge_drafts": get_schedule_draft_map(),
        "order_supplements": db.get_order_supplements(order_ids) if order_ids else {},
        "order_supplement_details": db.get_order_supplement_details(order_ids) if order_ids else {},
        "order_substitution_allocations": db.get_order_substitution_allocations(order_ids) if order_ids else {},
    }


@router.get("/schedule/completed")
def get_completed_rows():
    """回傳已發料/已完成的訂單 + 資料夾清單。"""
    orders = db.get_orders(["dispatched", "completed"])
    folders = db.get_dispatch_folders()
    order_ids = [int(order["id"]) for order in orders if order.get("id") is not None]
    return {
        "rows": orders,
        "folders": folders,
        "committed_merge_drafts": get_committed_schedule_draft_map(order_ids),
        "rollback_availability": build_dispatch_rollback_availability(orders),
    }


@router.post("/schedule/orders/move-folder")
@_serialized_handler
def move_orders_to_folder(req: dict):
    order_ids = req.get("order_ids", [])
    folder = req.get("folder", "")
    if not order_ids:
        raise HTTPException(400, "請選擇訂單")
    db.move_orders_to_folder(order_ids, folder)
    db.log_activity("move_folder", f"{len(order_ids)} 筆訂單移至「{folder or '未歸檔'}」")
    return {"ok": True}


@router.post("/schedule/completed/folders/move")
@_serialized_handler
def move_completed_folder(req: MoveCompletedFolderRequest):
    folder = _normalize_folder_path(req.folder)
    new_parent = _normalize_folder_path(req.new_parent)
    if not folder:
        raise HTTPException(400, "請選擇要搬移的資料夾")
    if new_parent == folder or new_parent.startswith(f"{folder}/"):
        raise HTTPException(400, "不能把資料夾搬到自己或自己的子資料夾裡")

    folder_name = folder.rsplit("/", 1)[-1]
    new_folder = "/".join(part for part in (new_parent, folder_name) if part)
    descendants = [
        path for path in db.get_dispatch_folders()
        if path == folder or path.startswith(f"{folder}/")
    ]
    if descendants:
        max_extra_depth = max(_folder_depth(path) - _folder_depth(folder) for path in descendants)
    else:
        max_extra_depth = 0
    if _folder_depth(new_folder) + max_extra_depth > 3:
        raise HTTPException(400, "搬移後資料夾會超過 3 層，請選擇較上層的位置")

    updated = db.move_completed_folder_tree(folder, new_folder)
    db.log_activity(
        "move_completed_folder",
        f"資料夾「{folder}」搬到「{new_parent or '最上層'}」，更新 {updated} 筆訂單",
    )
    return {"ok": True, "folders": db.get_dispatch_folders()}


@router.delete("/schedule/folders/{folder_name}")
@_serialized_handler
def delete_folder(folder_name: str):
    """刪除資料夾（訂單移回未歸檔）。"""
    db.move_orders_to_folder_by_name(folder_name)
    db.log_activity("delete_folder", f"刪除資料夾「{folder_name}」")
    return {"ok": True}


@router.get("/schedule/cancelled")
def get_cancelled_rows():
    orders = db.get_orders(["cancelled"])
    return {"rows": orders}


# ── Calculate shortage ────────────────────────────────────────────────────────

@router.get("/schedule/calculate")
def calculate_shortage():
    """用快照庫存 + 已發料隔離 + running balance 計算缺料。"""
    main_path = db.get_setting("main_file_path")
    if not main_path or not Path(main_path).exists():
        raise HTTPException(400, "請先上傳主檔")

    snapshot = _repair_legacy_snapshot_if_needed(main_path)
    if snapshot:
        snapshot_stock = {part: values["stock_qty"] for part, values in snapshot.items()}
        snapshot_moq = {part: values["moq"] for part, values in snapshot.items()}

        live_moq = read_moq(main_path)
        live_moq.update(snapshot_moq)
        moq = live_moq
    else:
        snapshot_stock = read_stock(main_path)
        moq = read_moq(main_path)

    # 快照是目前主檔基準，只扣快照之後新增的發料紀錄。
    dispatched_consumption = _get_active_dispatched_consumption()
    orders = db.get_orders(["pending", "merged"])
    bom_map = db.get_all_bom_components_by_model()

    results = calc_run(
        orders,
        bom_map,
        snapshot_stock,
        moq,
        dispatched_consumption,
        _get_st_inventory_stock(),
        db.list_bom_substitution_rules(active_only=True),
        db.get_order_substitution_allocations([int(order["id"]) for order in orders]),
    )
    return {"results": [_without_customer_supplied(r) for r in results]}


def _without_customer_supplied(result: dict) -> dict:
    """R-D1：客供料（料號 -TAB 結尾）不列入缺料清單，訂單狀態也不因它算缺料（只影響顯示，不動計算本身）。"""
    if result.get("status") not in ("shortage", "ok"):
        return result
    shortages = [
        s for s in result.get("shortages") or []
        if not is_customer_supplied(s.get("part_number"))
    ]
    return {**result, "shortages": shortages, "status": "shortage" if shortages else "ok"}


# ── Order status changes ──────────────────────────────────────────────────────

@router.post("/schedule/batch-merge")
def batch_merge(req: BatchMergeRequest):
    """批次將 pending 訂單改為 merged。"""
    if not req.order_ids:
        raise HTTPException(400, "請選擇要 merge 的訂單")
    # R-H4：任何一筆沒有 BOM 就整批不執行（寫入任何東西之前先擋）
    _require_bom_for_all_orders(req.order_ids, _MISSING_BOM_MERGE_NOTE)
    t0 = time.monotonic()
    db.batch_merge_orders(req.order_ids)
    if req.reset_stored:
        # 重算模式：忽略 db 已存的 decisions / supplements，讓 rebuild 從 calc + lookahead 重新算
        db.replace_order_decisions(req.order_ids, {})
        db.replace_order_supplements(req.order_ids, {})
        log.info("[batch_merge] reset_stored=True, cleared decisions/supplements for %d orders", len(req.order_ids))
    log.info("[batch_merge] status updated, rebuilding drafts for %d orders...", len(req.order_ids))
    drafts = rebuild_merge_drafts(req.order_ids)
    log.info("[batch_merge] done in %.1fs, %d drafts created", time.monotonic() - t0, len(drafts))
    db.log_activity("batch_merge", f"批次 merge {len(req.order_ids)} 筆訂單")
    db.create_alert(AlertType.BATCH_MERGE_DONE, f"批次 merge 完成，共 {len(req.order_ids)} 筆")
    return {"ok": True, "count": len(req.order_ids), "draft_count": len(drafts)}


@router.post("/schedule/auto-merge")
@_serialized_handler
def auto_merge():
    """自動 merge：交期 ≤ 下下個月底的 pending 訂單。"""
    today = date.today()
    cutoff = (today + relativedelta(months=2)).replace(day=1) + relativedelta(months=1) - relativedelta(days=1)
    cutoff_str = cutoff.isoformat()

    orders = db.get_orders(["pending"])
    to_merge = [o["id"] for o in orders if (o.get("delivery_date") or o.get("ship_date") or "9999-99-99") <= cutoff_str]

    if to_merge:
        db.batch_merge_orders(to_merge)
        db.log_activity("auto_merge", f"自動 merge {len(to_merge)} 筆（截止 {cutoff_str}）")
        db.create_alert(AlertType.BATCH_MERGE_DONE, f"自動 merge {len(to_merge)} 筆（截止 {cutoff_str}）")

    return {"ok": True, "merged_count": len(to_merge), "cutoff": cutoff_str}


@router.patch("/schedule/orders/{order_id}/delivery")
@_serialized_handler
def update_delivery(order_id: int, req: UpdateDeliveryRequest):
    """改交期。已發料的訂單會跳警報。"""
    order = db.get_order(order_id)
    if not order:
        raise HTTPException(404, "找不到此訂單")

    old_date = order.get("delivery_date") or order.get("ship_date") or "未知"

    alert_created = False
    if order["status"] in ("dispatched", "completed"):
        db.create_alert(
            AlertType.DELIVERY_CHANGE,
            f"訂單 {order['po_number']} ({order['model']}) 已發料，客人改交期 {old_date} → {req.delivery_date}",
            order_id=order_id,
        )
        alert_created = True

    db.update_order(order_id, delivery_date=req.delivery_date, ship_date=req.delivery_date)
    db.log_activity("delivery_changed", f"訂單 {order['po_number']} 交期 {old_date} → {req.delivery_date}")
    return {"ok": True, "alert": alert_created}


@router.patch("/schedule/orders/{order_id}/qty")
@_serialized_handler
def update_order_qty(order_id: int, req: UpdateOrderQtyRequest):
    """單筆改訂單數量：只改網站 DB 的 orders.order_qty，不動正航。已發料 / 已取消 / 已封存的單不能改。"""
    order = db.get_order(order_id)
    if not order:
        raise HTTPException(404, "找不到此訂單")
    if order.get("status") not in ("pending", "merged") or order.get("archived_at"):
        raise HTTPException(409, "只能修改未發料（待排程 / 已 merge）的訂單數量")

    old_qty = order.get("order_qty")
    old_text = "未知" if old_qty is None else (f"{old_qty:g}" if isinstance(old_qty, float) else str(old_qty))
    db.update_order(order_id, order_qty=req.order_qty)
    db.log_activity(
        "order_qty_changed",
        f"訂單 {order['po_number']} ({order['model']}) 數量 {old_text} → {req.order_qty}",
    )

    # 有副檔：沿用既有 rebuild_merge_drafts 重新產生（所有 active 副檔共用 running stock，一起重算）；
    # 重建失敗（例如主檔不在）時回 merged_draft_stale，讓前端提示需重新產生
    merged_draft_rebuilt = False
    merged_draft_stale = False
    if db.get_active_merge_draft_for_order(order_id):
        active_order_ids = [int(item["order_id"]) for item in db.get_active_merge_drafts()
                            if item.get("order_id") is not None]
        try:
            rebuild_merge_drafts(active_order_ids)
            merged_draft_rebuilt = True
        except Exception as exc:
            log.warning("改數量後重新產生副檔失敗（order %s）：%s", order_id, exc)
            merged_draft_stale = True

    return {
        "ok": True,
        "order_qty": req.order_qty,
        "merged_draft_rebuilt": merged_draft_rebuilt,
        "merged_draft_stale": merged_draft_stale,
    }


@router.patch("/schedule/orders/{order_id}/remark")
@_serialized_handler
def update_order_remark(order_id: int, req: UpdateOrderRemarkRequest):
    """單筆改訂單備註：只改網站 DB 的 orders.remark，不動正航。已發料 / 已取消 / 已封存的單不能改。
    備註不影響數量與庫存計算，副檔也沒有存備註副本，所以不重建副檔。"""
    order = db.get_order(order_id)
    if not order:
        raise HTTPException(404, "找不到此訂單")
    if order.get("status") not in ("pending", "merged") or order.get("archived_at"):
        raise HTTPException(409, "只能修改未發料（待排程 / 已 merge）的訂單備註")

    old_remark = order.get("remark") or ""
    db.update_order(order_id, remark=req.remark)
    db.log_activity(
        "order_remark_changed",
        f"訂單 {order['po_number']} ({order['model']}) 備註 {old_remark} → {req.remark}",
    )
    return {"ok": True, "remark": req.remark}


@router.delete("/schedule/orders/{order_id}")
@_serialized_handler
@serialized_draft_files
def delete_order(order_id: int):
    """單筆刪除訂單：只刪網站 DB，不動正航。只限未封存的待排程 / 已 merge 單。
    這張單的副檔、補料設定、決策、替代料配置與 orders 列在同一個交易內刪除；
    有發料 / 不良品等歷史紀錄的單不准刪（409）。刪完再重建其他 active 副檔。"""
    order = db.get_order(order_id)
    if not order:
        raise HTTPException(404, "找不到此訂單")
    if order.get("status") not in ("pending", "merged") or order.get("archived_at"):
        raise HTTPException(409, "只能刪除未發料（待排程 / 已 merge）的訂單")

    qty = order.get("order_qty")
    qty_text = "未知" if qty is None else (f"{qty:g}" if isinstance(qty, float) else str(qty))
    detail = f"刪除訂單 {order['po_number']} ({order['model']}) 數量 {qty_text}"
    try:
        result = delete_order_and_refresh(order_id, "order_deleted", detail)
    except db.OrderDeleteBlocked as exc:
        raise HTTPException(409, str(exc))
    return {"ok": True, **result}


@router.post("/schedule/orders/{order_id}/cancel")
@_serialized_handler
@serialized_draft_files
def cancel_order(order_id: int):
    """取消訂單。已發料的會跳警報。"""
    order = db.get_order(order_id)
    if not order:
        raise HTTPException(404, "找不到此訂單")

    if order["status"] in ("dispatched", "completed"):
        db.create_alert(
            AlertType.CANCELLATION,
            f"訂單 {order['po_number']} ({order['model']}) 已發料，客人要求取消",
            order_id=order_id,
        )
        db.log_activity("cancel_alert", f"已發料訂單 {order['po_number']} 被要求取消")
        return {"ok": True, "alert": True, "message": "已發料訂單，已建立警報，請人工處理"}

    db.update_order(order_id, status="cancelled")
    db.log_activity("order_cancelled", f"訂單 {order['po_number']} 已取消")
    return {"ok": True, "alert": False}


@router.post("/schedule/orders/{order_id}/restore")
@_serialized_handler
def restore_order(order_id: int):
    """恢復已取消的訂單。"""
    order = db.get_order(order_id)
    if not order:
        raise HTTPException(404, "找不到此訂單")
    if order["status"] != "cancelled":
        raise HTTPException(400, "只能恢復已取消的訂單")
    db.update_order(order_id, status="pending")
    db.log_activity("order_restored", f"訂單 {order['po_number']} 已恢復")
    return {"ok": True}


# ── Dispatch (complete + merge) ───────────────────────────────────────────────

@router.post("/schedule/orders/{order_id}/dispatch")
@_serialized_handler
def dispatch_order(order_id: int, req: DecisionRequest):
    """
    標記訂單為已發料，每份 BOM 分別 merge 到主檔。
    """
    main_path = _require_existing_main_path()
    plan = _resolve_single_order_dispatch_plan(order_id, req, main_path)
    result = commit_dispatch_plan(
        plan,
        merge_executor=merge_row_to_main,
        batch_merge_executor=merge_order_batches_to_main,
        backup_dir=str(BACKUP_DIR),
        rollback_executor=_rollback_dispatch_sessions,
        execute_dispatcher=_execute_dispatch if len(plan.contexts) == 1 else None,
        snapshot_refresher=refresh_snapshot_from_main,
    )
    return result.results[0]


@router.post("/schedule/main-write-preview")
@_serialized_handler
def preview_main_write(req: BatchDispatchRequest):
    normalized_order_ids = _normalize_order_ids(req.order_ids)
    if not normalized_order_ids:
        raise HTTPException(400, "請先選擇要預覽寫入主檔的訂單")

    main_path = _require_existing_main_path()
    plan = _resolve_batch_dispatch_plan(
        req,
        normalized_order_ids,
        main_path,
        apply_request_overrides=False,
        refresh_drafts=False,
    )
    return plan.to_preview_response()


_CALC_PREVIEW_CACHE: dict[str, tuple[float, dict]] = {}
_CALC_PREVIEW_CACHE_LOCK = threading.Lock()
_CALC_PREVIEW_CACHE_TTL_SECONDS = 10.0
_CALC_PREVIEW_CACHE_MAX_ENTRIES = 32


def _calc_preview_cache_key(req: BatchDispatchRequest, order_ids: list[int], main_path: str) -> str:
    try:
        main_mtime = Path(main_path).stat().st_mtime_ns
    except OSError:
        main_mtime = 0
    drafts_version = db.get_setting("merge_drafts_version") or db.get_latest_merge_draft_updated_at()
    manual_moq = db.get_manual_snapshot_moq()
    payload = json.dumps(
        {
            "order_ids": order_ids,
            "decisions": req.decisions,
            "supplements": req.supplements,
            "order_decisions": req.order_decisions,
            "order_supplements": req.order_supplements,
            "sample_order_ids": sorted(req.sample_order_ids or []),
            "reset_stored": bool(req.reset_stored),
            "main_mtime": main_mtime,
            "drafts_version": str(drafts_version or ""),
            "manual_moq": manual_moq,
        },
        sort_keys=True,
        ensure_ascii=False,
        default=str,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _get_cached_calc_preview(cache_key: str) -> dict | None:
    now = time.monotonic()
    with _CALC_PREVIEW_CACHE_LOCK:
        entry = _CALC_PREVIEW_CACHE.get(cache_key)
        if entry and entry[0] > now:
            return entry[1]
        if entry:
            _CALC_PREVIEW_CACHE.pop(cache_key, None)
    return None


def _store_cached_calc_preview(cache_key: str, response: dict) -> None:
    now = time.monotonic()
    with _CALC_PREVIEW_CACHE_LOCK:
        if len(_CALC_PREVIEW_CACHE) >= _CALC_PREVIEW_CACHE_MAX_ENTRIES:
            expired = [key for key, (expiry, _) in _CALC_PREVIEW_CACHE.items() if expiry <= now]
            for key in expired:
                _CALC_PREVIEW_CACHE.pop(key, None)
            while len(_CALC_PREVIEW_CACHE) >= _CALC_PREVIEW_CACHE_MAX_ENTRIES:
                _CALC_PREVIEW_CACHE.pop(next(iter(_CALC_PREVIEW_CACHE)), None)
        _CALC_PREVIEW_CACHE[cache_key] = (now + _CALC_PREVIEW_CACHE_TTL_SECONDS, response)


@router.post("/schedule/calc-preview")
def calc_preview(req: BatchDispatchRequest):
    # 必須是 sync def（FastAPI 會丟 threadpool）：先前是 async def 直接做重計算，
    # 一個 preview 就凍住整個 event loop，工作區連打幾個字全站請求（含寫主檔）跟著逾時。
    normalized_order_ids = _normalize_order_ids(req.order_ids)
    if not normalized_order_ids:
        raise HTTPException(400, "請先選擇要計算的訂單")

    main_path = _require_existing_main_path()
    cache_key = _calc_preview_cache_key(req, normalized_order_ids, main_path)
    cached = _get_cached_calc_preview(cache_key)
    if cached is not None:
        return cached

    plan = _resolve_batch_dispatch_plan(
        req,
        normalized_order_ids,
        main_path,
        refresh_drafts=False,
    )
    response = plan.to_preview_response()
    _store_cached_calc_preview(cache_key, response)
    return response


def _orders_missing_bom(order_ids: list[int]) -> list[dict]:
    """批次扣帳前的 BOM 預檢（v2026.11.04.7）：回傳沒有網站 BOM（或 BOM 沒有零件）的訂單清單。
    找不到的訂單不在這裡判斷（後續流程會回報）。"""
    missing: list[dict] = []
    cache: dict[str, bool] = {}
    for order_id in order_ids:
        order = db.get_order(order_id)
        if not order:
            continue
        model_key = str(order.get("model") or "").strip().upper()
        if model_key not in cache:
            files = db.get_bom_files_by_models([model_key]) if model_key else []
            cache[model_key] = any(db.get_bom_components(bf["id"]) for bf in files)
        if not cache[model_key]:
            missing.append({
                "order_id": int(order_id),
                "po_number": str(order.get("po_number") or ""),
                "code": str(order.get("code") or ""),
                "model": str(order.get("model") or ""),
            })
    return missing


_MISSING_BOM_DEDUCT_NOTE = "這批全部沒有扣帳（主檔未寫入任何一筆）"
_MISSING_BOM_MERGE_NOTE = "這批全部沒有執行 Merge（沒有任何一筆訂單改狀態，也沒有建立副檔或寫入主檔）"


def _format_missing_bom_message(missing: list[dict], result_note: str = _MISSING_BOM_DEDUCT_NOTE) -> str:
    labels = []
    for item in missing:
        name = item.get("po_number") or item.get("code") or f"#{item.get('order_id')}"
        labels.append(f"{name}（機種 {item.get('model') or '未填'}）")
    return (
        f"有 {len(missing)} 筆訂單沒有網站 BOM，{result_note}："
        + "、".join(labels)
        + "。請先上傳 BOM，或取消勾選這些訂單後再試。"
    )


def _require_bom_for_all_orders(order_ids: list[int], result_note: str = _MISSING_BOM_DEDUCT_NOTE) -> None:
    """全有或全無：任何一筆缺 BOM 就整批不執行，並列出缺 BOM 的訂單 / 機種。"""
    missing = _orders_missing_bom(order_ids)
    if missing:
        raise HTTPException(400, _format_missing_bom_message(missing, result_note))


@router.post("/schedule/batch-dispatch")
def batch_dispatch(req: BatchDispatchRequest):
    if not req.order_ids:
        raise HTTPException(400, "請選擇要發料的訂單")

    normalized_order_ids = _normalize_order_ids(req.order_ids)
    if not normalized_order_ids:
        raise HTTPException(400, "請選擇要發料的訂單")

    _require_bom_for_all_orders(normalized_order_ids)
    main_path = _require_existing_main_path()
    plan = _resolve_batch_dispatch_plan(req, normalized_order_ids, main_path)

    result = commit_dispatch_plan(
        plan,
        merge_executor=merge_row_to_main,
        batch_merge_executor=merge_order_batches_to_main,
        backup_dir=str(BACKUP_DIR),
        rollback_executor=_rollback_dispatch_sessions,
        execute_dispatcher=_execute_dispatch if len(plan.contexts) == 1 else None,
        snapshot_refresher=refresh_snapshot_from_main,
    )
    db.log_activity("batch_dispatch", f"批次發料 {result.count} 筆訂單，合計 {result.merged_parts} 筆 merge")
    return {
        "ok": True,
        "count": result.count,
        "merged_parts": result.merged_parts,
        "order_ids": result.order_ids,
        "shortages": result.shortages,
        "reconcile": result.reconcile,
    }


@router.put("/schedule/shortage-settings")
@_serialized_handler
@serialized_draft_files
def update_schedule_shortage_settings(req: BatchDispatchRequest):
    normalized_order_ids = _normalize_order_ids(req.order_ids)
    if not normalized_order_ids:
        raise HTTPException(400, "請先選擇要更新的訂單")
    if any((db.get_order(order_id) or {}).get("status") in ("dispatched", "completed") for order_id in normalized_order_ids):
        raise HTTPException(409, "部分訂單已發料，補料設定沒有更改，請重新整理頁面後再試")

    decision_updates = build_order_decision_allocations(
        normalized_order_ids,
        req.decisions,
        include_none=True,
    )
    scoped_decisions = _normalize_order_decisions(req.order_decisions)
    decision_allocations = {
        order_id: _merge_decision_updates(
            order_id,
            {
                **decision_updates.get(order_id, {}),
                **scoped_decisions.get(order_id, {}),
            },
        )
        for order_id in normalized_order_ids
    }
    supplement_updates = _normalize_order_supplement_updates(req.order_supplements)
    supplement_allocations = {
        order_id: _merge_supplement_updates(
            order_id,
            supplement_updates.get(order_id, {}),
        )
        for order_id in normalized_order_ids
    }
    supplement_note_updates = _normalize_order_supplement_notes(req.order_supplement_notes)

    db.replace_order_decisions(normalized_order_ids, decision_allocations)
    db.replace_order_supplements(normalized_order_ids, supplement_allocations, supplement_note_updates)

    active_draft_orders = list(dict.fromkeys(
        int(item["order_id"])
        for item in db.get_active_merge_drafts()
        if item.get("order_id") is not None
    ))
    if active_draft_orders:
        rebuild_merge_drafts(active_draft_orders)

    db.log_activity("shortage_settings_update", f"更新右側補料設定 {len(normalized_order_ids)} 筆")
    return {
        "ok": True,
        "count": len(normalized_order_ids),
        "order_supplement_details": db.get_order_supplement_details(normalized_order_ids),
    }


@router.get("/schedule/drafts")
def get_schedule_drafts():
    return {"drafts": get_schedule_draft_map()}


@router.put("/schedule/drafts")
@_serialized_handler
def update_selected_schedule_drafts(req: BatchDispatchRequest):
    normalized_order_ids, refreshed, drafts = _apply_batch_draft_updates(req)
    db.log_activity("merge_draft_batch_update", f"批次更新副檔 {len(normalized_order_ids)} 筆")
    return {
        "ok": True,
        "count": len(normalized_order_ids),
        "draft_count": len(refreshed),
        "drafts": {str(order_id): drafts.get(order_id) for order_id in normalized_order_ids},
    }


def _run_update_and_commit_drafts_job(job_id: str, req_payload: dict):
    req = BatchDispatchRequest(**req_payload)
    # 開始前再檢查一次（全有或全無）：缺 BOM 就整批不寫主檔
    _require_bom_for_all_orders(_normalize_order_ids(req.order_ids))
    normalized_order_ids, refreshed, _ = _apply_batch_draft_updates(
        req,
        write_files=False,
        sync_bom_files=False,
    )
    main_path = _require_existing_main_path()

    successes: list[dict] = []
    failures: list[dict] = []
    all_shortages: list[dict] = []
    all_reconcile_mismatches: list[dict] = []
    reconcile_checked_parts = 0
    reconcile_seen = False

    _store_commit_job(job_id, {
        "status": "running",
        "written": 0,
        "total": len(normalized_order_ids),
    })

    # 先把每筆訂單對應的 active draft 找出來；找不到的直接收進 failures（前置檢查）。
    draft_id_map = db.get_active_merge_draft_ids_by_order_ids(normalized_order_ids)
    target_order_ids: list[int] = []
    draft_id_by_order: dict[int, int] = {}
    for order_id in normalized_order_ids:
        draft_id = draft_id_map.get(order_id)
        if not draft_id:
            order = db.get_order(order_id) or {}
            failures.append({
                "order_id": order_id,
                "po_number": order.get("po_number", ""),
                "model": order.get("model", ""),
                "message": "找不到可提交的副檔草稿",
            })
            continue
        target_order_ids.append(order_id)
        draft_id_by_order[order_id] = int(draft_id)

    if target_order_ids:
        _store_commit_job(job_id, {"total": len(target_order_ids)})
        try:
            # 在「開始寫主檔之前」就把所有 context 一次載入完（此時主檔尚未被改），
            # 之後 commit_dispatch_plan 內部依序寫入不會再重新做 mtime 檢查，
            # 因此單一 plan 不會互相觸發「主檔內容已變更」。這跟 batch_dispatch 一致。
            contexts = [
                DispatchContext.from_value(
                    _load_active_merge_draft_context(
                        draft_id_by_order[order_id],
                        main_path,
                        sync_bom_files=False,
                    )
                )
                for order_id in target_order_ids
            ]
            contexts, supplement_allocations = _apply_request_overrides_to_contexts(contexts, target_order_ids, req)
            plan = build_dispatch_plan(
                main_path,
                contexts,
                preview_builder=preview_order_batches,
                moq_map=_get_effective_moq(main_path),
                st_inventory_stock=_get_st_inventory_stock(),
                use_drafts=True,
                supplement_allocations=supplement_allocations,
            )
            result = commit_dispatch_plan(
                plan,
                merge_executor=merge_row_to_main,
                batch_merge_executor=merge_order_batches_to_main,
                backup_dir=str(BACKUP_DIR),
                rollback_executor=_rollback_dispatch_sessions,
                execute_dispatcher=_execute_dispatch if len(plan.contexts) == 1 else None,
                snapshot_refresher=refresh_snapshot_from_main,
                progress_callback=lambda written, total, _result: _store_commit_job(job_id, {
                    "status": "running",
                    "written": written,
                    "total": total,
                }),
            )
            for item in result.results:
                item_order_id = int(item["order_id"])
                successes.append({
                    "order_id": item_order_id,
                    "draft_id": draft_id_by_order.get(item_order_id),
                    "merged_parts": int(item.get("merged_parts") or 0),
                })
            all_shortages.extend(result.shortages)
            reconcile = result.reconcile
            reconcile_seen = True
            reconcile_checked_parts += int(reconcile.get("checked_parts") or 0)
            all_reconcile_mismatches.extend(reconcile.get("mismatches") or [])
        except HTTPException as exc:
            # 單一 plan 是 all-or-nothing：任何一筆出錯 commit_dispatch_plan 會 rollback 全部並 raise。
            # 把所有目標訂單收進 failures，回 success_count=0，不要讓 API 直接 500。
            for order_id in target_order_ids:
                order = db.get_order(order_id) or {}
                failures.append({
                    "order_id": order_id,
                    "draft_id": draft_id_by_order.get(order_id),
                    "po_number": order.get("po_number", ""),
                    "model": order.get("model", ""),
                    "message": str(exc.detail),
                })
        except Exception as exc:
            log.exception("[update_and_commit_drafts] batch commit failed")
            for order_id in target_order_ids:
                order = db.get_order(order_id) or {}
                failures.append({
                    "order_id": order_id,
                    "draft_id": draft_id_by_order.get(order_id),
                    "po_number": order.get("po_number", ""),
                    "model": order.get("model", ""),
                    "message": str(exc),
                })

    negative_shortages = _summarize_negative_shortages(all_shortages)
    db.log_activity(
        "merge_draft_batch_force_commit",
        f"批次 merge 後強制寫主檔：成功 {len(successes)} 筆，失敗 {len(failures)} 筆，負庫存 {len(negative_shortages)} 項",
    )
    response = {
        "ok": not failures,
        "count": len(successes),
        "success_count": len(successes),
        "failure_count": len(failures),
        "draft_count": len(refreshed),
        "merged_parts": sum(int(item.get("merged_parts") or 0) for item in successes),
        "order_ids": [int(item["order_id"]) for item in successes],
        "successes": successes,
        "failures": failures,
        "shortages": all_shortages,
        "negative_shortages": negative_shortages,
        "force_write": True,
        "reconcile": {
            "ok": not all_reconcile_mismatches,
            "checked_parts": reconcile_checked_parts,
            "mismatches": all_reconcile_mismatches,
        } if reconcile_seen else {"ok": True, "checked_parts": 0, "mismatches": []},
    }
    _store_commit_job(job_id, {
        "status": "failed" if failures else "done",
        "written": len(successes) if not failures else 0,
        "total": len(target_order_ids) if target_order_ids else len(normalized_order_ids),
        "failures": failures,
        "negative_shortages": negative_shortages,
        "result": response,
    })
    return response


def _start_update_and_commit_drafts_job(req: BatchDispatchRequest) -> dict:
    payload = req.dict()
    initial_total = len(_normalize_order_ids(payload.get("order_ids") or []))
    with _COMMIT_JOBS_LOCK:
        for running_job in _COMMIT_JOBS.values():
            if running_job.get("status") == "running":
                job = _copy_commit_job(running_job)
                job["reused"] = True
                return job

        job_id = uuid.uuid4().hex
        now = _utc_now_iso()
        _COMMIT_JOBS[job_id] = {
            "job_id": job_id,
            "status": "running",
            "written": 0,
            "total": initial_total,
            "failures": [],
            "negative_shortages": [],
            "result": None,
            "created_at": now,
            "updated_at": now,
        }
        ordered = sorted(
            _COMMIT_JOBS.items(),
            key=lambda item: str(item[1].get("created_at") or ""),
            reverse=True,
        )
        for old_job_id, _old_job in ordered[_COMMIT_JOB_LIMIT:]:
            _COMMIT_JOBS.pop(old_job_id, None)
        job = _copy_commit_job(_COMMIT_JOBS[job_id])
        job["reused"] = False

    def worker():
        try:
            _run_update_and_commit_drafts_job(job_id, payload)
        except HTTPException as exc:
            failure = {"message": str(exc.detail)}
            _store_commit_job(job_id, {
                "status": "failed",
                "failures": [failure],
                "result": {
                    "ok": False,
                    "count": 0,
                    "success_count": 0,
                    "failure_count": 1,
                    "failures": [failure],
                    "shortages": [],
                    "negative_shortages": [],
                    "force_write": True,
                },
            })
        except Exception as exc:
            log.exception("[update_and_commit_drafts_job] commit job failed")
            failure = {"message": str(exc)}
            _store_commit_job(job_id, {
                "status": "failed",
                "failures": [failure],
                "result": {
                    "ok": False,
                    "count": 0,
                    "success_count": 0,
                    "failure_count": 1,
                    "failures": [failure],
                    "shortages": [],
                    "negative_shortages": [],
                    "force_write": True,
                },
            })

    thread = threading.Thread(target=worker, name=f"commit-drafts-{job_id[:8]}", daemon=True)
    thread.start()
    return job


@router.post("/schedule/update-and-commit-drafts")
def update_and_commit_drafts(req: BatchDispatchRequest):
    _require_bom_for_all_orders(_normalize_order_ids(req.order_ids))
    job = _start_update_and_commit_drafts_job(req)
    return {
        "ok": True,
        "job_id": job["job_id"],
        "status": job["status"],
        "written": job["written"],
        "total": job["total"],
        "created_at": job.get("created_at", ""),
        "reused": bool(job.get("reused")),
    }


@router.get("/schedule/commit-job/{job_id}")
def get_commit_job(job_id: str):
    job = _get_commit_job(job_id)
    if not job:
        raise HTTPException(404, "找不到寫主檔 job")
    return job


@router.get("/schedule/drafts/{draft_id}")
def get_schedule_draft_detail(draft_id: int):
    detail = get_draft_detail(draft_id)
    return {"ok": True, **detail}


@router.post("/schedule/drafts/download")
async def download_selected_schedule_drafts(req: BatchMergeRequest, request: Request):
    return await run_in_threadpool(lambda: download_selected_merge_drafts(req.order_ids, request=request))


@router.post("/schedule/completed/drafts/download")
async def download_selected_completed_schedule_drafts(req: BatchMergeRequest, request: Request):
    try:
        return await run_in_threadpool(lambda: download_selected_committed_merge_drafts(req.order_ids, request=request))
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


@router.get("/schedule/drafts/{draft_id}/download")
async def download_schedule_draft(draft_id: int, request: Request, file_id: int | None = None):
    return await run_in_threadpool(lambda: download_merge_draft(draft_id, file_id=file_id, request=request))


@router.put("/schedule/drafts/{draft_id}")
@_serialized_handler
@serialized_draft_files
def update_schedule_draft(draft_id: int, req: DecisionRequest):
    draft = db.get_merge_draft(draft_id)
    if not draft or draft.get("status") != "active":
        raise HTTPException(404, "找不到副檔草稿")
    order_id = int(draft["order_id"])
    decision_allocations = {
        order_id: _merge_decision_updates(order_id, req.decisions or {})
    }
    supplement_allocations = {
        order_id: _normalize_supplements(req.supplements or {})
    }
    db.replace_order_decisions([order_id], decision_allocations)
    db.replace_order_supplements([order_id], supplement_allocations)
    refreshed = rebuild_merge_drafts([order_id])

    current = db.get_active_merge_draft_for_order(order_id)
    if not current:
        raise HTTPException(404, "副檔草稿更新後不存在")
    db.log_activity("merge_draft_update", f"更新副檔草稿 {current['id']} / order {current['order_id']}")
    return {"ok": True, "draft": get_draft_detail(int(current["id"]))["draft"], "refreshed_count": len(refreshed)}


@router.delete("/schedule/drafts/{draft_id}")
@_serialized_handler
@serialized_draft_files
def delete_schedule_draft(draft_id: int):
    detail = get_draft_detail(draft_id)
    delete_merge_draft_and_refresh(draft_id)
    order = detail.get("order") or {}
    db.log_activity("merge_draft_delete", f"刪除副檔草稿 {draft_id} / {order.get('po_number', '')} {order.get('model', '')}")
    return {"ok": True, "draft_id": draft_id}


@router.post("/schedule/drafts/{draft_id}/commit")
def commit_schedule_draft(draft_id: int):
    main_path = _require_existing_main_path()
    plan = _resolve_draft_commit_plan(draft_id, main_path)
    result = commit_dispatch_plan(
        plan,
        merge_executor=merge_row_to_main,
        backup_dir=str(BACKUP_DIR),
        rollback_executor=_rollback_dispatch_sessions,
        execute_dispatcher=_execute_dispatch,
        snapshot_refresher=refresh_snapshot_from_main,
    )
    db.log_activity(
        "merge_draft_commit",
        f"提交副檔草稿 {draft_id} / {plan.contexts[0].order.get('po_number', '')} {plan.contexts[0].order.get('model', '')}",
    )
    return {
        "ok": True,
        "draft_id": draft_id,
        "order_id": plan.contexts[0].order_id,
        "merged_parts": result.merged_parts,
        "shortages": result.shortages,
        "reconcile": result.reconcile,
    }


# ── 副檔儲存 / 下載背景 job（Cloudflare 100 秒會 524；舊的同步端點保留相容）─────────

def _start_draft_job(kind: str, key: str, work, *, produces_file: bool = False) -> dict:
    try:
        job = draft_jobs.start_job(kind, key, work, produces_file=produces_file)
    except draft_jobs.DraftJobBusy as exc:
        raise HTTPException(409, {"message": str(exc), "job_id": exc.job.get("job_id", "")}) from exc
    return {"ok": True, "job_id": job["job_id"], "status": job["status"], "kind": job["kind"]}


def _order_ids_job_key(order_ids) -> str:
    return ",".join(str(order_id) for order_id in sorted(set(_normalize_order_ids(order_ids))))


@router.post("/schedule/drafts/{draft_id}/save-job")
def start_save_schedule_draft_job(draft_id: int, req: DecisionRequest):
    """儲存單一副檔（背景）：結果同 PUT /schedule/drafts/{draft_id}。"""
    draft = db.get_merge_draft(draft_id)
    if not draft or draft.get("status") != "active":
        raise HTTPException(404, "找不到副檔草稿")
    return _start_draft_job("draft-save", str(draft_id), lambda _work_dir: update_schedule_draft(draft_id, req))


@router.post("/schedule/drafts/save-job")
def start_save_selected_schedule_drafts_job(req: BatchDispatchRequest):
    """批次儲存副檔（背景）：結果同 PUT /schedule/drafts。"""
    key = _order_ids_job_key(req.order_ids)
    return _start_draft_job("drafts-save", key, lambda _work_dir: update_selected_schedule_drafts(req))


# 下載類 job 用 GET 開始：跟原本 GET 下載一樣在唯讀模式也能用（不改訂單與計算結果，只產生檔案）。
@router.get("/schedule/draft-download-job/draft/{draft_id}")
def start_download_schedule_draft_job(draft_id: int, file_id: int | None = None):
    """下載單一副檔（背景產生檔案）：檔案內容同 GET /schedule/drafts/{draft_id}/download。"""
    def work(work_dir: Path) -> dict:
        return build_draft_download_file(lambda: collect_merge_draft_download(draft_id, file_id=file_id), work_dir)
    return _start_draft_job("draft-download", str(draft_id), work, produces_file=True)


@router.get("/schedule/draft-download-job/selected")
def start_download_selected_schedule_drafts_job(order_ids: list[int] = Query(default=[])):
    """下載勾選訂單的副檔（背景）：檔案內容同 POST /schedule/drafts/download。"""
    def work(work_dir: Path) -> dict:
        return build_draft_download_file(lambda: collect_selected_merge_drafts_download(order_ids), work_dir)
    return _start_draft_job("drafts-download", _order_ids_job_key(order_ids), work, produces_file=True)


@router.get("/schedule/draft-download-job/completed")
def start_download_completed_schedule_drafts_job(order_ids: list[int] = Query(default=[])):
    """下載已發料副檔（背景重建）：檔案內容同 POST /schedule/completed/drafts/download。"""
    def work(work_dir: Path) -> dict:
        try:
            entries, archive_label = collect_selected_committed_merge_drafts_download(order_ids)
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from exc
        return build_download_file(entries, archive_label, work_dir)
    return _start_draft_job("completed-drafts-download", _order_ids_job_key(order_ids), work, produces_file=True)


@router.get("/schedule/draft-jobs/latest")
def get_latest_draft_job(kind: str = ""):
    """最近一個副檔 job（可用 kind 篩選）；沒有就回 status=none。"""
    return draft_jobs.get_latest_job(kind) or {"status": "none"}


@router.get("/schedule/draft-jobs/{job_id}")
def get_draft_job(job_id: str):
    job = draft_jobs.get_job(job_id)
    if not job:
        raise HTTPException(404, "找不到副檔處理紀錄（伺服器可能已重新啟動），請重新操作")
    return job


@router.get("/schedule/draft-jobs/{job_id}/file")
def get_draft_job_file(job_id: str, request: Request):
    file_info = draft_jobs.get_job_file(job_id)
    if not file_info or not Path(file_info["path"]).exists():
        raise HTTPException(404, "副檔檔案已過期或尚未產生，請重新下載")
    return maybe_server_save_response(request, file_info["path"], file_info["filename"], file_info["media_type"])


def _get_rollbackable_session(order_id: int) -> tuple[dict, dict]:
    order = db.get_order(order_id)
    if not order:
        raise HTTPException(404, "找不到此訂單")
    if order["status"] not in ("dispatched", "completed"):
        raise HTTPException(400, "只能反悔已發料訂單")
    session = db.get_active_dispatch_session(order_id)
    if not session:
        raise HTTPException(400, "找不到這筆訂單的發料歷史，無法反悔")
    return order, session


def _precise_order_summary(order: dict, session: dict) -> list[dict]:
    return [{
        "id": int(order["id"]),
        "po_number": order.get("po_number", ""),
        "model": order.get("model", ""),
        "status": order.get("status", ""),
        "restore_status": session.get("previous_status") or "merged",
    }]


@router.get("/schedule/orders/{order_id}/rollback-preview")
def rollback_order_preview(order_id: int, force: bool = False):
    precise_reason = ""
    if not force:
        order, session = _get_rollbackable_session(order_id)
        evaluation = evaluate_precise_rollback(session)
        if evaluation.get("ok"):
            return {
                "ok": True,
                "mode": "precise",
                "count": 1,
                "backup_path": session.get("backup_path", ""),
                "orders": _precise_order_summary(order, session),
                "forced": False,
                "wiped_defectives": [],
                "replay_cutoff": "",
                "overwritten_main_edits": [],
                "precise": {
                    "column_mode": evaluation.get("mode"),
                    "group_count": evaluation.get("group_count"),
                    "part_count": len(evaluation.get("part_deltas") or {}),
                    "anchored_parts": evaluation.get("anchored_parts") or [],
                    "legacy": bool(evaluation.get("legacy")),
                },
            }
        precise_reason = str(evaluation.get("reason") or "")
    _, session, affected_orders, wiped_defectives, cutoff = _build_rollback_preview(order_id, force=force)
    _ensure_no_precise_rollback_crossing(cutoff)
    return {
        "ok": True,
        "mode": "full",
        "precise_unavailable_reason": precise_reason,
        "count": len(affected_orders),
        "backup_path": session.get("backup_path", ""),
        "orders": affected_orders,
        "forced": force,
        "wiped_defectives": wiped_defectives,
        "replay_cutoff": cutoff if force and wiped_defectives else "",
        "overwritten_main_edits": _build_overwritten_main_edits(cutoff) if force else [],
    }


def _ensure_no_precise_rollback_crossing(cutoff: str) -> None:
    crossing = db.get_precise_rollbacks_crossing(cutoff)
    if crossing:
        orders = []
        for item in crossing:
            target = db.get_order(int(item.get("order_id") or 0)) or {}
            orders.append(str(target.get("po_number") or item.get("order_id")))
        raise HTTPException(
            409,
            "這次發料之後有訂單已用「精準反悔」撤銷（" + "、".join(orders) + "），"
            "整檔還原會把它們的發料欄位救回來，已停止。請改對要反悔的訂單逐筆精準反悔。",
        )


@router.post("/schedule/rollback-batch/plan")
async def rollback_batch_plan(req: BatchRollbackRequest):
    """退回選取的單：唯讀試算（依發料時間新→舊），列出可精準退回 / 需整檔還原的單。不動主檔與資料庫。"""
    try:
        return await run_in_threadpool(batch_rollback.plan, req.order_ids)
    except batch_rollback.BatchRollbackError as exc:
        raise HTTPException(exc.status, exc.message) from exc


def _after_batch_precise_rollback(order: dict, result: dict) -> None:
    precise = result.get("precise") or {}
    db.log_activity(
        PRECISE_ROLLBACK_LOG_ACTION,
        (
            f"訂單 {order.get('po_number')} ({order.get('model')}) 批次退回（精準反悔）：只撤銷這筆的發料欄位"
            f"（{len(precise.get('part_deltas') or {})} 個料號），其他主檔資料保留"
        ),
    )
    try:
        from .main_file import invalidate_main_data_cache
        invalidate_main_data_cache()
    except Exception:
        pass


@serialized_main_file_write
def _rollback_one_unless_counting(session: dict) -> dict:
    """批次退回在背景逐筆執行，中途可能有人開始盤點；拿到主檔鎖後再查一次，盤點中就停下。"""
    if get_inventory_count_lock():
        raise batch_rollback.BatchRollbackError(423, INVENTORY_COUNT_LOCKED_MESSAGE)
    return _precise_rollback_dispatch_session(session, backup_dir=str(BACKUP_DIR))


def _run_batch_rollback_job(req: BatchRollbackRequest, progress: batch_rollback.JobProgress) -> dict:
    """背景執行緒：依新→舊逐筆精準退回，最後更新待發料草稿與操作日誌（同原本同步版）。"""
    def after_each(order: dict, result: dict) -> None:
        progress.item_done(current_item.get("item") or {"order_id": int(order.get("id") or 0)})
        _after_batch_precise_rollback(order, result)

    current_item: dict = {}

    def before_each(item: dict) -> None:
        current_item["item"] = item
        progress.start_item(item)

    result = batch_rollback.execute(
        req.order_ids,
        confirm=req.confirm,
        acknowledge_full=req.acknowledge_full,
        rollback_one=_rollback_one_unless_counting,
        after_each=after_each,
        before_each=before_each,
    )
    if result.get("rolled_back"):
        progress.stage("finishing")
        try:
            active_order_ids = [int(item["order_id"]) for item in db.get_active_merge_drafts()
                                if item.get("order_id") is not None]
            if active_order_ids:
                rebuild_merge_drafts(active_order_ids)
        except Exception as exc:
            log.warning("批次退回後更新待發料草稿失敗：%s", exc)
        db.log_activity(
            "order_rollback_batch",
            f"批次退回選取的單：{result.get('message')}",
        )
    return result


@router.post("/schedule/rollback-batch/execute")
async def rollback_batch_execute(req: BatchRollbackRequest):
    """退回選取的單（背景執行）：驗證後立刻回 job_id，前端用 /rollback-batch/status/{job_id} 輪詢。
    依新→舊逐筆精準退回；有需整檔還原的單會先停下（需 acknowledge_full 確認，且那些單不處理）；
    中途失敗就停止剩下的，回報已退回 / 未退回。同一時間只能跑一批（否則 409）。"""
    if req.confirm is not True:
        raise HTTPException(400, "需確認後才會退回（confirm=true）")
    try:
        job = await run_in_threadpool(
            batch_rollback.start_job, req.order_ids, lambda progress: _run_batch_rollback_job(req, progress),
        )
    except batch_rollback.BatchRollbackError as exc:
        if exc.status == 409:
            running = batch_rollback.get_running_job() or {}
            raise HTTPException(409, {"message": exc.message, "job_id": running.get("job_id", "")}) from exc
        raise HTTPException(exc.status, exc.message) from exc
    return {"ok": True, "job_id": job["job_id"], "total": job["total"], "status": job["status"]}


@router.get("/schedule/rollback-batch/status/latest")
def rollback_batch_status_latest():
    """最近一批「退回選取的單」的狀態（執行中或最後完成的）；沒有就回 status=none。"""
    job = batch_rollback.get_latest_job()
    return job or {"status": "none"}


@router.get("/schedule/rollback-batch/status/{job_id}")
def rollback_batch_status(job_id: str):
    job = batch_rollback.get_job(job_id)
    if not job:
        raise HTTPException(404, "找不到這批退回的執行紀錄（伺服器可能已重新啟動），請重新整理確認結果")
    return job


@router.post("/schedule/orders/{order_id}/rollback")
@_serialized_handler
def rollback_order(order_id: int, force: bool = False, mode: str = "auto"):
    mode = str(mode or "auto").strip().lower()
    if mode not in ("auto", "precise", "full"):
        raise HTTPException(400, "mode 只能是 auto / precise / full")
    precise_reason = ""
    if not force and mode in ("auto", "precise"):
        order, session = _get_rollbackable_session(order_id)
        try:
            result = _precise_rollback_dispatch_session(session, backup_dir=str(BACKUP_DIR))
        except PreciseRollbackUnavailable as exc:
            if mode == "precise":
                raise HTTPException(409, f"無法精準反悔：{exc.reason}。請重新整理後再試。") from exc
            precise_reason = exc.reason
        else:
            precise = result.get("precise") or {}
            db.log_activity(
                PRECISE_ROLLBACK_LOG_ACTION,
                (
                    f"訂單 {order['po_number']} ({order['model']}) 精準反悔：只撤銷這筆的發料欄位"
                    f"（{'刪除尾端欄位' if precise.get('mode') == 'removed' else '歸零並重算後續結餘'}，"
                    f"{len(precise.get('part_deltas') or {})} 個料號），其他主檔資料保留"
                ),
            )
            try:
                from .main_file import invalidate_main_data_cache
                invalidate_main_data_cache()
            except Exception:
                pass
            try:
                active_order_ids = [int(item["order_id"]) for item in db.get_active_merge_drafts()
                                    if item.get("order_id") is not None]
                if active_order_ids:
                    rebuild_merge_drafts(active_order_ids)
            except Exception as exc:
                log.warning("精準反悔後更新待發料草稿失敗：%s", exc)
            return {
                "ok": True,
                "forced": False,
                "wiped_defectives": [],
                "replay_cutoff": "",
                **result,
            }

    order, session, affected_orders, wiped_defectives, cutoff = _build_rollback_preview(order_id, force=force)
    _ensure_no_precise_rollback_crossing(cutoff)
    tail_sessions = db.get_dispatch_session_tail(int(session["id"]))
    result = _rollback_dispatch_sessions(tail_sessions)
    db.log_activity(
        "order_rollback",
        (
            f"從訂單 {order['po_number']} ({order['model']}) 開始"
            f"{'強制' if force else ''}反悔，共 {len(affected_orders)} 筆，主檔已還原"
        ),
    )
    replay_cutoff = cutoff if force and wiped_defectives else ""
    return {
        "ok": True,
        "mode": "full",
        "precise_unavailable_reason": precise_reason,
        "forced": force,
        "wiped_defectives": wiped_defectives,
        "replay_cutoff": replay_cutoff,
        **result,
    }


# ── Reorder / Sort ────────────────────────────────────────────────────────────

@router.post("/schedule/reorder")
@_serialized_handler
def save_order_sort(req: ReorderRequest):
    db.update_orders_sort(req.order_ids)
    return {"ok": True}


@router.post("/schedule/auto-sort")
@_serialized_handler
def auto_sort():
    orders = db.get_orders(["pending", "merged"])
    sorted_orders = sorted(orders, key=lambda o: (o.get("delivery_date") or o.get("ship_date") or "9999-99-99", o["id"]))
    db.update_orders_sort([o["id"] for o in sorted_orders])
    return {"ok": True}


# ── Code ──────────────────────────────────────────────────────────────────────

@router.patch("/schedule/orders/{order_id}/code")
@_serialized_handler
def update_order_code(order_id: int, req: RowCodeRequest):
    order = db.get_order(order_id)
    if not order:
        raise HTTPException(404, "找不到此訂單")
    if order.get("insert_before_code") and req.code != order["code"]:
        raise HTTPException(409, "插入單據的編號須與插入位置一致，不能單獨修改")
    db.update_order(order_id, code=req.code)
    return {"ok": True}


@router.patch("/schedule/completed/{order_id}/code")
def update_completed_order_code(order_id: int, req: CompletedCodeRequest):
    """已發料單改批次代號：orders.code 與主檔批次欄標頭一起改（先備份主檔）。"""
    from ..services.completed_code_edit import CompletedCodeEditError, change_completed_order_code

    try:
        return change_completed_order_code(order_id, req.code, force=req.force, backup_dir=str(BACKUP_DIR))
    except CompletedCodeEditError as exc:
        raise HTTPException(exc.status, exc.detail) from exc


@router.patch("/schedule/orders/{order_id}/model")
@_serialized_handler
def update_order_model(order_id: int, req: UpdateModelRequest):
    order = db.get_order(order_id)
    if not order:
        raise HTTPException(404, "找不到此訂單")
    new_model = req.model.strip()
    if not new_model:
        raise HTTPException(400, "機種名稱不可為空")
    db.update_order(order_id, model=new_model)
    db.log_activity("model_changed", f"訂單 {order['po_number']} 機種 {order['model']} → {new_model}")
    return {"ok": True}


# ── Decisions ─────────────────────────────────────────────────────────────────

@router.post("/schedule/orders/{order_id}/decisions")
@_serialized_handler
def save_decisions(order_id: int, req: DecisionRequest):
    for part, decision in req.decisions.items():
        db.save_decision(order_id, part, decision)
    return {"ok": True}


@router.get("/schedule/decisions")
def get_all_decisions_api():
    return {"decisions": db.get_all_decisions()}


# ── Supplement (post-dispatch) ────────────────────────────────────────────────

@router.post("/schedule/supplement-part")
@main_file_write_unless_counting
def supplement_part(req: SupplementPartRequest):
    """寫入後補料：直接對主檔指定料號新增一欄補料庫存。"""
    main_path = str(db.get_setting("main_file_path") or "").strip()
    if not main_path or not Path(main_path).exists():
        raise HTTPException(400, "請先載入主檔")
    try:
        result = supplement_part_in_main(
            main_path,
            req.part_number,
            req.supplement_qty,
            backup_dir=str(BACKUP_DIR),
        )
    except ValueError as exc:
        raise HTTPException(422, f"補料未寫入：{exc}") from exc
    if not result.get("ok"):
        raise HTTPException(400, result.get("message", "補料失敗"))
    refresh_snapshot_from_main(main_path)
    note = str(req.note or "").strip()
    detail = f"補料 {result['part_number']}: {result['supplement_qty']:g} → 庫存 {result['stock_before']:g} → {result['stock_after']:g}"
    if note:
        detail += f"（{note}）"
    db.log_activity("supplement_part", detail)
    return result


@router.get("/schedule/supplement-logs")
def get_supplement_logs(limit: int = 50):
    """查詢手動補料紀錄。"""
    logs = db.get_activity_logs_by_action("supplement_part", limit=limit)
    return {"logs": logs}
