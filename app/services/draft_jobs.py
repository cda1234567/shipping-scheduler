"""副檔「儲存 / 下載」背景 job（v2026.12.09.7）。

儲存副檔、下載副檔（含已發料副檔重建）都是同步重活，超過 Cloudflare 100 秒會 524。
改成：開始端點立刻回 job_id，背景執行緒做完；前端輪詢狀態，下載類 job 做完後再用
GET /api/schedule/draft-jobs/{job_id}/file 抓已產生好的檔案（很快）。

- 記憶體 job 表（執行緒安全），最多保留 MAX_KEPT_JOBS 筆已結束的 job。
- 同一個 key（例如同一份副檔）同時只能跑一個 job，第二次開始回 DraftJobBusy（router 轉 409）。
"""
from __future__ import annotations

import logging
import shutil
import tempfile
import threading
import uuid
from datetime import datetime
from pathlib import Path
from typing import Callable, Optional

from fastapi import HTTPException

log = logging.getLogger(__name__)

MAX_KEPT_JOBS = 10

_JOB_LOCK = threading.Lock()
_JOBS: dict[str, dict] = {}
_LATEST_BY_KIND: dict[str, str] = {}
_SEQ = 0


class DraftJobBusy(Exception):
    def __init__(self, job: dict):
        super().__init__("這份副檔正在處理中，請稍候")
        self.job = job


def _now_text() -> str:
    return datetime.now().isoformat(timespec="seconds")


def _job_view(job: dict) -> dict:
    view = {
        "job_id": job["job_id"],
        "kind": job["kind"],
        "key": job["key"],
        "status": job["status"],
        "message": job.get("message", ""),
        "error": job.get("error", ""),
        "error_status": job.get("error_status", 0),
        "result": job.get("result"),
        "filename": "",
        "download_url": "",
        "created_at": job.get("created_at", ""),
        "updated_at": job.get("updated_at", ""),
    }
    file_info = job.get("file")
    if job["status"] == "done" and file_info:
        view["filename"] = file_info.get("filename", "")
        view["download_url"] = f"/api/schedule/draft-jobs/{job['job_id']}/file"
    return view


def _cleanup_job_dir(job: dict) -> None:
    work_dir = job.get("work_dir")
    if work_dir:
        shutil.rmtree(work_dir, ignore_errors=True)


def _prune_locked() -> None:
    finished = [key for key, job in _JOBS.items() if job["status"] != "running"]
    for key in finished[:max(0, len(_JOBS) - MAX_KEPT_JOBS)]:
        _cleanup_job_dir(_JOBS.pop(key))


def get_job(job_id: str) -> Optional[dict]:
    with _JOB_LOCK:
        job = _JOBS.get(str(job_id or ""))
        return _job_view(job) if job else None


def get_latest_job(kind: str = "") -> Optional[dict]:
    with _JOB_LOCK:
        if kind:
            job = _JOBS.get(_LATEST_BY_KIND.get(kind, ""))
        else:
            job = max(_JOBS.values(), key=lambda item: item["seq"], default=None)
        return _job_view(job) if job else None


def get_job_file(job_id: str) -> Optional[dict]:
    with _JOB_LOCK:
        job = _JOBS.get(str(job_id or ""))
        if not job or job["status"] != "done" or not job.get("file"):
            return None
        return dict(job["file"])


def start_job(kind: str, key: str, work: Callable[[Path], dict], *, produces_file: bool = False) -> dict:
    """開背景執行緒跑 work(work_dir)。

    produces_file=False：work 回傳的 dict 就是原本同步 API 的結果（放在 result）。
    produces_file=True：work 回傳 {"path", "filename", "media_type"}，做完可用 /file 端點下載。
    work 丟 HTTPException 時記下 detail 與狀態碼；其他例外記下錯誤訊息。
    """
    global _SEQ
    job_key = f"{kind}:{key}"
    with _JOB_LOCK:
        for job in _JOBS.values():
            if job["status"] == "running" and job["key"] == job_key:
                raise DraftJobBusy(_job_view(job))
        job_id = uuid.uuid4().hex
        _SEQ += 1
        _JOBS[job_id] = {
            "job_id": job_id,
            "kind": kind,
            "key": job_key,
            "seq": _SEQ,
            "status": "running",
            "message": "",
            "error": "",
            "error_status": 0,
            "result": None,
            "file": None,
            "work_dir": "",
            "produces_file": produces_file,
            "created_at": _now_text(),
            "updated_at": _now_text(),
        }
        _LATEST_BY_KIND[kind] = job_id
        _prune_locked()
        view = _job_view(_JOBS[job_id])
    threading.Thread(target=_run_job, args=(job_id, work), name=f"draft-job-{job_id[:8]}", daemon=True).start()
    return view


def _run_job(job_id: str, work: Callable[[Path], dict]) -> None:
    work_dir = Path(tempfile.mkdtemp(prefix=f"draft_job_{job_id[:8]}_"))
    with _JOB_LOCK:
        _JOBS[job_id]["work_dir"] = str(work_dir)
        produces_file = _JOBS[job_id]["produces_file"]
    try:
        outcome = work(work_dir)
    except HTTPException as exc:
        detail = exc.detail
        message = detail.get("message") if isinstance(detail, dict) else detail
        _finish(job_id, status="failed", error=str(message or f"HTTP {exc.status_code}"), error_status=exc.status_code)
        return
    except Exception as exc:  # noqa: BLE001 - 背景執行緒要把錯誤記到 job
        log.exception("副檔背景 job 失敗：%s", job_id)
        _finish(job_id, status="failed", error=str(exc) or exc.__class__.__name__, error_status=500)
        return
    if produces_file:
        _finish(job_id, status="done", file=dict(outcome or {}))
    else:
        _finish(job_id, status="done", result=outcome)


def _finish(job_id: str, **updates) -> None:
    with _JOB_LOCK:
        job = _JOBS.get(job_id)
        if not job:
            return
        job.update(updates)
        job["updated_at"] = _now_text()
        if not job.get("file"):
            # 沒有要給人下載的檔案就不留暫存資料夾
            _cleanup_job_dir(job)
            job["work_dir"] = ""
