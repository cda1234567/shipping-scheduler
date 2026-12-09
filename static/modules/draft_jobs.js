// 副檔儲存 / 下載背景 job：開始後每 2 秒輪詢，避免 Cloudflare 100 秒 524。
import { apiJson, apiPost } from "./api.js";
import { desktopDownload } from "./desktop_bridge.js";

const DRAFT_JOB_POLL_MS = 2000;
const DRAFT_JOB_FIRST_POLL_MS = 400;
const DRAFT_JOB_MAX_POLL_FAILURES = 5;

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

// 開始 job；同一份副檔已在處理（409）就接著等那個 job
async function startDraftJob(startFn) {
  try {
    return await startFn();
  } catch (error) {
    const runningJobId = error?.status === 409 ? error?.payload?.detail?.job_id : "";
    if (runningJobId) return { job_id: runningJobId, status: "running", reused: true };
    throw error;
  }
}

export async function waitDraftJob(jobId, { onProgress } = {}) {
  const startedAt = Date.now();
  let failures = 0;
  let delay = DRAFT_JOB_FIRST_POLL_MS;
  for (;;) {
    await sleep(delay);
    delay = DRAFT_JOB_POLL_MS;
    const elapsedSeconds = Math.round((Date.now() - startedAt) / 1000);
    let job;
    try {
      job = await apiJson(`/api/schedule/draft-jobs/${encodeURIComponent(jobId)}`);
      failures = 0;
    } catch (error) {
      if (error?.status === 404) throw error;
      failures += 1;
      if (failures >= DRAFT_JOB_MAX_POLL_FAILURES) {
        throw new Error(`查詢副檔進度失敗：${error.message}`);
      }
      onProgress?.({ status: "running", elapsedSeconds, retrying: true });
      continue;
    }
    if (job.status === "done") return job;
    if (job.status === "failed") {
      const error = new Error(job.error || "副檔處理失敗");
      error.status = job.error_status;
      throw error;
    }
    onProgress?.({ ...job, elapsedSeconds, retrying: false });
  }
}

// 儲存類：回傳值同原本同步端點的回應
export async function runDraftSaveJob(path, body, { onProgress } = {}) {
  const started = await startDraftJob(() => apiPost(path, body));
  const job = await waitDraftJob(started.job_id, { onProgress });
  return job.result;
}

// 下載類：等檔案產生好，再走原本的下載流程（桌面版 / 伺服器另存 / 瀏覽器）
export async function runDraftDownloadJob(path, { onProgress } = {}) {
  const started = await startDraftJob(() => apiJson(path));
  const job = await waitDraftJob(started.job_id, { onProgress });
  onProgress?.({ ...job, status: "downloading" });
  return desktopDownload({ path: job.download_url });
}

export function draftJobProgressText(progress, runningLabel) {
  if (progress?.status === "downloading") return "檔案已產生，下載中...";
  const seconds = Number(progress?.elapsedSeconds || 0);
  const suffix = seconds ? `（已 ${seconds} 秒）` : "";
  return progress?.retrying
    ? `${runningLabel}${suffix}，連線不穩，重新查詢進度中...`
    : `${runningLabel}${suffix}`;
}
