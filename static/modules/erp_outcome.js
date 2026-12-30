// 送出寫入正航的單據後斷線時，查證到底有沒有寫入（收料、Invoice、採購單、調撥共用）。
const CHECK_INTERVAL_MS = 3000;
const CHECK_LIMIT_MS = 120000; // 夠網站換新版重啟
const CHECK_REQUEST_MS = 15000; // 單次查證最多等多久
const RETRYABLE_4XX = [408, 429]; // 可能是中間代理回的，不代表本站拒絕

export const CHECKING_TEXT = "⏳ 連線中斷，正在確認有沒有寫進正航。網站可能正在更新，請稍等，先不要重新送出。";
export const UNCERTAIN_TEXT = "還不能確定有沒有寫進正航，請先不要重新送出。";

/** 查了一段時間還是不知道有沒有寫入。 */
export class OutcomeUncertainError extends Error {
  constructor() { super(UNCERTAIN_TEXT); }
}

// 只有 4xx（上面兩個除外）和本站自己回的 503（已 rollback）確定沒寫入；其他（連不上、502、524、500、commit 結果不確定）都要另外查
export function isOutcomeUnknown(error) {
  if (!error.status) return true;
  if (error.status < 500) return RETRYABLE_4XX.includes(error.status);
  const detail = error.payload?.detail;
  return error.status !== 503 || !detail || String(detail).includes("結果不確定");
}

function checkOnce(check) {
  return Promise.race([
    check(),
    new Promise((_, reject) => setTimeout(() => reject(new Error("查證逾時")), CHECK_REQUEST_MS)),
  ]);
}

/** 反覆呼叫 check，回傳 written 或 not_written 的結果；連續兩次都查無才算沒寫入（避免送出的要求還在路上）。查不出來丟 OutcomeUncertainError。 */
export async function checkOutcome(check) {
  let misses = 0;
  const deadline = Date.now() + CHECK_LIMIT_MS;
  while (Date.now() < deadline) {
    await new Promise(resolve => setTimeout(resolve, CHECK_INTERVAL_MS));
    try {
      const r = await checkOnce(check);
      if (r.status === "written") return r;
      misses = r.status === "not_written" ? misses + 1 : 0;
      if (misses >= 2) return r;
    } catch (error) {
      if (error.status && error.status < 500 && !RETRYABLE_4XX.includes(error.status)) break;
      misses = 0;
    }
  }
  throw new OutcomeUncertainError();
}

/** 沒寫入時給使用者看的說明。 */
export function notWrittenText(error) {
  return `沒有寫進正航，可以重新送出。${error ? `原因：${error}` : "剛才送出時連線中斷了。"}`;
}
