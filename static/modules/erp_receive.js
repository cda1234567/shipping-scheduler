import { apiJson, apiPost, esc, showToast } from "/static/modules/api.js";
import { isEditAuthenticated, openEditAuthModal } from "/static/modules/edit_auth.js";
import { decoratePoMailBadges, poMailSlot } from "/static/modules/po_mail_status.js";
import { createOpenLinePicker } from "/static/modules/open_line_picker.js";

let _config = null;
let _picker = null;
let _initialized = false;
let _busy = false;
let _preview = null;
let _token = "";
let _rePreviewPending = false;
let _costTouched = false;
let _rate = "";          // 預覽畫面輸入的發票匯率（外幣採購單）；空 = 尚未輸入，不能寫入
let _rateVendor = null;  // 匯率是哪家廠商時輸入的；換廠商就不沿用
let _entryCcy = "";      // USD 採購單「使用幣別」選 USD（美金）/ NTD（台幣）；空 = 後端預設 NTD
let _entryVendor = null; // 選擇是哪家廠商時做的；換廠商就回到新單的預設
let _priceNtd = false;   // USD 採購單打台幣時勾「單價是台幣」（現貨報台幣價，不用匯率）
let _priceNtdVendor = null; // 勾選是哪家廠商時做的；換廠商就不沿用
let _entryChoosable = false; // 上一次成功預覽的 entry_ccy_choosable；false 時不送 price_ntd / entry_ccy（後端會忽略）
let _selKey = "";        // 目前勾選明細（po_no#row）+ 鎖定廠商；變了就把上面的選擇清回預設
let _lastShown = null;   //最後一次成功畫出的預覽（預覽失敗時保留給使用者對照）

const fmt = v => (Number.isFinite(Number(v)) ? Number(v).toLocaleString("zh-TW", { maximumFractionDigits: 4 }) : "—");
const el = id => document.getElementById(id);

function pad(n) { return String(n).padStart(2, "0"); }
function todayText() { const d = new Date(); return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`; }
function ymd(n) { const s = String(n || ""); return s.length === 8 ? `${s.slice(0, 4)}/${s.slice(4, 6)}/${s.slice(6)}` : "—"; }
function newToken() { return (crypto?.randomUUID?.() || `${Date.now()}-${Math.random()}`).toString(); }

function requireEdit() {
  if (isEditAuthenticated()) return true;
  showToast("目前為唯讀模式，請先登入編輯。");
  openEditAuthModal();
  return false;
}

function renderBadge() {
  const badge = el("erp-receive-badge");
  if (!badge) return;
  if (!_config) { badge.className = "erp-po-badge is-unavailable"; badge.textContent = "無法使用：讀取設定失敗"; return; }
  if (!_config.available) { badge.className = "erp-po-badge is-unavailable"; badge.textContent = `無法使用　${_config.reason || ""}`; return; }
  badge.className = `erp-po-badge ${_config.is_production ? "is-prod" : "is-test"}`;
  badge.textContent = `寫入：${targetText(_config.label, _config.is_production)}　倉庫 ${_config.warehouse}`;
}

// label 已帶「（正式）」/「（測試）」，例如「公司3（正式）」
function targetText(label, isProduction) {
  const text = label || "";
  if (isProduction && !text.includes("正式")) return `${text}（正式）`;
  return text;
}

function updateCostChecked() {
  const box = el("erp-receive-update-cost");
  return box ? box.checked : true;
}

function syncCostDefault() {
  const box = el("erp-receive-update-cost");
  if (box && _config && !_costTouched) box.checked = _config.update_cost_default !== false;
}

function buildBody(confirm = false) {
  const sel = _picker.getSelection();
  if (!sel.length) throw new Error("請先勾選要收料的明細");
  for (const s of sel) {
    if (!Number.isFinite(s.qty) || s.qty <= 0) throw new Error(`${s.line.po_no} #${s.line.row_no} 的數量需大於 0`);
    if (!Number.isFinite(s.price) || s.price < 0) throw new Error(`${s.line.po_no} #${s.line.row_no} 的單價不正確`);
  }
  const date = el("erp-receive-date").value;
  if (!date) throw new Error("請先填發票日期（進貨日）");
  return {
    target: _config?.target || null,
    rm_date: date ? Number(date.replaceAll("-", "")) : null,
    lines: sel.map(s => ({ po_no: s.line.po_no, row_no: s.line.row_no, qty: s.qty, price: s.price })),
    confirm,
    client_token: _token,
    update_cost: updateCostChecked(),
    exch_rate: currentPriceNtd() ? null : currentRate(),
    entry_ccy: currentEntryCcy(),
    price_ntd: currentPriceNtd(),
  };
}

// v2026.11.24.8：「單價是台幣」、打美金 / 台幣、匯率一律從這次選的採購單預設開始，不跨收料沿用
function resetEntryChoices() {
  _rate = "";
  _rateVendor = null;
  _entryCcy = "";
  _entryVendor = null;
  _priceNtd = false;
  _priceNtdVendor = null;
  _entryChoosable = false;
}

function selectionKey(sel) {
  return `${_picker.lockedGroup() ?? ""}|${sel.map(s => `${s.line.po_no}#${s.line.row_no}`).sort().join(",")}`;
}

// 勾選明細或鎖定廠商變了才清選擇；只改數量 / 單價不清（同一批明細剛打的匯率保留）
function handlePickerChange(sel) {
  const key = selectionKey(sel);
  if (key !== _selKey) { _selKey = key; resetEntryChoices(); }
  hidePreview();
}

// 「單價是台幣」只在打台幣時有效；切到打美金就不送
function currentPriceNtd() {
  return _entryChoosable && _priceNtd && _picker.lockedGroup() === _priceNtdVendor && currentEntryCcy() !== "USD";
}

// 勾 / 取消「單價是台幣」：一改就重新預覽（單價、匯率都會變）
function applyPriceNtd(checked) {
  const same = currentPriceNtd() === Boolean(checked);
  _priceNtd = Boolean(checked);
  _priceNtdVendor = _picker.lockedGroup();
  const btn = el("btn-erp-receive-create");
  if (btn) { btn.disabled = true; btn.title = "已改「單價是台幣」，重新預覽中"; }
  if (_busy) { if (!same) _rePreviewPending = true; return; }
  if (same && _preview && Boolean(_preview.price_ntd) === Boolean(checked)) { if (btn && !_preview.rate_required) { btn.disabled = false; btn.title = ""; } return; }
  void handlePreview();
}

function bindPriceNtdInput() {
  el("erp-receive-price-ntd")?.addEventListener("change", event => applyPriceNtd(event.target.checked));
}

function currentEntryCcy() {
  if (!_entryChoosable || !_entryCcy || _picker.lockedGroup() !== _entryVendor) return null;
  return _entryCcy;
}

// 預覽結果實際用的是打美金還是打台幣（舊版回應沒有 entry_ccy 時從 mode 推）
function previewEntryCcy(r) {
  if (!r || r.po_currency !== "USD" || !r.mode || r.mode === "local") return null;
  return r.entry_ccy || (r.mode === "foreign" ? "USD" : "NTD");
}

// 使用幣別切換：一改就重新預覽（稅、幣別、單價都會變）；台幣採購單不能選（只有 NTD）
function applyEntryCcy(value) {
  if (!_entryChoosable || (value !== "USD" && value !== "NTD")) return;
  const same = currentEntryCcy() === value;
  _entryCcy = value;
  _entryVendor = _picker.lockedGroup();
  const btn = el("btn-erp-receive-create");
  if (btn) { btn.disabled = true; btn.title = "已改使用幣別，重新預覽中"; }
  if (_busy) { if (!same) _rePreviewPending = true; return; }
  if (_preview && previewEntryCcy(_preview) === value) { if (btn && !_preview.rate_required) { btn.disabled = false; btn.title = ""; } return; }
  void handlePreview();
}

function bindEntryCcyInput() {
  el("erp-receive-ccy")?.addEventListener("change", event => applyEntryCcy(event.target.value));
}

// v2026.11.26.1：像正航進貨單的「使用幣別」下拉，自己選 NTD / USD，預設 NTD；台幣採購單固定 NTD（不支援開美金進貨單）
function entryCcyInput(r) {
  const local = !r.mode || r.mode === "local";
  if (local ? (r.po_currency && r.po_currency !== "NTD") : r.po_currency !== "USD") return "";
  // 使用者選過的優先（預覽失敗重畫時不能被清掉）
  const chosen = local ? "NTD" : currentEntryCcy() || previewEntryCcy(r);
  const usdLock = local ? ' disabled title="台幣採購單不能開美金進貨單"' : "";
  const ntdBox = chosen === "NTD" && !local
    ? ` <label><input type="checkbox" id="erp-receive-price-ntd"${currentPriceNtd() ? " checked" : ""}> \u55ae\u50f9\u662f\u53f0\u5e63\uff08\u73fe\u8ca8\u5831\u50f9\u53f0\u5e63\uff0c\u4e0d\u7528\u532f\u7387\uff09</label>`
    : "";
  const hint = local ? "" : '<span style="color:#999">（美金免稅；台幣用匯率換單價、稅 5%）</span>';
  return `　<span class="erp-receive-ccy"><label><strong>使用幣別</strong> <select id="erp-receive-ccy"><option value="NTD"${chosen === "NTD" ? " selected" : ""}>NTD 台幣</option><option value="USD"${chosen === "USD" ? " selected" : ""}${usdLock}>USD 美金</option></select></label>${hint}${ntdBox}</span>`;
}

function currentRate() {
  if (!_rate || _picker.lockedGroup() !== _rateVendor) return null;
  const n = Number(_rate);
  return Number.isFinite(n) && n > 0 ? n : null;
}

// 匯率輸入框：change（離開欄位）或按 Enter 都重新預覽；預覽中再改會排隊，不會被吃掉
function applyRate(value) {
  const n = Number(String(value ?? "").trim());
  if (!Number.isFinite(n) || n <= 0) { showToast("發票匯率必須大於 0", { tone: "error" }); return; }
  const same = _rate === String(n) && _rateVendor === _picker.lockedGroup();
  _rate = String(n);
  _rateVendor = _picker.lockedGroup();
  if (_busy) { if (!same) _rePreviewPending = true; return; }
  if (same && _preview && Number(_preview.exch_rate) === n && !_preview.rate_required) return;  // Enter 後又 blur：不重複預覽
  void handlePreview();
}

function bindRateInput() {
  const input = el("erp-receive-rate");
  if (!input) return;
  input.addEventListener("input", () => {
    // 匯率改了但還沒重新預覽：先鎖住確認鈕，免得照舊金額寫入
    const btn = el("btn-erp-receive-create");
    if (btn) { btn.disabled = true; btn.title = "匯率已修改，按 Enter 或點別處重新預覽"; }
    const tip = el("erp-receive-rate-tip");
    if (tip) tip.hidden = false;
  });
  input.addEventListener("change", event => applyRate(event.target.value));
  input.addEventListener("keydown", event => {
    if (event.key !== "Enter") return;
    event.preventDefault();
    applyRate(event.target.value);
  });
}


function currencyBlock(r) {
  const tax = Number(r.tax_type || 0) === 0 ? esc(r.tax_label || "應稅") : `<strong>${esc(r.tax_label || "")}</strong>`;
  if (!r.mode || r.mode === "local") return `<div class="erp-po-hint">幣別 ${esc(r.currency)}　課稅別：${tax}</div>`;
  const what = r.mode === "foreign"
    ? `<strong>${esc(r.currency)} 進貨單</strong>（單價 / 金額為 ${esc(r.currency)}，台幣 = 金額 × 匯率）`
    : r.price_ntd
      ? `採購單幣別 <strong>${esc(r.po_currency)}</strong> → 開<strong>台幣</strong>進貨單（單價直接打台幣，不用匯率）`
      : `採購單幣別 <strong>${esc(r.po_currency)}</strong> → 開<strong>台幣</strong>進貨單（單價 = ${esc(r.po_currency)} 單價 × 匯率）`;
  return `<div class="erp-po-hint erp-receive-currency">${what}　課稅別：${tax}</div>`;
}

function rateInput(r) {
  if (!r.mode || r.mode === "local" || currentPriceNtd()) return "";
  const h = r.rate_hint || {};
  const hint = [h.po ? `採購單 ${h.po}` : "", h.currency ? `正航幣別檔 ${h.currency}` : ""].filter(Boolean).join(" / ");
  // 使用者輸入過的匯率優先（預覽失敗重畫時也不會把剛打的數字清掉）；沒輸入 = 預帶正航幣別檔匯率（可改）
  const typed = currentRate();
  const val = typed !== null ? esc(typed) : (r.rate_required ? "" : esc(r.exch_rate));
  const label = r.mode === "foreign"
    ? "<strong>發票匯率</strong>（預帶正航幣別檔，可改）"
    : "<strong>換算匯率</strong>（預設正航幣別檔，可改成當日匯率）";
  return `　<label class="erp-receive-rate-label">${label}<input type="number" id="erp-receive-rate" class="num" min="0" step="any" style="width:7em" placeholder="照發票填" value="${val}"></label> <span id="erp-receive-rate-tip" class="erp-po-hint" style="display:inline" hidden>按 Enter 重新計算</span>${hint ? ` <span style="color:#999">參考：${esc(hint)}</span>` : ""}${r.rate_required ? ' <strong class="erp-po-warn" style="display:inline">請輸入發票上的匯率</strong>' : ""}`;
}

function hidePreview() {
  _preview = null;
  _lastShown = null;
  _token = "";
  const p = el("erp-receive-preview");
  if (p) { p.hidden = true; p.innerHTML = ""; }
}

function renderPreview(r, error = "") {
  const p = el("erp-receive-preview");
  const warn = (r.warnings || []).map(w => `<div class="erp-po-warn">${esc(w.message)}</div>`).join("");
  const cur = esc(r.currency || "NTD");
  const foreign = r.mode === "foreign";
  const conv = r.mode === "convert";
  const srcHead = r.price_ntd ? `採購單單價（${esc(r.po_currency)}）` : `原單價（${esc(r.po_currency)}）`;
  const priceHead = r.price_ntd ? `單價（${cur}，直接打台幣）` : `單價（${cur}）`;
  const costText = r.update_cost === false
    ? '<span class="erp-receive-cost-off">不更新平均成本</span>'
    : "更新平均成本";
  const errorBox = error ? `<div id="erp-receive-preview-error" class="erp-po-result is-error">❌ 預覽失敗：${esc(error)}（下方是上一次的預覽，不能照這份收料；修正後按 Enter 或「預覽」重試）</div>` : "";
  const blocked = Boolean(error) || r.rate_required;
  p.innerHTML = `${errorBox}
    <div class="erp-po-badge ${r.is_production ? "is-prod" : "is-test"} erp-po-badge-small">寫入：${esc(targetText(r.target_label, r.is_production))}　${costText}</div>
    <div class="erp-po-preview-head">預估單號（寫入當下才會確定）：收料 <strong class="mono">${esc(r.im_no)}</strong>　驗收 <strong class="mono">${esc(r.qm_no)}</strong>　進貨 <strong class="mono">${esc(r.rm_no)}</strong>　廠商 ${esc(r.vendor.id)} ${esc(r.vendor.name)}</div>
    <div class="erp-po-hint">單號照正航各類分開編號（收料 / 驗收 / 進貨各自當日最大號 + 1，三個號碼可能不同）；寫入時若撞號會自動重選。</div>
    <div class="erp-po-hint">收料 / 驗收日 ${ymd(r.today)}　<span class="erp-receive-preview-date">發票日期（進貨日）${ymd(r.rm_date)}</span>${entryCcyInput(r)}${rateInput(r)}　帳款月份 ${esc(r.terms.AccMonth)}　預計付款日 ${ymd(r.terms.PrepayDay)}　兌現日 ${ymd(r.terms.EncashDay)}</div>
    ${currencyBlock(r)}
    ${warn}
    <div class="erp-po-table-wrap"><table class="erp-po-table">
      <thead><tr><th>#</th><th>採購單</th><th>料號</th><th class="num">數量</th>${conv ? `<th class="num">${srcHead}</th>` : ""}<th class="num">${priceHead}</th><th class="num">未稅金額（${cur}）</th><th class="num">稅額</th>${foreign ? '<th class="num">台幣金額</th>' : ""}</tr></thead>
      <tbody>${r.lines.map(l => `<tr><td>${l.row_no}</td><td class="mono">${esc(l.po_no)} #${l.po_row}</td><td class="mono">${esc(l.prod_id)}</td><td class="num">${fmt(l.qty)}</td>${conv ? `<td class="num">${fmt(l.src_price)}</td>` : ""}<td class="num">${fmt(l.price)}</td><td class="num">${fmt(l.amount)}</td><td class="num">${fmt(l.tax)}</td>${foreign ? `<td class="num">${fmt(l.ml_amount)}</td>` : ""}</tr>`).join("")}</tbody>
    </table></div>
    <div class="erp-po-totals">幣別 ${cur}　數量 ${fmt(r.totals.sum_qty)}　未稅 ${fmt(r.totals.sum_amount)}　稅 ${fmt(r.totals.sum_tax)}${Number(r.tax_type || 0) !== 0 ? "（免稅）" : ""}　<strong>${Number(r.tax_type || 0) !== 0 ? "合計" : "含稅合計"} ${cur} ${fmt(r.totals.total)}</strong>${foreign ? `　台幣 ${fmt(r.totals.local_total)}` : ""}</div>
    <div class="erp-po-actions"><span class="spacer"></span><button class="btn btn-primary" id="btn-erp-receive-create" type="button"${blocked ? ` disabled title="${error ? "預覽失敗，請重新預覽" : "請先輸入發票匯率"}"` : ""}>確認收料</button></div>`;
  p.hidden = false;
  el("btn-erp-receive-create").addEventListener("click", handleCreate);
  bindRateInput();
  bindEntryCcyInput();
  bindPriceNtdInput();
}

// 預覽失敗：不再整塊清掉（以前畫面會直接「不見」），改在預覽區顯示錯誤；
// 有上一次預覽就保留給使用者對照（確認鈕鎖住），沒有就只顯示錯誤
function showPreviewError(message, last) {
  _preview = null;
  _token = "";
  const p = el("erp-receive-preview");
  if (!p) return;
  if (last) {
    try { renderPreview(last, message); return; } catch (_) { /* 舊資料也畫不出來就只顯示錯誤 */ }
  }
  p.innerHTML = `<div id="erp-receive-preview-error" class="erp-po-result is-error">❌ 預覽失敗：${esc(message)}</div>`;
  p.hidden = false;
}

function markPreviewBusy() {
  const btn = el("btn-erp-receive-create");
  if (btn) { btn.disabled = true; btn.textContent = "重新預覽中…"; }
}

function currentRmDate() {
  const date = el("erp-receive-date")?.value || "";
  return date ? Number(date.replaceAll("-", "")) : null;
}

// 發票日期（= 進貨日）一改就重新預覽，讓帳款月份 / 付款日 / 兌現日跟著更新
async function handleDateChange() {
  if (!currentRmDate()) { hidePreview(); return; }
  if (!_preview && !el("erp-receive-preview")?.innerHTML) return;  // 還沒預覽過就不自動跑
  if (_busy) { _rePreviewPending = true; return; }
  await handlePreview();
}

async function handlePreview() {
  if (_busy || !requireEdit()) return;
  hideResult();
  let body;
  try { body = buildBody(); } catch (error) { showToast(error.message, { tone: "error" }); return; }
  _busy = true;
  const last = _preview || _lastShown;
  markPreviewBusy();
  try {
    _token = newToken();
    const r = await apiPost("/api/erp-receive/preview", body);
    _entryChoosable = Boolean(r.entry_ccy_choosable);
    renderPreview(r);
    _preview = r;
    _lastShown = r;
  } catch (error) {
    console.error("erp-receive preview failed", error);
    showPreviewError(error.message || String(error), last);
    showToast(`預覽失敗：${error.message || error}`, { tone: "error", sticky: true });
  } finally {
    _busy = false;
    if (_rePreviewPending) { _rePreviewPending = false; void handlePreview(); }
  }
}

function hideResult() {
  const r = el("erp-receive-result");
  if (r) { r.hidden = true; r.innerHTML = ""; }
}

function overText(items) {
  return `以下明細收料量超過採購單剩餘量（剩餘量最多扣到 0）：\n${items.map(o => `・${o.po_no} #${o.row_no} ${o.part_number}：剩 ${fmt(o.qty_remain)}，收 ${fmt(o.qty)}`).join("\n")}\n\n仍要收料嗎？`;
}

const CHECK_INTERVAL_MS = 3000;
const CHECK_LIMIT_MS = 120000; // 夠網站換新版重啟
const CHECK_REQUEST_MS = 15000; // 單次查證最多等多久

const RETRYABLE_4XX = [408, 429]; // 可能是中間代理回的，不代表本站拒絕

// 只有 4xx（上面兩個除外）和本站自己回的 503（已 rollback）確定沒寫入；其他（連不上、502、524、500、commit 結果不確定）都要另外查
function isOutcomeUnknown(error) {
  if (!error.status) return true;
  if (error.status < 500) return RETRYABLE_4XX.includes(error.status);
  const detail = error.payload?.detail;
  return error.status !== 503 || !detail || String(detail).includes("結果不確定");
}

function checkOnce(body) {
  return Promise.race([
    apiPost("/api/erp-receive/check", body),
    new Promise((_, reject) => setTimeout(() => reject(new Error("查證逾時")), CHECK_REQUEST_MS)),
  ]);
}

function showResult(kind, html) {
  const result = el("erp-receive-result");
  result.className = `erp-po-result is-${kind}`;
  result.innerHTML = html;
  result.hidden = false;
}

// 斷線後查證；連續兩次都查無才算沒寫入（避免送出的要求還在路上）。查不出來回 null
async function checkOutcome(body) {
  let misses = 0;
  const deadline = Date.now() + CHECK_LIMIT_MS;
  while (Date.now() < deadline) {
    await new Promise(resolve => setTimeout(resolve, CHECK_INTERVAL_MS));
    try {
      const r = await checkOnce(body);
      if (r.status === "written") return r;
      misses = r.status === "not_written" ? misses + 1 : 0;
      if (misses >= 2) return r;
    } catch (error) {
      if (error.status && error.status < 500 && !RETRYABLE_4XX.includes(error.status)) return null;
      misses = 0;
    }
  }
  return null;
}

// 送出並回傳寫入結果；使用者取消或確定沒寫入時回 null（訊息已顯示）
async function submitReceive(body) {
  try {
    return await apiPost("/api/erp-receive/create", body);
  } catch (error) {
    if (isOutcomeUnknown(error)) return resolveOutcome(body);
    showResult("error", `${error.status === 409 ? "⚠ 這次沒有送出：" : "❌ 寫入失敗："}${esc(error.message)}`);
    return null;
  }
}

async function resolveOutcome(body) {
  showResult("pending", "⏳ 連線中斷，正在確認這張單有沒有寫進正航。網站可能正在更新，請稍等，先不要重新送出。");
  const r = await checkOutcome(body);
  if (r?.status === "written") return r;
  if (r?.status === "not_written") {
    showResult("error", `這張單沒有寫進正航，可以重新送出。${r.error ? `原因：${esc(r.error)}` : "剛才送出時連線中斷了。"}`);
    return null;
  }
  hidePreview(); // 還不確定：收掉確認鈕，避免重複收料
  showResult("error", '還不能確定有沒有寫進正航，請先不要重新送出。<button type="button" class="btn btn-sm" id="btn-erp-receive-recheck">再查一次</button>');
  el("btn-erp-receive-recheck")?.addEventListener("click", () => { void recheckOutcome(body); });
  return null;
}

async function recheckOutcome(body) {
  if (_busy || !requireEdit()) return;
  _busy = true;
  try {
    const r = await resolveOutcome(body);
    if (r) await finishCreate(r);
  } finally {
    _busy = false;
    void refreshHistory();
  }
}

async function finishCreate(r) {
  const total = r.totals?.total ?? r.total;
  const totalText = total == null ? "" : `，合計 ${esc(r.currency || "NTD")} ${fmt(total)}`;
  const print = r.receipt_id
    ? `　<button type="button" class="btn btn-sm" data-rm-print="${esc(r.receipt_id)}">🖨 列印進貨單</button>`
    : "";
  showResult("ok", `✅ 已寫入 ${esc(r.target_label)}：收料 <strong class="mono">${esc(r.im_no)}</strong>　驗收 <strong class="mono">${esc(r.qm_no)}</strong>　進貨 <strong class="mono">${esc(r.rm_no)}</strong>${totalText}${r.closed_pos?.length ? `　已結案採購單：${esc(r.closed_pos.join("、"))}` : ""}${print}`);
  hidePreview();
  resetEntryChoices();
  _picker.clear();
  showToast(`已建立進貨單 ${r.rm_no}`, { tone: "success" });
  try { await _picker.reload(); } catch (error) { showToast(`收料已寫入，但明細更新失敗：${error.message}`, { tone: "error" }); }
}

function repeatText(items) {
  return `最近已經收過同一筆採購單明細：\n${items.map(o => `・${o.po_no} #${o.row_no} ${o.part_number}：${String(o.created_at).slice(0, 16).replace("T", " ")} 收 ${fmt(o.qty)}，進貨單 ${o.rm_no}`).join("\n")}\n\n如果上次送出時斷線，可能就是這一張。確定還要再收一次嗎？`;
}

async function handleCreate() {
  if (_busy || !requireEdit()) return;
  let body;
  try { body = buildBody(); } catch (error) { showToast(error.message, { tone: "error" }); return; }
  if (!_preview || Number(_preview.rm_date) !== Number(body.rm_date)) {
    // 沒有有效預覽，或與畫面上的發票日期不一致：先重新預覽，讓使用者看過新的帳款月份再確認
    showToast(_preview ? "發票日期已變更，已重新預覽，請確認後再按「確認收料」" : "已重新預覽，請確認後再按「確認收料」");
    await handlePreview();
    return;
  }
  if (_preview.update_cost !== body.update_cost) {
    showToast("「更新平均成本」已變更，已重新預覽，請確認後再按「確認收料」");
    await handlePreview();
    return;
  }
  // 只有可選打美金 / 台幣的採購單才比對（台幣單後端一律回 false，不比對以免一直重新預覽）
  if (_preview.entry_ccy_choosable && Boolean(_preview.price_ntd) !== body.price_ntd) {
    showToast("已改「單價是台幣」，已重新預覽，請確認後再按「確認收料」");
    await handlePreview();
    return;
  }
  // 沒輸入匯率但預覽已預帶正航幣別檔匯率（currency_default）可以直接收料；寫入時照送預覽顯示的匯率
  if (!body.price_ntd && _preview.mode && _preview.mode !== "local"
      && (_preview.rate_required || (body.exch_rate === null && _preview.rate_source !== "currency_default"))) {
    showToast("請先輸入發票匯率（大於 0）", { tone: "error" });
    return;
  }
  if (body.entry_ccy !== null && previewEntryCcy(_preview) !== body.entry_ccy) {
    showToast("已改使用幣別，已重新預覽，請確認後再按「確認收料」");
    await handlePreview();
    return;
  }
  if (body.exch_rate !== null && Number(_preview.exch_rate) !== body.exch_rate) {
    showToast("匯率已變更，已重新預覽，請確認後再按「確認收料」");
    await handlePreview();
    return;
  }
  // 沒輸入匯率、預覽用正航幣別檔匯率：照送預覽顯示的匯率，寫入 = 預覽（預覽後幣別檔被改也不會用到新匯率）
  if (body.exch_rate === null && !body.price_ntd && _preview.rate_source === "currency_default" && Number(_preview.exch_rate) > 0) {
    body.exch_rate = Number(_preview.exch_rate);
  }
  const tgt = targetText(_preview.target_label || _config?.label, _preview.is_production);
  const ccyText = previewEntryCcy(_preview) ? `使用幣別 ${previewEntryCcy(_preview) === "USD" ? "USD 美金" : "NTD 台幣"}　` : "";
  const curLine = `${ccyText}幣別 ${_preview.currency || "NTD"}${_preview.price_ntd ? "　單價是台幣，不用匯率" : _preview.mode && _preview.mode !== "local" ? `　發票匯率 ${_preview.exch_rate}` : ""}　${_preview.tax_label || ""}　合計 ${fmt(_preview.totals?.total)}`;
  if (!window.confirm(`寫入：${tgt}${_preview.is_production ? "\n⚠ 這是正式公司（正航正式帳），會直接寫入正式資料。" : ""}\n平均成本：${body.update_cost ? "更新" : "不更新"}\n確定要在「${tgt}」建立收料 / 驗收 / 進貨嗎？\n發票日期（進貨日）：${ymd(body.rm_date)}　帳款月份 ${_preview.terms?.AccMonth ?? ""}\n${curLine}\n寫入後無法從本系統修改或刪除。`)) return;
  _busy = true;
  const btn = el("btn-erp-receive-create");
  if (btn) btn.disabled = true;
  try {
    let r = await submitReceive(body);
    if (r?.repeat_receive_warning) {
      if (!window.confirm(repeatText(r.repeat_receive_warning))) { showToast("已取消，未寫入"); return; }
      body = { ...body, confirm_repeat: true };
      r = await submitReceive(body);
    }
    if (r?.over_receive_warning) {
      if (!window.confirm(overText(r.over_receive_warning))) { showToast("已取消，未寫入"); return; }
      r = await submitReceive({ ...body, confirm: true });
    }
    if (r) await finishCreate(r);
  } finally {
    _busy = false;
    if (btn) btn.disabled = false;
    void refreshHistory();
  }
}

async function refreshHistory() {
  const body = el("erp-receive-history");
  if (!body) return;
  try {
    const rows = (await apiJson("/api/erp-receive/history")).receipts || [];
    body.innerHTML = rows.length ? rows.map(o => {
      const ok = o.status === "ok";
      return `<tr class="${ok ? "" : "erp-po-row-error"}"><td>${esc(String(o.created_at).slice(0, 16).replace("T", " "))}</td>
        <td class="mono">${ok ? `${esc(o.im_no)} / ${esc(o.qm_no)} / ${esc(o.rm_no)}` : "—"}${o.erp_deleted ? ' <span class="po-status-badge badge-no-bom" title="正航已查無此進貨單，本機紀錄保留">正航已刪</span>' : ""}</td><td>${esc(o.target_db)}</td>
        <td>${esc(o.vendor_id)} ${esc(o.vendor_name)}</td><td class="num">${ok ? fmt(o.total) : "—"}</td>
        <td>${ok ? "成功" : o.status === "pending" ? `待確認，請到正航核對進貨單 ${esc(o.rm_no)}` : `<span title="${esc(o.error)}">失敗：${esc(String(o.error).slice(0, 40))}</span>`}</td>
        <td>${ok && o.rm_no ? `<button type="button" class="btn btn-sm" data-rm-print="${esc(o.id)}" title="列印進貨單 ${esc(o.rm_no)}">🖨 列印</button>` : ""}</td></tr>`;
    }).join("") : '<tr><td colspan="7" class="erp-po-hint">尚無紀錄</td></tr>';
  } catch (error) {
    body.innerHTML = `<tr><td colspan="7" class="erp-po-hint">讀取失敗：${esc(error.message)}</td></tr>`;
  }
}

// 列印進貨單（正航進貨憑單版面 PDF）。自動送印已啟用就直接送到選定的印表機；
// 否則（預設）開 PDF 分頁，並提示要選哪台印表機（半張 → M111w 半張紙；超過 → M652 A4）。
async function printReceipt(id, btn) {
  if (btn) btn.disabled = true;
  // 先同步開分頁（避免被瀏覽器擋彈出視窗），之後再決定內容
  const win = window.open("", "_blank");
  try {
    const info = await apiJson(`/api/erp-receive/receipts/${encodeURIComponent(id)}/print-info`);
    const where = `${info.fits_half_page ? "半張（上半頁）" : `A4${info.page_count > 1 ? ` ${info.page_count} 頁` : ""}`} → 印表機「${info.printer}」`;
    if (info.warning) showToast(info.warning, { tone: "warning" });
    if (info.helper_enabled) {
      if (win) win.close();
      if (!isEditAuthenticated()) { openEditAuthModal(); return; }
      const r = await apiPost(`/api/erp-receive/receipts/${encodeURIComponent(id)}/print`, {});
      showToast(r.sent ? `已送印 ${info.rm_no}：${where}` : (r.message || "未送印"), { tone: r.sent ? "success" : "warning" });
      return;
    }
    if (win) win.location.href = info.pdf_url; else window.open(info.pdf_url, "_blank");
    showToast(`進貨單 ${info.rm_no}：${where}（自動送印未啟用，請在 PDF 視窗列印時選這台；縮放選「實際大小」）`, { tone: "info", duration: 12000 });
  } catch (error) {
    if (win) win.close();
    showToast(`列印失敗：${error.message}`, { tone: "error", duration: 10000 });
  } finally {
    if (btn) btn.disabled = false;
  }
}

function bindPrintButtons() {
  for (const id of ["erp-receive-history", "erp-receive-result"]) {
    el(id)?.addEventListener("click", event => {
      const btn = event.target.closest?.("[data-rm-print]");
      if (btn) void printReceipt(btn.dataset.rmPrint, btn);
    });
  }
}

async function loadConfig() {
  try { _config = await apiJson("/api/erp-receive/config"); } catch (_) { _config = null; }
  renderBadge();
  syncCostDefault();
}

export async function onErpReceiveTabActivated() {
  resetEntryChoices();
  hidePreview();  // 舊預覽是照舊選擇算的，選擇清掉後要重新預覽
  await loadConfig();
  if (_config?.available) {
    try { await _picker.reload(); } catch (error) { showToast(`讀取明細失敗：${error.message}`, { tone: "error" }); }
  }
  void refreshHistory();
}

export async function initErpReceive() {
  if (_initialized) return;
  _initialized = true;
  resetEntryChoices();
  el("erp-receive-date").value = todayText();
  _picker = createOpenLinePicker(el("erp-receive-picker"), {
    // 已鎖定廠商時只抓該廠商、上限 1000 筆（未鎖定 300 筆）；超過上限時只取最新的明細（勾選跨搜尋保留）
    fetchLines: async ({ q, group }) => apiJson(`/api/erp-receive/open-lines?q=${encodeURIComponent(q)}${group ? `&vendor=${encodeURIComponent(group)}&limit=1000` : ""}`),
    lineKey: l => `${l.po_no}#${l.row_no}`,
    groupKey: l => l.vendor_id,
    groupLabel: l => `${l.vendor_id} ${l.vendor_name}`,
    columns: [
      { label: "採購單", render: l => `<span class="mono">${esc(l.po_no)} #${l.row_no}</span> ${poMailSlot(l.po_no)}` },
      { label: "日期", render: l => esc(l.date_text) },
      { label: "廠商", render: l => esc(`${l.vendor_id} ${l.vendor_name}`) },
      { label: "料號", render: l => `<span class="mono">${esc(l.part_number)}</span>` },
      { label: "品名", render: l => esc(l.part_name) },
      { label: "未收量", align: "num", render: l => fmt(l.qty_remain) },
    ],
    qtyOf: l => l.qty_remain,
    priceOf: l => l.price,
    otherGroupText: "已隱藏其他廠商 {n} 筆",
    truncatedText: "結果過多，只顯示最新的 {n} 筆，較舊的單請用搜尋縮小範圍",
    multiGroupText: "目前顯示多家廠商，請先在搜尋框輸入廠商 / 單號縮小到單一廠商再全選（不可混廠商）",
    onRender: root => { void decoratePoMailBadges(root); },
    onChange: sel => handlePickerChange(sel),
  });
  el("btn-erp-receive-preview").addEventListener("click", handlePreview);
  bindPrintButtons();
  el("erp-receive-date").addEventListener("change", () => { void handleDateChange(); });
  el("erp-receive-update-cost")?.addEventListener("change", () => { _costTouched = true; void handleDateChange(); });
  await loadConfig();
}
