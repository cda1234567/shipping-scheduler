import { apiJson, apiPost, esc, showToast } from "/static/modules/api.js";
import { isEditAuthenticated, openEditAuthModal } from "/static/modules/edit_auth.js";
import { decoratePoMailBadges, poMailFailedHint, poMailSlot } from "/static/modules/po_mail_status.js";
import { CHECKING_TEXT, OutcomeUncertainError, checkOutcome, isOutcomeUnknown, notWrittenText } from "/static/modules/erp_outcome.js";

const LEAD_DAYS = 14;

let _config = null;
let _supplier = null; // { id, name }
let _lines = [];
let _busy = false;
let _initialized = false;
let _searchTimer = null;
let _defaultDue = null; // /api/holidays/default-due：{ date, reason }（今天 + LEAD_DAYS 再套用假日規則）
let _companions = []; // 後段加工（另開一張採購單）的明細
let _taxManual = false; // 使用者手動改過課稅別後，換供應商不再自動覆蓋
let _terms = null; // /api/erp/po/terms：{ supplier_id, tax_kind, tax_mode, tax_type, exempt_tax_type }

export const CURRENCY_LABELS = { NTD: "台幣", USD: "美金" };
const CURRENCY_SOURCE_TEXT = { erp: "正航最近採購單", site: "本站最近採購單", default: "查無紀錄，預設台幣", manual: "手動" };

function pad(n) { return String(n).padStart(2, "0"); }

function defaultDate() {
  const d = new Date();
  d.setDate(d.getDate() + LEAD_DAYS);
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`;
}

function newLine(part = "") {
  return {
    part, name: "", qty: "", price: "", date: _defaultDue?.date || defaultDate(), dateHint: _defaultDue?.reason || "",
    hint: null, qtyAuto: false, pp: [],
    currency: "NTD", currencySrc: "", currencyBill: "", currencyManual: false,
  };
}

/** 日期旁的小提示：預設日期遇假日已提前、或使用者選到非上班日。 */
function shiftHintText(r, userPicked) {
  if (!r?.shifted) return "";
  if (userPicked) {
    if (r.reason_code !== "holiday") return "";
    const [, m, d] = String(r.date).split("-");
    return `所選日期非上班日，建議 ${Number(m)}/${Number(d)}`;
  }
  return r.reason;
}

async function loadDefaultDue() {
  try {
    const r = await apiJson(`/api/holidays/default-due?days=${LEAD_DAYS}`);
    _defaultDue = { date: r.date, reason: shiftHintText(r, false) };
    // 還沒動過的空白行也套用
    for (const l of _lines) {
      if (!l.part.trim() && l.qty === "" && l.price === "") { l.date = _defaultDue.date; l.dateHint = _defaultDue.reason; }
    }
    renderLines();
  } catch (_) {
    _defaultDue = null;
  }
}

async function hintLineDate(line) {
  try {
    const r = await apiJson(`/api/holidays/shift?date=${encodeURIComponent(line.date)}`);
    line.dateHint = shiftHintText(r, true);
    renderLines();
    renderCompanions();
  } catch (_) { /* 提示失敗不影響 */ }
}

/** 加工件數量 = 基礎件數量 × 比例，無條件進位成整數。 */
export function linkedQty(qty, ratio) {
  const v = Number(qty) * Number(ratio);
  return Number.isFinite(v) && v > 0 ? Math.ceil(Math.round(v * 1e6) / 1e6) : 0;
}

/** 數量欄下方的提示（MOQ 以「近 N 次進貨量的最大公因數」估算）：
 *  「需 1,234，近10次進貨最大公因數 6,000」；低於主檔 / 正航最小採購量時註明「…最大公因數 X，低於主檔MOQ，用主檔 Y」；改用其他來源時註明：「需 X，MOQ Y（主檔）」/「（正航最小採購量）」；
 *  手動行沒有缺料需求（需求缺漏或 ≤ 1 的佔位值）就不顯示「需」；完全沒有資料顯示「無 MOQ 資料」。
 *  source 為空字串 = 沒有查過 MOQ，不顯示 MOQ 部分。receipt = { qty, date, gcd, count, floor }。 */
export function moqHintText(need, moq, source, receipt = null) {
  const n = Number(need);
  const hasNeed = Number.isFinite(n) && n > 1;
  const m = Number(moq);
  const hasMoq = Number.isFinite(m) && m > 0;
  let part = "";
  const floored = hasMoq && receipt?.floor && receipt?.gcd;
  if (hasMoq && source === "last_receipt") {
    part = `近${receipt?.count}次進貨最大公因數 ${fmtMoney(m)}`;
  } else if (floored && source === "erp_minpurch") {
    part = `近${receipt.count}次進貨最大公因數 ${fmtMoney(receipt.gcd)}，低於正航最小採購量，用 ${fmtMoney(m)}`;
  } else if (floored && source === "site_master") {
    part = `近${receipt.count}次進貨最大公因數 ${fmtMoney(receipt.gcd)}，低於主檔MOQ，用主檔 ${fmtMoney(m)}`;
  } else if (hasMoq && source === "erp_minpurch") {
    part = `MOQ ${fmtMoney(m)}（正航最小採購量）`;
  } else if (hasMoq && source === "site_master") {
    part = `MOQ ${fmtMoney(m)}（主檔）`;
  } else if (hasMoq) {
    part = `MOQ ${fmtMoney(m)}`;
  } else if (source === "none") {
    part = "無 MOQ 資料";
  }
  return [hasNeed ? `需 ${fmtMoney(n)}` : "", part].filter(Boolean).join("，");
}

function fmtMoney(value) {
  const n = Number(value);
  return Number.isFinite(n) ? n.toLocaleString("zh-TW", { maximumFractionDigits: 2 }) : "—";
}

function requireEdit() {
  if (isEditAuthenticated()) return true;
  showToast("目前為唯讀模式，請先登入編輯。");
  openEditAuthModal();
  return false;
}

// ── 目標公司徽章 ────────────────────────────────────────────────────────────
function renderBadge() {
  const el = document.getElementById("erp-po-badge");
  const previewBtn = document.getElementById("btn-erp-po-preview");
  if (!el) return;
  if (!_config) {
    el.className = "erp-po-badge is-unavailable";
    el.textContent = "無法使用：讀取設定失敗";
  } else if (!_config.available) {
    el.className = "erp-po-badge is-unavailable";
    el.textContent = `無法使用　${_config.reason || ""}`;
  } else {
    el.className = `erp-po-badge ${_config.is_test ? "is-test" : "is-prod"}`;
    el.textContent = `寫入：${_config.label}`;
  }
  if (previewBtn) previewBtn.disabled = !_config?.available;
}

async function loadConfig() {
  try {
    _config = await apiJson("/api/erp/po/config");
    const salesman = document.getElementById("erp-po-salesman");
    if (salesman && !salesman.value.trim()) salesman.value = _config.default_salesman || "017";
  } catch (_) {
    _config = null;
  }
  renderBadge();
}

// ── 供應商搜尋 ──────────────────────────────────────────────────────────────
function renderSupplier() {
  const el = document.getElementById("erp-po-supplier-selected");
  if (!el) return;
  el.textContent = _supplier ? `已選：${_supplier.id} ${_supplier.name}` : "尚未選擇供應商";
  el.classList.toggle("is-selected", Boolean(_supplier));
}

function selectSupplier(id, name) {
  _supplier = { id, name };
  const input = document.getElementById("erp-po-supplier-input");
  if (input) input.value = "";
  hideSupplierResults();
  renderSupplier();
  void refreshTerms();
}

function hideSupplierResults() {
  const list = document.getElementById("erp-po-supplier-results");
  if (list) { list.hidden = true; list.innerHTML = ""; }
}

async function searchSuppliers() {
  const input = document.getElementById("erp-po-supplier-input");
  const list = document.getElementById("erp-po-supplier-results");
  const q = input?.value.trim() || "";
  if (!list) return;
  if (!q) { hideSupplierResults(); return; }
  try {
    const data = await apiJson(`/api/erp/po/suppliers?q=${encodeURIComponent(q)}`);
    const rows = data.suppliers || [];
    list.hidden = false;
    list.innerHTML = rows.length
      ? rows.map(r => `<li data-id="${esc(r.id)}" data-name="${esc(r.short_name || r.full_name)}">
          <span class="mono">${esc(r.id)}</span> ${esc(r.short_name)} <span class="erp-po-hint">${esc(r.full_name)}</span></li>`).join("")
      : '<li class="is-empty">找不到符合的供應商</li>';
  } catch (error) {
    list.hidden = false;
    list.innerHTML = `<li class="is-empty">搜尋失敗：${esc(error.message)}</li>`;
  }
}

// ── 明細 ────────────────────────────────────────────────────────────────────
function renderLines() {
  const body = document.getElementById("erp-po-lines");
  if (!body) return;
  body.innerHTML = _lines.map((l, i) => `<tr data-idx="${i}">
    <td>${i + 1}</td>
    <td><input type="text" data-field="part" value="${esc(l.part)}" class="mono" autocomplete="off">${
      (l.pp || []).filter(pp => !_companions.some(c => c.part === pp.process_part)).map(pp =>
        `<div class="erp-po-hint pp-linked">有後段加工 ${esc(pp.process_part)}　<button class="btn btn-secondary btn-sm" data-act="add-pp" data-pp="${esc(pp.process_part)}" type="button">加入後段加工（×${esc(pp.ratio)}）</button></div>`).join("")}</td>
    <td class="erp-po-name">${esc(l.name) || '<span class="erp-po-hint">—</span>'}</td>
    <td><input type="number" data-field="qty" value="${esc(l.qty)}" min="0" step="any" class="num">${
      l.hint ? `<div class="erp-po-hint erp-po-moq-hint">${esc(moqHintText(l.hint.need, l.hint.moq, l.hint.moq_source, l.hint.receipt))}</div>` : ""}</td>
    <td><input type="number" data-field="price" value="${esc(l.price)}" min="0" step="any" class="num"></td>
    <td><select data-field="currency">${Object.entries(CURRENCY_LABELS).map(([code, label]) =>
      `<option value="${code}"${l.currency === code ? " selected" : ""}>${label} ${code}</option>`).join("")}</select>${
      l.currencySrc ? `<div class="erp-po-hint">${esc(currencySourceText(l))}</div>` : ""}</td>
    <td><input type="date" data-field="date" value="${esc(l.date)}">${l.dateHint ? `<div class="erp-po-hint shortage-po-adjusted">${esc(l.dateHint)}</div>` : ""}</td>
    <td><button class="btn btn-danger btn-sm" data-act="remove" type="button">移除</button></td>
  </tr>`).join("");
}

export function currencySourceText(l) {
  if (l.currencyManual) return "手動";
  const base = CURRENCY_SOURCE_TEXT[l.currencySrc] || "";
  return l.currencyBill ? `${base} ${l.currencyBill}` : base;
}

/** 依目前供應商查預設幣別（每料號）與課稅別；使用者手動改過的不覆蓋。 */
async function refreshTerms(onlyIdx = null) {
  if (!_supplier) return;
  const sid = _supplier.id;
  const targets = _lines.filter((l, i) => (onlyIdx === null || i === onlyIdx) && l.part.trim() && !l.currencyManual);
  try {
    const data = await apiPost("/api/erp/po/terms", { supplier_id: sid, parts: targets.map(l => l.part.trim()) });
    if (!_supplier || _supplier.id !== sid) return;
    _terms = data;
    for (const l of targets) {
      const t = (data.currencies || {})[l.part.trim().toUpperCase()];
      if (t && !l.currencyManual) { l.currency = t.currency; l.currencySrc = t.source; l.currencyBill = t.bill_no || ""; }
    }
    if (!_taxManual) {
      const sel = document.getElementById("erp-po-tax");
      if (sel) sel.value = data.tax_mode || "taxable";
    }
    renderTaxHint();
    renderLines();
  } catch (_) { /* 查不到預設值不影響開單：沿用台幣 / 應稅，可手動改 */ }
}

function renderTaxHint() {
  const el = document.getElementById("erp-po-tax-hint");
  if (!el) return;
  const known = _terms && _supplier && _terms.supplier_id === _supplier.id;
  el.textContent = taxHintText(known ? _terms : null, _taxManual, document.getElementById("erp-po-tax")?.value);
}

/** 課稅別提示：依正航供應商 comCustTrade.TaxKind（0 應稅，非 0 免稅，免稅寫入課稅別代碼）。 */
export function taxHintText(terms, manual, mode) {
  if (!terms) return "依正航供應商課稅別（TaxKind）：0 應稅，其餘免稅";
  const kind = Number(terms.tax_kind || 0);
  const base = kind ? `正航供應商課稅別 ${kind} → 預設免稅` : "正航供應商課稅別 0 → 預設應稅";
  if (!manual) return base;
  const code = mode === "exempt" ? `，寫入課稅別 ${terms.exempt_tax_type ?? (kind || 4)}` : "，寫入課稅別 0";
  return `手動選擇${code}（${base}）`;
}

function receiptOf(d) {
  return { qty: d.last_receipt_qty, date: d.last_receipt_date, gcd: d.receipt_gcd, count: d.receipt_count, floor: d.moq_floor_applied };
}

async function fillDefaults(idx) {
  const line = _lines[idx];
  const part = line?.part.trim();
  if (!part) return;
  try {
    const d = await apiJson(`/api/erp/po/part-defaults?part=${encodeURIComponent(part)}`);
    if (_lines[idx] !== line || line.part.trim() !== part) return; // 使用者已改掉
    line.name = d.found ? d.product_name : "（正航查無此料號）";
    if (d.found) line.part = d.part_number || line.part;
    if ((line.price === "" || line.price === null) && d.last_price !== null && d.last_price !== undefined) line.price = String(d.last_price);
    if ((line.qty === "" || line.qty === null) && d.suggested_qty !== null && d.suggested_qty !== undefined) {
      line.qty = String(Math.max(1, d.suggested_qty));
      line.qtyAuto = true;
      if (d.need_qty) line.hint = { need: d.need_qty, moq: d.moq, moq_source: d.moq_source, receipt: receiptOf(d) };
    } else if (line.qtyAuto && Number(d.moq) > 0) {
      // 從低庫存帶入的數量尚未被改過：補上 ERP 最低採購量（本站 MOQ 已在帶入時處理）
      const need = Number(line.hint?.need || line.qty);
      line.qty = String(Math.max(Number(line.qty) || 0, Math.ceil(Number(d.moq))));
      line.hint = { need, moq: d.moq, moq_source: d.moq_source, receipt: receiptOf(d) };
    }
    // 其餘情況（手動行沒有缺料需求）：只顯示 MOQ 估算來源，不顯示「需」
    if (!d.found) line.hint = null;
    else if (!line.hint) line.hint = { need: null, moq: d.moq, moq_source: d.moq_source, receipt: receiptOf(d) };
    else line.hint = { ...line.hint, moq: d.moq, moq_source: d.moq_source, receipt: receiptOf(d) };
    let supplierChanged = false;
    if (idx === 0 && !_supplier && d.supplier_id) { _supplier = { id: d.supplier_id, name: d.supplier_name }; supplierChanged = true; }
    void refreshTerms(supplierChanged ? null : idx);
    line.pp = [];
    try {
      const key = (d.part_number || part).toUpperCase();
      const chk = await apiJson(`/api/postprocess/check?parts=${encodeURIComponent(key)}`);
      if (_lines[idx] === line) line.pp = (chk.links || {})[key] || [];
    } catch (_) { /* 後段加工提示失敗不影響開單 */ }
    renderSupplier();
    renderLines();
  } catch (error) {
    showToast(`讀取料號資料失敗：${error.message}`, { tone: "error" });
  }
}

function onLinesInput(event) {
  const field = event.target.dataset?.field;
  const tr = event.target.closest("tr[data-idx]");
  if (!field || !tr) return;
  const line = _lines[Number(tr.dataset.idx)];
  if (field === "currency") return; // 由 change 事件處理
  line[field] = event.target.value;
  if (field === "qty") line.qtyAuto = false; // 使用者自行改量後不再自動調整
}

function onLinesChange(event) {
  const field = event.target.dataset?.field;
  const tr = event.target.closest("tr[data-idx]");
  if (!tr) return;
  if (field === "date") { void hintLineDate(_lines[Number(tr.dataset.idx)]); return; }
  if (field === "currency") {
    const line = _lines[Number(tr.dataset.idx)];
    line.currency = event.target.value;
    line.currencyManual = true;
    renderLines();
    return;
  }
  if (field === "part") void fillDefaults(Number(tr.dataset.idx));
}

/** 使用者確認 → 加入後段加工明細（另開一張採購單，供應商 / 單價取自加工件的正航資料）。 */
async function addCompanion(line, processPart) {
  const pp = (line.pp || []).find(x => x.process_part === processPart);
  const qty = linkedQty(line.qty, pp?.ratio);
  if (!pp || !qty) { showToast("請先填鈞洋件數量", { tone: "error" }); return; }
  if (_companions.some(c => c.part === processPart)) return;
  try {
    const d = await apiJson(`/api/erp/po/part-defaults?part=${encodeURIComponent(processPart)}`);
    // 加工件預交日 = 鈞洋件預交日 + 4 天（鈞洋件比加工件早 4 天到），再套用假日規則
    const base = new Date(`${line.date || _defaultDue?.date}T00:00:00`);
    base.setDate(base.getDate() + 4);
    const raw = `${base.getFullYear()}-${pad(base.getMonth() + 1)}-${pad(base.getDate())}`;
    const shifted = await apiJson(`/api/holidays/shift?date=${raw}`);
    _companions.push({
      part: d.part_number || processPart, name: d.found ? d.product_name : "（正航查無此料號）", qty: String(qty),
      price: d.last_price === null || d.last_price === undefined ? "" : String(d.last_price),
      date: shifted.date, dateHint: shiftHintText(shifted, false),
      supplierId: d.supplier_id || "", supplierName: d.supplier_name || "", from: line.part, ratio: pp.ratio,
    });
    renderLines();
    renderCompanions();
  } catch (error) {
    showToast(`讀取加工件資料失敗：${error.message}`, { tone: "error" });
  }
}

function renderCompanions() {
  const box = document.getElementById("erp-po-companions");
  if (!box) return;
  if (!_companions.length) { box.hidden = true; box.innerHTML = ""; return; }
  box.hidden = false;
  box.innerHTML = `<h4 class="erp-po-history-title">後段加工（另開一張採購單，依供應商分開）</h4>
    <div class="erp-po-table-wrap"><table class="erp-po-table"><thead><tr>
      <th>料號</th><th>品名</th><th>供應商</th><th>數量</th><th>單價（未稅）</th><th>預計進貨日</th><th></th></tr></thead><tbody>
    ${_companions.map((c, i) => `<tr data-cidx="${i}">
      <td class="mono">${esc(c.part)}<div class="erp-po-hint pp-linked">← ${esc(c.from)} ×${esc(c.ratio)}</div></td>
      <td>${esc(c.name)}</td>
      <td><input type="text" class="mono" data-cfield="supplierId" value="${esc(c.supplierId)}" autocomplete="off"><div class="erp-po-hint">${esc(c.supplierName)}</div></td>
      <td><input type="number" class="num" data-cfield="qty" value="${esc(c.qty)}" min="0" step="any"></td>
      <td><input type="number" class="num" data-cfield="price" value="${esc(c.price)}" min="0" step="any"></td>
      <td><input type="date" data-cfield="date" value="${esc(c.date)}">${c.dateHint ? `<div class="erp-po-hint shortage-po-adjusted">${esc(c.dateHint)}</div>` : ""}</td>
      <td><button class="btn btn-danger btn-sm" data-act="remove-companion" type="button">移除</button></td></tr>`).join("")}
    </tbody></table></div>`;
}

function onCompanionsInput(event) {
  const field = event.target.dataset?.cfield;
  const tr = event.target.closest("tr[data-cidx]");
  if (!field || !tr) return;
  const c = _companions[Number(tr.dataset.cidx)];
  c[field] = event.target.value;
  if (field === "supplierId") c.supplierName = "";
}

function onCompanionsChange(event) {
  const field = event.target.dataset?.cfield;
  const tr = event.target.closest("tr[data-cidx]");
  if (!tr) return;
  const c = _companions[Number(tr.dataset.cidx)];
  if (field === "date") void (async () => {
    try {
      const r = await apiJson(`/api/holidays/shift?date=${encodeURIComponent(c.date)}`);
      c.dateHint = shiftHintText(r, true);
      renderCompanions();
    } catch (_) { /* 提示失敗不影響 */ }
  })();
}

function onCompanionsClick(event) {
  const btn = event.target.closest('[data-act="remove-companion"]');
  const tr = event.target.closest("tr[data-cidx]");
  if (!btn || !tr) return;
  _companions.splice(Number(tr.dataset.cidx), 1);
  renderCompanions();
  renderLines();
}

function onLinesClick(event) {
  const add = event.target.closest('[data-act="add-pp"]');
  if (add) {
    const addTr = add.closest("tr[data-idx]");
    if (addTr && requireEdit()) void addCompanion(_lines[Number(addTr.dataset.idx)], add.dataset.pp);
    return;
  }
  const btn = event.target.closest('[data-act="remove"]');
  const tr = event.target.closest("tr[data-idx]");
  if (!btn || !tr) return;
  _lines.splice(Number(tr.dataset.idx), 1);
  if (!_lines.length) _lines.push(newLine());
  renderLines();
}

// 供低庫存提醒呼叫：帶入料號與建議數量（已含 MOQ）；meta = { need, moq, moq_source, receipt } 用來顯示取整提示
/** 目前開採購單頁的供應商與已填行數（低庫存「開採購單」判斷是否同廠商併單用）；沒選供應商回 null。 */
export function purchaseDraftSupplier() {
  return _supplier ? { ..._supplier, lines: _lines.filter(l => l.part.trim()).length } : null;
}

/** 清空開採購單頁（供應商、明細、後段加工），不碰已寫入的採購單。 */
export function clearPurchaseDraft() {
  _supplier = null;
  _lines = [newLine()];
  _companions = [];
  renderSupplier();
  renderLines();
  renderCompanions();
}

export function prefillPurchaseOrder(part, qty, meta = null) {
  const empty = _lines.length === 1 && !_lines[0].part.trim();
  if (empty) _lines = [];
  if (meta?.supplier?.id && !_supplier) {
    // 低庫存帶入：用低庫存判斷的廠商（同廠商的料併在同一張）
    _supplier = { id: meta.supplier.id, name: meta.supplier.name || meta.supplier.id };
    renderSupplier();
  }
  const line = newLine(String(part || "").toUpperCase());
  line.qty = qty ? String(qty) : "";
  line.qtyAuto = Boolean(qty);
  if (meta && meta.need) line.hint = { need: meta.need, moq: meta.moq, moq_source: meta.moq_source, receipt: meta.receipt };
  _lines.push(line);
  renderLines();
  void fillDefaults(_lines.length - 1);
  if (!_defaultDue) {
    // 預設預交日尚未載入（假日規則）：載入後補套到這一行
    const rawDate = line.date;
    void loadDefaultDue().then(() => {
      if (_defaultDue && line.date === rawDate) { line.date = _defaultDue.date; line.dateHint = _defaultDue.reason; renderLines(); }
    });
  }
}

// ── 預覽 / 寫入 ─────────────────────────────────────────────────────────────
/** 依幣別把明細分組（順序依第一次出現）：同一張採購單只能有一種幣別，美金 / 台幣混在一起就拆成多張。 */
export function splitLinesByCurrency(lines) {
  const groups = new Map();
  for (const l of lines) {
    const curr = l.currency || "NTD";
    if (!groups.has(curr)) groups.set(curr, []);
    groups.get(curr).push(l);
  }
  return [...groups.entries()].map(([currency, items]) => ({ currency, lines: items }));
}

function buildBodies() {
  if (!_supplier) throw new Error("請先選擇供應商");
  const lines = _lines.filter(l => l.part.trim() || l.qty !== "" || l.price !== "");
  if (!lines.length) throw new Error("請至少輸入一行明細");
  const taxMode = document.getElementById("erp-po-tax")?.value || "taxable";
  return splitLinesByCurrency(lines).map(g => ({
    supplier_id: _supplier.id,
    remark: document.getElementById("erp-po-remark")?.value.trim() || "",
    salesman: document.getElementById("erp-po-salesman")?.value.trim() || null,
    currency: g.currency,
    tax_mode: taxMode,
    lines: g.lines.map(l => ({
      part_number: l.part.trim(),
      qty: Number(l.qty),
      price: l.price === "" ? NaN : Number(l.price),
      pre_in_date: l.date,
      currency: l.currency || "NTD",
    })),
  }));
}

/** 後段加工明細 → 依供應商分組的採購單請求（每個供應商一張）。 */
function buildCompanionBodies() {
  const groups = new Map();
  for (const c of _companions) {
    const sid = c.supplierId.trim();
    if (!sid) throw new Error(`後段加工 ${c.part}：請填供應商`);
    const qty = Number(c.qty);
    const price = c.price === "" ? NaN : Number(c.price);
    if (!(qty > 0) || !Number.isFinite(price) || price < 0) throw new Error(`後段加工 ${c.part}：請填數量與單價`);
    if (!groups.has(sid)) groups.set(sid, []);
    groups.get(sid).push({ part_number: c.part, qty, price, pre_in_date: c.date });
  }
  const salesman = document.getElementById("erp-po-salesman")?.value.trim() || null;
  const remark = document.getElementById("erp-po-remark")?.value.trim() || "";
  return [...groups.entries()].map(([supplier_id, lines]) => ({
    supplier_id, remark: remark ? `${remark}（後段加工）` : "後段加工", salesman, lines,
  }));
}

function setBusy(busy) {
  _busy = busy;
  const previewBtn = document.getElementById("btn-erp-po-preview");
  if (previewBtn) previewBtn.disabled = busy || !_config?.available;
  document.getElementById("btn-erp-po-create")?.toggleAttribute("disabled", busy);
}

function hideResult() {
  const el = document.getElementById("erp-po-result");
  if (el) { el.hidden = true; el.innerHTML = ""; }
}

function previewCard(p, withBadge) {
  const masters = p.masters_to_copy?.length
    ? `<div class="erp-po-warn">將先從來源公司複製以下主檔到 ${esc(p.target_label)}：${p.masters_to_copy.map(m => `${esc(m.label)} ${esc(m.key)}`).join("、")}</div>`
    : "";
  return `
    ${withBadge ? `<div class="erp-po-badge ${p.is_test ? "is-test" : "is-prod"} erp-po-badge-small">寫入：${esc(p.target_label)}</div>` : ""}
    <div class="erp-po-preview-head">預計單號 <strong class="mono">${esc(p.bill_no)}</strong>（實際單號以寫入結果為準）　供應商 ${esc(p.supplier.id)} ${esc(p.supplier.name)}　採購員 ${esc(p.salesman)}</div>
    <div class="erp-po-preview-head">幣別 <strong>${esc(CURRENCY_LABELS[p.currency] || p.currency || "台幣")} ${esc(p.currency || "NTD")}</strong>${
      p.currency && p.currency !== "NTD" ? `（匯率 ${esc(p.exch_rate)}）` : ""}　課稅別 <strong>${esc(p.tax_label || "應稅（外加 5%）")}</strong></div>
    <div class="erp-po-hint">付款條件 / 地址取自範本單 ${esc(p.template_bill_no)}${p.remark ? `　備註：${esc(p.remark)}` : ""}</div>
    ${masters}
    <table class="erp-po-table">
      <thead><tr><th>#</th><th>料號</th><th>品名</th><th class="num">數量</th><th class="num">單價</th><th class="num">未稅金額</th><th class="num">稅額</th><th>預計進貨日</th></tr></thead>
      <tbody>${p.lines.map(l => `<tr><td>${l.row_no}</td><td class="mono">${esc(l.part_number)}</td><td>${esc(l.product_name)}</td>
        <td class="num">${fmtMoney(l.qty)}</td><td class="num">${fmtMoney(l.price)}</td><td class="num">${fmtMoney(l.amount)}</td>
        <td class="num">${fmtMoney(l.tax_amt)}</td><td>${esc(l.pre_in_date)}</td></tr>`).join("")}</tbody>
    </table>
    <div class="erp-po-totals">${p.currency && p.currency !== "NTD" ? `${esc(p.currency)} ` : ""}未稅 <strong>${fmtMoney(p.totals.sum_amount)}</strong>　稅額 <strong>${fmtMoney(p.totals.sum_tax)}</strong>　合計 <strong>${fmtMoney(p.totals.total)}</strong>${
      p.currency && p.currency !== "NTD" ? `　（本幣未稅 NT$ ${fmtMoney(p.totals.local_total)}、稅 NT$ ${fmtMoney(p.totals.local_tax)}）` : ""}</div>`;
}

/** 後端 postprocess_warning（鈞洋件有後段加工對應但加工件不在同一批）轉成提示文字。 */
export function postprocessWarningText(items) {
  const lines = (items || []).map(i => `・${i.base_part} 需搭配後段加工 ${i.process_part}（建議數量 ${fmtMoney(i.suggested_qty)}，比例 ×${fmtMoney(i.ratio)}）`);
  return `以下鈞洋件有後段加工對應，但加工件不在這批採購單中：\n${lines.join("\n")}`;
}

function renderPreview(mains, companions = []) {
  const el = document.getElementById("erp-po-preview");
  if (!el) return;
  const p = mains[0];
  const covered = new Set(_companions.map(c => c.part));
  const seen = new Set();
  const missing = mains.flatMap(m => m.postprocess_warning || [])
    .filter(w => !covered.has(w.process_part) && !seen.has(`${w.base_part}|${w.process_part}`) && seen.add(`${w.base_part}|${w.process_part}`));
  const total = mains.length + companions.length;
  el.innerHTML = `
    ${mains.length > 1 ? `<div class="erp-po-warn">明細同時有美金與台幣，將依幣別分開開 ${mains.length} 張採購單。</div>` : ""}
    ${mains.map((m, i) => `${i ? "<hr>" : ""}${previewCard(m, i === 0)}`).join("")}
    ${missing.length ? `<div class="erp-po-warn">${esc(postprocessWarningText(missing))}</div>` : ""}
    ${companions.map(c => `<hr>${previewCard(c, false)}`).join("")}
    <div class="erp-po-actions"><span class="spacer"></span>
      <button class="btn btn-danger" id="btn-erp-po-create" type="button">確認寫入正航${total > 1 ? `（共 ${total} 張）` : ""}</button></div>`;
  el.hidden = false;
  el.dataset.target = p.target_label;
  document.getElementById("btn-erp-po-create")?.addEventListener("click", handleCreate);
}

async function handlePreview() {
  if (_busy || !requireEdit()) return;
  hideResult();
  let bodies;
  try { bodies = buildBodies(); } catch (error) { showToast(error.message, { tone: "error" }); return; }
  if (bodies.some(b => b.lines.some(l => !Number.isFinite(l.qty) || !Number.isFinite(l.price)))) {
    showToast("請填寫每一行的數量與單價", { tone: "error" });
    return;
  }
  setBusy(true);
  try {
    const mains = [];
    for (const b of bodies) mains.push(await apiPost("/api/erp/po/preview", b));
    const companions = [];
    for (const c of buildCompanionBodies()) companions.push(await apiPost("/api/erp/po/preview", c));
    renderPreview(mains, companions);
  } catch (error) {
    const el = document.getElementById("erp-po-preview");
    if (el) { el.hidden = true; el.innerHTML = ""; }
    showToast(`預覽失敗：${error.message}`, { tone: "error", sticky: true });
  } finally {
    setBusy(false);
  }
}

class CancelledError extends Error {}
class NotWrittenError extends Error {} // 斷線後查證，確定沒寫入

export function newToken() {
  return globalThis.crypto?.randomUUID?.() || `${Date.now()}-${Math.random()}`;
}

function showResult(kind, html) {
  const result = document.getElementById("erp-po-result");
  if (!result) return;
  result.className = `erp-po-result is-${kind}`;
  result.innerHTML = html;
  result.hidden = false;
}

/** 斷線後查證這張採購單：已寫入就回傳結果；沒寫入丟 NotWrittenError；查不出來丟 OutcomeUncertainError。 */
async function resolveOne(token) {
  showResult("pending", CHECKING_TEXT);
  const r = await checkOutcome(() => apiPost("/api/erp/po/check", { client_token: token }));
  if (r.status !== "written") throw new NotWrittenError(`這張採購單${notWrittenText(r.error)}`);
  return r;
}

/** 建立一張採購單；送出後斷線就查證有沒有寫入。 */
async function createOne(body, coveredParts) {
  try {
    return await postOne(body, coveredParts);
  } catch (error) {
    if (error instanceof CancelledError || !isOutcomeUnknown(error)) throw error;
    return resolveOne(body.client_token);
  }
}

/** 送出一張採購單；後端回 postprocess_warning / duplicate_warning 時先確認再重送。使用者取消丟 CancelledError。 */
async function postOne(body, coveredParts) {
  let payload = { ...body, confirm: true };
  for (;;) {
    const r = await apiPost("/api/erp/po/create", payload);
    // 後端沒有寫入任何東西；使用者確認後才帶旗標重送
    if (r.postprocess_warning?.length) {
      const uncovered = r.postprocess_warning.filter(w => !coveredParts.has(w.process_part));
      if (uncovered.length && !window.confirm(`${postprocessWarningText(uncovered)}\n\n仍要只開這張採購單嗎？`)) {
        throw new CancelledError("已取消：鈞洋件的後段加工件不在這批採購單中，未寫入。");
      }
      payload = { ...payload, confirm_missing_postprocess: true };
    } else if (r.duplicate_warning) {
      if (!window.confirm(duplicateWarningText(r.duplicate_warning))) {
        throw new CancelledError("已取消：明細在本站已開過採購單，未寫入。");
      }
      payload = { ...payload, allow_duplicate: true };
    } else {
      return r;
    }
  }
}

async function handleCreate() {
  if (_busy || !requireEdit()) return;
  const label = document.getElementById("erp-po-preview")?.dataset.target || _config?.label || "";
  let bodies;
  let companionBodies;
  try { bodies = buildBodies(); companionBodies = buildCompanionBodies(); } catch (error) { showToast(error.message, { tone: "error" }); return; }
  const count = bodies.length + companionBodies.length;
  if (!window.confirm(`確定要在「${label}」建立${count > 1 ? ` ${count} 張` : "這張"}採購單嗎？\n寫入後無法從本系統修改或刪除。`)) return;
  const covered = new Set(_companions.map(c => c.part));
  const queue = [...bodies.map(b => [b, covered]), ...companionBodies.map(c => [c, new Set()])]
    .map(([body, parts]) => [{ ...body, client_token: newToken() }, parts]);
  const done = [];
  setBusy(true);
  try {
    for (const [body, parts] of queue) done.push(await createOne(body, parts));
  } catch (error) {
    if (error instanceof OutcomeUncertainError) showUncertain(queue[done.length][0].client_token, done, queue.length);
    else showResult("error", `${esc(failText(error))}${esc(writtenText(done))}`);
  } finally {
    setBusy(false);
    void refreshHistory();
  }
  if (done.length === queue.length) finishCreate(done);
}

function failText(error) {
  if (error instanceof CancelledError || error instanceof NotWrittenError) return error.message;
  return `${error.status === 409 ? "⚠ 這次沒有送出：" : "❌ 寫入失敗："}${error.message}`;
}

function writtenText(done) {
  return done.length ? `（已寫入 ${done.map(r => r.bill_no).join("、")}，其餘未寫入）` : "";
}

function hidePreview() {
  const preview = document.getElementById("erp-po-preview");
  if (preview) { preview.hidden = true; preview.innerHTML = ""; }
}

/** 還不確定某一張有沒有寫入：收掉確認鈕避免重複開單，並提供「再查一次」。 */
function showUncertain(token, done, total, form = formState()) {
  hidePreview();
  const rest = total - done.length - 1;
  const others = `${done.length ? `已寫入 ${done.map(r => r.bill_no).join("、")}。` : ""}${rest ? `後面 ${rest} 張沒有送出。` : ""}`;
  showResult("error", `${esc(new OutcomeUncertainError().message + others)}<button type="button" class="btn btn-sm" id="btn-erp-po-recheck">再查一次</button>`);
  document.getElementById("btn-erp-po-recheck")?.addEventListener("click", () => { void recheckOutcome(token, done, total, form); });
}

async function recheckOutcome(token, done, total, form) {
  if (_busy || !requireEdit()) return;
  setBusy(true);
  try {
    const written = [...done, await resolveOne(token)];
    if (written.length === total) finishCreate(written, formState() === form);
    else showResult("error", `已寫入 ${esc(written.map(r => r.bill_no).join("、"))}，後面 ${total - written.length} 張沒有送出，請刪掉已開的明細再重新預覽。`);
  } catch (error) {
    if (error instanceof OutcomeUncertainError) showUncertain(token, done, total, form);
    else showResult("error", `${esc(failText(error))}${esc(writtenText(done))}`);
  } finally {
    setBusy(false);
    void refreshHistory();
  }
}

function formState() {
  return JSON.stringify([_supplier, _lines, _companions]);
}

/** resetForm = false：等查證時使用者已經在填下一張，不可清掉。 */
function finishCreate(done, resetForm = true) {
  showResult("ok", done.map(r =>
    `<div>✅ 已寫入 ${esc(r.target_label)}：採購單 <strong class="mono">${esc(r.bill_no)}</strong> ${poMailSlot(r.bill_no)}（${esc(r.supplier.id)}），${r.tax_label ? `${esc(r.tax_label)}，` : ""}含稅合計 ${r.currency && r.currency !== "NTD" ? `${esc(r.currency)} ` : ""}${fmtMoney(r.totals.total)}</div>`).join(""));
  const result = document.getElementById("erp-po-result");
  if (result) void decoratePoMailBadges(result);
  if (resetForm) {
    hidePreview();
    _lines = [newLine()];
    _companions = [];
    _taxManual = false;
    renderTaxHint();
    renderLines();
    renderCompanions();
  }
  showToast(`已建立採購單 ${done.map(r => r.bill_no).join("、")}`, { tone: "success" });
}

/** 重複開單警告（後端 duplicate_warning）轉成確認視窗文字：每行列出料號與已開過的單號 / 日期 / 數量。 */
export function duplicateWarningText(items) {
  const lines = (items || []).map(d => {
    const prior = (d.matches || []).map(m => `${m.bill_no}（${m.date}，數量 ${fmtMoney(m.qty)}）`).join("、");
    return `・${d.part_number}${d.supplier_id ? `（供應商 ${d.supplier_id}）` : ""}：已開 ${prior}`;
  });
  return `以下明細本站已經開過採購單：\n${lines.join("\n")}\n\n仍要再開一次嗎？`;
}

// ── 歷史 ────────────────────────────────────────────────────────────────────
/** 單行「為哪些訂單而買」的文字；空陣列 / 未提供代表舊單沒有紀錄。 */
export function allocationText(allocs) {
  if (!allocs || !allocs.length) return "—（舊單無紀錄）";
  if (allocs.every(a => a.kind === "manual")) return "手動（未綁訂單）";
  const parts = allocs.map(a => {
    if (a.kind === "moq_round") return `MOQ 進位 ×${fmtMoney(a.qty)}`;
    if (a.kind === "user_over") return `使用者改量多買 ×${fmtMoney(a.qty)}`;
    if (a.kind === "pending_transfer") return `補前批待調撥 ×${fmtMoney(a.qty)}`;
    if (a.kind === "extra") return `多買（舊紀錄，未綁訂單）×${fmtMoney(a.qty)}`; // v2026.11.11.2 以前的舊單
    if (a.kind === "manual") return `未綁訂單 ×${fmtMoney(a.qty)}`;
    const po = a.customer_po ? `（PO ${a.customer_po}）` : "";
    return `${[a.order_code, a.model].filter(Boolean).join(" ") || `訂單 ${a.order_id}`}${po} ×${fmtMoney(a.qty)}`;
  });
  return `用於：${parts.join("；")}`;
}

function historyLinesHtml(o, lines) {
  if (o.status !== "ok") return "";
  const byRow = new Map();
  for (const a of o.allocations || []) {
    if (!byRow.has(a.row_no)) byRow.set(a.row_no, []);
    byRow.get(a.row_no).push(a);
  }
  return lines.map((l, i) => `<div class="erp-po-hint"><span class="mono">${esc(l.part_number)}</span> ${esc(allocationText(byRow.get(l.row_no ?? i + 1)))}</div>`).join("");
}

async function refreshHistory() {
  const body = document.getElementById("erp-po-history");
  if (!body) return;
  try {
    const data = await apiJson("/api/erp/po/history");
    const rows = data.orders || [];
    body.innerHTML = rows.length ? rows.map(o => {
      let lines = [];
      try { lines = JSON.parse(o.lines_json || "[]"); } catch (_) { /* 舊資料格式異常則略過 */ }
      const first = lines.slice(0, 2).map(l => `${esc(l.part_number)}×${fmtMoney(l.qty)}`).join("、");
      const more = lines.length > 2 ? ` 等 ${lines.length} 行` : "";
      const ok = o.status === "ok";
      return `<tr class="${ok ? "" : "erp-po-row-error"}">
        <td>${esc(String(o.created_at).slice(0, 16).replace("T", " "))}</td>
        <td class="mono">${esc(o.bill_no) || "—"}${ok && o.bill_no ? ` ${poMailSlot(o.bill_no)}` : ""}${o.erp_deleted ? ' <span class="po-status-badge badge-no-bom" title="正航已查無此單（或供應商不同），本機紀錄保留">正航已刪</span>' : ""}</td>
        <td>${esc(o.target_db)}</td>
        <td>${esc(o.supplier_id)} ${esc(o.supplier_name)}</td>
        <td>${first}${more}${historyLinesHtml(o, lines)}</td>
        <td class="num">${ok ? fmtMoney(o.total) : "—"}</td>
        <td>${ok ? "成功" : o.status === "pending" ? "待確認，請到正航核對" : `<span title="${esc(o.error)}">失敗：${esc(String(o.error).slice(0, 40))}</span>`}</td></tr>`;
    }).join("") : '<tr><td colspan="7" class="erp-po-hint">尚無紀錄</td></tr>';
  } catch (error) {
    body.innerHTML = `<tr><td colspan="7" class="erp-po-hint">讀取失敗：${esc(error.message)}</td></tr>`;
    return;
  }
  void decorateHistoryMail(false);
}

async function decorateHistoryMail(force) {
  const body = document.getElementById("erp-po-history");
  if (body) await decoratePoMailBadges(body, { force });
  const hint = document.getElementById("erp-po-mail-hint");
  if (hint) hint.textContent = await poMailFailedHint();
}

// 供缺料採購在寫入後更新開採購單的歷史紀錄
export function refreshErpPurchaseHistory() {
  return refreshHistory();
}

export async function onErpPurchaseTabActivated() {
  await Promise.all([loadConfig(), refreshHistory(), loadDefaultDue()]);
}

export async function initErpPurchase() {
  if (_initialized) return;
  _initialized = true;
  _lines = [newLine()];
  renderLines();
  renderSupplier();
  const body = document.getElementById("erp-po-lines");
  body?.addEventListener("input", onLinesInput);
  body?.addEventListener("change", onLinesChange);
  body?.addEventListener("click", onLinesClick);
  const comp = document.getElementById("erp-po-companions");
  comp?.addEventListener("input", onCompanionsInput);
  comp?.addEventListener("change", onCompanionsChange);
  comp?.addEventListener("click", onCompanionsClick);
  document.getElementById("btn-erp-po-add-line")?.addEventListener("click", () => {
    if (_lines.length >= 50) { showToast("最多 50 行", { tone: "error" }); return; }
    _lines.push(newLine());
    renderLines();
  });
  document.getElementById("btn-erp-po-preview")?.addEventListener("click", handlePreview);
  document.getElementById("erp-po-tax")?.addEventListener("change", () => {
    _taxManual = true;
    renderTaxHint();
    // 已有預覽 → 依新課稅別重算稅額（寫入一律以畫面當下設定為準）
    const preview = document.getElementById("erp-po-preview");
    if (preview && !preview.hidden && !_busy) void handlePreview();
  });
  document.getElementById("btn-erp-po-mail-refresh")?.addEventListener("click", () => { void decorateHistoryMail(true); });
  document.getElementById("erp-po-supplier-input")?.addEventListener("input", () => {
    clearTimeout(_searchTimer);
    _searchTimer = setTimeout(() => { void searchSuppliers(); }, 250);
  });
  document.getElementById("erp-po-supplier-results")?.addEventListener("click", event => {
    const li = event.target.closest("li[data-id]");
    if (li) selectSupplier(li.dataset.id, li.dataset.name);
  });
  await Promise.all([loadConfig(), loadDefaultDue()]);
}
