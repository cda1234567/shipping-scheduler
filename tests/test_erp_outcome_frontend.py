"""前端：開 Invoice、開採購單、缺料採購、一鍵調撥送出時斷線，會先查證，不會直接說寫入失敗，也不自動重送。"""
from __future__ import annotations

import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

HARNESS = r"""
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import { esc } from './static/modules/api.js';

const flush = async () => { for (let i = 0; i < 30; i++) await new Promise(r => setTimeout(r, 0)); };
const err = (status, detail) => Object.assign(new Error(detail || `HTTP ${status}`), { status, payload: detail ? { detail } : null });

// 載入模組；respond(path, body) 決定每次 POST 的回應，Error 就丟出
function load(names, respond) {
  const source = names.map(n => fs.readFileSync(`./static/modules/${n}.js`, 'utf8')).join('\n')
    .replace(/^import [\s\S]*?;\r?\n/gm, '').replace(/^export /gm, '');
  const els = {}, calls = [], asked = [], toasts = [];
  const mk = id => ({ id, hidden: false, disabled: false, value: '', textContent: '', className: '', dataset: {}, _h: [], _html: '',
    addEventListener(_, fn) { this._h.push(fn); }, click() { this._h.forEach(fn => fn({})); this.onclick?.(); }, toggleAttribute() {},
    get innerHTML() { return this._html; },
    set innerHTML(v) { this._html = v; for (const m of v.matchAll(/id="([^"]+)"/g)) els[m[1]] = mk(m[1]); } });
  const confirm = text => { asked.push(text); return true; };
  let now = 0; // 3 秒的查證間隔直接快轉；單次逾時（15 秒）不觸發
  const ctx = vm.createContext({
    console, esc, crypto: globalThis.crypto, confirm, window: { confirm }, Date: class extends Date { static now() { return now; } },
    setTimeout: (fn, ms) => { if (ms === 3000) { now += ms; setTimeout(fn, 0); } },
    document: { getElementById: id => (els[id] ||= mk(id)), querySelectorAll: () => [] },
    showToast: msg => toasts.push(msg), isEditAuthenticated: () => true, openEditAuthModal() {},
    poMailSlot: () => '', decoratePoMailBadges: async () => {}, poMailFailedHint: async () => '',
    apiJson: async () => ({ invoices: [], orders: [], records: [], available: true, label: '公司3' }),
    apiPost: async (path, body) => { calls.push({ path, body }); const r = respond(path, body, calls); if (r instanceof Error) throw r; return r; },
  });
  vm.runInContext(source, ctx);
  return { els, calls, asked, toasts, run: code => vm.runInContext(code, ctx),
    count: name => calls.filter(c => c.path.endsWith(name)).length };
}
"""

INVOICE = r"""
const written = { status: 'written', target_label: '公司3', bill_no: 'ST-9', customer: { id: 'C1' }, currency: 'USD', totals: { total: 100 } };
async function invoice(respond) {
  const t = load(['erp_outcome', 'erp_invoice'], respond);
  t.run(`_token = 'tok'; _picker = { clear() {}, getSelection: () => [], reload: async () => { throw new Error('讀取失敗'); } };
    _preview = { inv_date: 20261028, update_cost: true, exch_rate: 31, bill_no: 'ST-9', customer: { id: 'C1' } };
    buildBody = () => ({ inv_date: 20261028, update_cost: true, client_token: _token });`);
  await t.run('handleCreate()');
  t.box = t.els['erp-invoice-result'];
  return t;
}
{ // 502 → 網站重啟中也 502 → 查到已寫入；後續明細更新失敗不會蓋掉結果
  let n = 0;
  const t = await invoice(path => path.endsWith('/create') || n++ === 0 ? err(502) : written);
  assert.deepEqual([t.count('/create'), t.count('/check')], [1, 2]);
  assert.equal(t.calls[1].body.client_token, 'tok');
  assert.ok(t.box.innerHTML.includes('已寫入') && t.box.innerHTML.includes('ST-9') && t.box.className.includes('is-ok'));
}
{ // 查了兩次都沒有才說沒寫入
  const t = await invoice(path => path.endsWith('/create') ? err(502) : { status: 'not_written', error: '' });
  assert.equal(t.count('/check'), 2);
  assert.ok(t.box.innerHTML.includes('可以重新送出'));
}
{ // 查不出來：收掉預覽，可再查一次
  let down = true;
  const t = await invoice(path => path.endsWith('/create') || down ? err(502) : written);
  assert.ok(t.box.innerHTML.includes('還不能確定') && !t.box.innerHTML.includes('可以重新送出'));
  assert.equal(t.run('_preview'), null);
  down = false;
  t.els['btn-erp-invoice-recheck'].click(); await flush();
  assert.ok(t.box.innerHTML.includes('ST-9'));
  assert.equal(t.count('/create'), 1);
}
{ // 近期開過 + 超開：各問一次，兩個確認都帶上
  const t = await invoice((path, body) => !body.confirm_repeat
    ? { repeat_warning: [{ bill_no: 'ST-8', created_at: '2026-10-28T09:00:00', sc_no: 'MO-1', row_no: 1, part_number: 'P', qty: 5 }] }
    : !body.confirm ? { confirm_warning: [{ sc_no: 'MO-1', row_no: 1, part_number: 'P', qty_remain: 1, qty: 5 }] } : written);
  assert.equal(t.count('/create'), 3);
  assert.ok(t.asked[1].includes('ST-8') && t.box.innerHTML.includes('ST-9'));
}
{ // 本站明確回報的失敗不查證
  const t = await invoice(() => err(503, '寫入正航失敗，已 rollback'));
  assert.equal(t.count('/check'), 0);
  assert.ok(t.box.innerHTML.includes('寫入失敗：寫入正航失敗'));
}
"""

PURCHASE = r"""
const bill = no => ({ target_label: '公司3', bill_no: no, supplier: { id: 'S1' }, currency: 'NTD', totals: { total: 100 } });
async function purchase(respond) {
  const t = load(['erp_outcome', 'erp_purchase'], respond);
  t.run(`buildBodies = () => [{ n: 1 }, { n: 2 }, { n: 3 }]; buildCompanionBodies = () => [];
    renderTaxHint = renderLines = renderCompanions = () => {};`);
  await t.run('handleCreate()');
  t.box = t.els['erp-po-result'];
  return t;
}
{ // 第二張斷線但已寫入：接著開第三張，三張都列出來，沒有重送
  const t = await purchase((path, body) => path.endsWith('/check') ? { status: 'written', ...bill('PO-2') }
    : body.n === 2 ? err(502) : bill(`PO-${body.n}`));
  assert.equal(t.count('/create'), 3);
  for (const no of ['PO-1', 'PO-2', 'PO-3']) assert.ok(t.box.innerHTML.includes(no), no);
  const tokens = t.calls.filter(c => c.path.endsWith('/create')).map(c => c.body.client_token);
  assert.equal(new Set(tokens).size, 3);
  assert.equal(t.calls.find(c => c.path.endsWith('/check')).body.client_token, tokens[1]);
}
{ // 第二張沒寫入：停下來，說明已寫入哪張
  const t = await purchase((path, body) => path.endsWith('/check') ? { status: 'not_written' } : body.n === 2 ? err(502) : bill(`PO-${body.n}`));
  assert.equal(t.count('/create'), 2);
  assert.ok(t.box.innerHTML.includes('可以重新送出') && t.box.innerHTML.includes('已寫入 PO-1'));
}
{ // 第二張查不出來：不能說「其餘未寫入」，後面的不送；再查一次後說清楚
  let down = true;
  const t = await purchase((path, body) => path.endsWith('/check') ? (down ? err(503, '連不上') : { status: 'written', ...bill('PO-2') })
    : body.n === 2 ? err(502) : bill(`PO-${body.n}`));
  assert.ok(t.box.innerHTML.includes('還不能確定') && t.box.innerHTML.includes('PO-1') && t.box.innerHTML.includes('後面 1 張沒有送出'));
  assert.ok(!t.box.innerHTML.includes('其餘未寫入'));
  assert.equal(t.els['erp-po-preview'].hidden, true);
  down = false;
  t.els['btn-erp-po-recheck'].click(); await flush();
  assert.ok(t.box.innerHTML.includes('PO-2') && t.box.innerHTML.includes('後面 1 張沒有送出'));
  assert.equal(t.count('/create'), 2);
}
{ // 確認重複後又查出另一張斷線的單：要再問一次，不能當成已寫入
  let n = 0;
  const t = await purchase((path, body) => body.n === 1 && n++ < 2 ? { ok: false, duplicate_warning: [{ part_number: 'P', matches: [] }] } : bill(`PO-${body.n}`));
  assert.equal(t.asked.length, 3);
  assert.ok(t.box.innerHTML.includes('PO-1') && !t.box.innerHTML.includes('undefined'));
}
{ // 等查證時已經在填下一張：再查一次不可清掉
  let down = true;
  const t = await purchase((path, body) => path.endsWith('/check') ? (down ? err(503, '連不上') : { status: 'written', ...bill('PO-3') })
    : body.n === 3 ? err(502) : bill(`PO-${body.n}`));
  t.run(`_lines = [{ part: 'NEXT' }]`);
  down = false;
  t.els['btn-erp-po-recheck'].click(); await flush();
  assert.ok(t.box.innerHTML.includes('PO-3'));
  assert.equal(t.run('_lines[0].part'), 'NEXT');
}
{ // 重複提醒確認後，用同一個識別碼重送
  const t = await purchase((path, body) => body.n === 1 && !body.allow_duplicate
    ? { duplicate_warning: [{ part_number: 'P', matches: [] }] } : bill(`PO-${body.n}`));
  assert.equal(t.calls[0].body.client_token, t.calls[1].body.client_token);
  assert.ok(t.box.className.includes('is-ok'));
}
"""

SHORTAGE = r"""
const ok = { ok: true, supplier_id: 'S1', supplier: { id: 'S1', name: '甲' }, bill_no: 'PO-1', totals: { total: 100 }, lines: [{ part_number: 'P1' }] };
const bad = { ok: false, supplier_id: 'S2', error: '送出時連線中斷，沒有寫進正航', part_numbers: ['P2'] };
async function shortage(respond) {
  const t = load(['erp_outcome', 'shortage_po'], respond);
  t.run(`newToken = () => 'tok'; refreshErpPurchaseHistory = async () => {}; previewIsCurrent = () => true; renderGroups = () => {};
    _previewResults = [{ ok: true, supplier_id: 'S1' }, { ok: true, supplier_id: 'S2' }];
    buildGroups = () => [{ supplier_id: 'S1' }, { supplier_id: 'S2' }];
    var testRows = ['1', '2'].map(n => ({ part: 'P' + n, supplierId: 'S' + n, checked: true, alreadyOrdered: [] }));
    checkedRows = () => testRows.filter(r => r.checked);`.replace("newToken = ", "var newToken = ").replace("refreshErpPurchaseHistory = ", "var refreshErpPurchaseHistory = "));
  await t.run('handleCreate()');
  t.box = t.els['shortage-po-result'];
  return t;
}
for (const first of [err(502), { results: [{ ...ok, ok: false, pending: true, error: '結果不確定' }] }]) { // 斷線、或某張 commit 結果不確定
  const t = await shortage(path => path.endsWith('/create') ? first : { status: 'not_written', results: [ok, bad] });
  assert.deepEqual([t.count('/create'), t.count('/check')], [1, 2]);
  assert.equal(t.calls[1].body.client_token, 'tok');
  assert.ok(t.box.innerHTML.includes('PO-1') && t.box.innerHTML.includes('沒有寫進正航'));
  assert.deepEqual([...t.run('testRows.map(r => r.checked)')], [false, true], '已寫入的取消勾選，沒寫入的留著');
}
{
  let down = true;
  const t = await shortage(path => path.endsWith('/create') || down ? err(502) : { status: 'written', results: [ok] });
  assert.ok(t.box.innerHTML.includes('還不能確定'));
  assert.equal(t.run('_previewResults'), null);
  down = false;
  t.els['btn-shortage-po-recheck'].click(); await flush();
  assert.ok(t.box.innerHTML.includes('PO-1'));
}
"""

TRANSFER = r"""
const preview = { preview_token: 'pv', batches: [{ key: '2026/11-1', code: '11-1', rows: [], totals: { transfer: 5 } }] };
async function transfer(respond) {
  const t = load(['erp_outcome', 'transfer_view', 'erp_transfer'], (path, body, calls) => path.endsWith('/preview') ? preview : respond(path, body, calls));
  t.run(`_config = { available: true, label: '公司3' }; _data = ${JSON.stringify(preview)}; _clientToken = 'tok'; _checked = new Set(['2026/11-1']);`);
  await t.run('submit()');
  t.box = t.els['transfer-result'];
  return t;
}
const done = { status: 'written', results: [{ batch_key: '2026/11-1', ok: true, move_no: 'RM-1' }], stopped: [] };
for (const first of [err(502), { results: [{ batch_key: '2026/11-1', ok: false, pending: true, error: '結果不確定' }], stopped: [] }]) {
  const t = await transfer(path => path.endsWith('/create') ? first : done);
  assert.deepEqual([t.count('/create'), t.count('/check')], [1, 1]);
  assert.deepEqual([t.calls[1].body.client_token, t.calls[1].body.batches[0]], ['tok', '2026/11-1']);
  assert.ok(t.box.innerHTML.includes('11-1 → RM-1'), t.box.innerHTML);
}
{
  let down = true;
  const t = await transfer(path => path.endsWith('/create') || down ? err(502) : done);
  assert.ok(t.box.innerHTML.includes('還不能確定') && !t.box.textContent.includes('沒有寫入'));
  down = false;
  t.els['btn-transfer-recheck'].click(); await flush();
  assert.ok(t.box.innerHTML.includes('RM-1'));
  assert.equal(t.calls.at(-2).body.client_token, 'tok', '重新預覽後仍查原本那次');
}
{
  const t = await transfer(() => err(400, '預覽已失效，請重新預覽'));
  assert.equal(t.count('/check'), 0);
  assert.equal(t.box.textContent, '沒有寫入：預覽已失效，請重新預覽');
}
"""


class ErpOutcomeFrontendTests(unittest.TestCase):
    def test_scenarios_with_node(self):
        for name, script in (("invoice", INVOICE), ("purchase", PURCHASE), ("shortage", SHORTAGE), ("transfer", TRANSFER)):
            with self.subTest(name):
                done = subprocess.run(["node", "--input-type=module", "-e", HARNESS + script], cwd=ROOT,
                                      capture_output=True, text=True, encoding="utf-8")
                self.assertEqual(done.returncode, 0, done.stdout + done.stderr)


if __name__ == "__main__":
    unittest.main()
