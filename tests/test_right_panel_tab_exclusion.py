from __future__ import annotations

import json
import re
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCHEDULE_JS = ROOT / "static" / "modules" / "schedule.js"

EXTRACTED_FUNCTIONS = [
    "normalizePartKey",
    "isCustomerSuppliedTabPart",
    "excludeCustomerSuppliedTabParts",
    "mergePostDispatchShortageLists",
    "getPostDispatchShortageKey",
    "syncPostDispatchShortagesFromCompletedDrafts",
    "showPostDispatchShortages",
    "renderPostDispatchPanel",
    "renderShortagePanel",
]


def extract_function(src: str, name: str) -> str:
    match = re.search(rf"^(?:async\s+)?function\s+{name}\s*\(", src, re.M)
    if not match:
        raise AssertionError(f"function {name} not found")
    start = match.start()
    depth = 0
    i = src.index(") {", match.end() - 1) + 2  # 函式本體起點（略過參數預設值的 {}）
    for j in range(i, len(src)):
        if src[j] == "{":
            depth += 1
        elif src[j] == "}":
            depth -= 1
            if depth == 0:
                return src[start:j + 1]
    raise AssertionError(f"function {name} not closed")


NODE_HARNESS = r"""
const assert = require('node:assert/strict');
const vm = require('node:vm');
const code = require('node:fs').readFileSync(0, 'utf8');
const calls = { tabs: [], badges: [] };
const scroll = { innerHTML: '', querySelectorAll: () => [] };
const ctx = {
  calls, scroll,
  document: { getElementById: () => scroll },
  esc: v => String(v ?? ''),
  fmt: v => String(v),
  roundShortageUiValue: v => Number(v || 0),
  renderShortageGroupHtml: items => items.map(item => `<i>${item.part_number}</i>`).join(''),
  renderMainDeficitSectionHtml: items => items.map(item => `<m>${item.part_number}</m>`).join(''),
  updateRightPanelTabs: (...args) => calls.tabs.push(args),
  setRightPanelBadge: (...args) => calls.badges.push(args),
  renderMainStockReadError: () => false,
  renderPurchaseReminderPanel: () => {},
  bindMoqEditors: () => {},
  bindShortageMoqBadgeEditors: () => {},
  isOrderScopedPart: () => false,
  normalizeOrderId: v => (Number.isInteger(Number(v)) ? Number(v) : null),
  buildOrderPartKey: (id, part) => `${id}:${part}`,
  responseShortages: [],
  draftShortages: [],
  buildPostDispatchShortagesFromResponse: list => list,
  buildPostDispatchShortagesFromCompletedDrafts: () => ctx.draftShortages,
};
vm.createContext(ctx);
vm.runInContext(`
var _rightPanelMode = 'shortages';
var _rightPanelActiveTab = 'shortages';
var _lastShortagePanelData = { shortages: [], csShortages: [], mainDeficits: [] };
var _postDispatchShortages = [];
${code}
`, ctx);
const run = src => vm.runInContext(src, ctx);
const parts = list => Array.from(list, item => item.part_number);
const reset = () => { calls.tabs.length = 0; calls.badges.length = 0; scroll.innerHTML = ''; };
"""


class RightPanelTabExclusionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.src = SCHEDULE_JS.read_text(encoding="utf-8")
        cls.code = "\n".join(extract_function(cls.src, name) for name in EXTRACTED_FUNCTIONS)

    def run_node(self, body: str):
        result = subprocess.run(
            ["node", "-e", NODE_HARNESS + body],
            input=self.code, cwd=ROOT, capture_output=True, text=True, encoding="utf-8",
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_main_file_negative_items_exclude_tab_case_insensitive(self):
        # 空排程分支：renderShortagePanel(buildMainStockNegativeItems(), [], [])
        items = [
            {"part_number": "OC-70019B-TAB"},
            {"part_number": "IC-TPD2EUSB30-tab"},
            {"part_number": " UC-F0023A-Tab "},
            {"part_number": "EC-10001A"},
        ]
        self.run_node(f"""
reset();
run(`renderShortagePanel({json.dumps(items)}, [], [])`);
assert.deepEqual(parts(run('_lastShortagePanelData.shortages')), ['EC-10001A']);
assert.ok(scroll.innerHTML.includes('EC-10001A'));
assert.ok(!/-TAB/i.test(scroll.innerHTML));
assert.deepEqual(calls.tabs.at(-1), [1]);
assert.deepEqual(calls.badges.at(-1), [1]);
""")

    def test_order_and_customer_shortages_exclude_tab_and_counts(self):
        shortages = [{"part_number": "IC-A1"}, {"part_number": "OC-70019B-TAB"}]
        cs = [{"part_number": "UC-F0023A-TAB"}, {"part_number": "UC-B2"}]
        main = [{"part_number": "ic-tpd2eusb30-tab"}, {"part_number": "OC-C3"}]
        self.run_node(f"""
reset();
run(`renderShortagePanel({json.dumps(shortages)}, {json.dumps(cs)}, {json.dumps(main)})`);
const data = run('_lastShortagePanelData');
assert.deepEqual(parts(data.shortages), ['IC-A1']);
assert.deepEqual(parts(data.csShortages), ['UC-B2']);
assert.deepEqual(parts(data.mainDeficits), ['OC-C3']);
assert.deepEqual(calls.tabs.at(-1), [3]);
assert.deepEqual(calls.badges.at(-1), [3]);
assert.ok(!/-TAB/i.test(scroll.innerHTML));
""")

    def test_only_tab_parts_shows_empty_panel(self):
        self.run_node("""
reset();
run(`renderShortagePanel([{ part_number: 'OC-70019B-TAB' }], [], [])`);
assert.ok(scroll.innerHTML.includes('無缺料'));
assert.deepEqual(calls.tabs.at(-1), [0]);
assert.deepEqual(calls.badges.at(-1), [0]);
""")

    def test_post_dispatch_list_excludes_tab(self):
        self.run_node("""
reset();
ctx.draftShortages = [{ part_number: 'UC-F0023A-tab', model: 'M2' }, { part_number: 'OC-D4', model: 'M2' }];
run(`showPostDispatchShortages([{ part_number: 'OC-70019B-TAB', model: 'M1' }, { part_number: 'IC-E5', model: 'M1' }])`);
assert.deepEqual(parts(run('_postDispatchShortages')), ['IC-E5', 'OC-D4']);
assert.deepEqual(calls.tabs.at(-1), [2]);
assert.deepEqual(calls.badges.at(-1), [2]);
assert.ok(scroll.innerHTML.includes('IC-E5') && scroll.innerHTML.includes('OC-D4'));
assert.ok(!/-TAB/i.test(scroll.innerHTML));
run('syncPostDispatchShortagesFromCompletedDrafts()');
assert.deepEqual(parts(run('_postDispatchShortages')), ['OC-D4']);
""")

    def test_filter_is_panel_only(self):
        # 計算與 order badge 來源不過濾 -TAB
        for name in ("buildRightPanelShortageData", "buildMainStockNegativeItems",
                     "buildCheckedOrderVisibleShortageBadgeMap"):
            self.assertNotIn("excludeCustomerSuppliedTabParts", extract_function(self.src, name), name)
        self.assertEqual(self.src.count("excludeCustomerSuppliedTabParts("), 6)


if __name__ == "__main__":
    unittest.main()
