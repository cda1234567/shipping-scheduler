import { apiJson, apiPatch, showToast } from "./api.js";
import { refresh as refreshSchedule } from "./schedule.js";

let _initialized = false;
let _activeSheet = "";
let _sheetNames = [];
let _workbookMeta = { filename: "", loaded_at: "" };
let _isLoading = false;
let _loadToken = 0;
let _luckyMounted = false;
let _suppressNextHook = false;
let _suppressProgrammaticUpdates = 0;
let _suppressHeaderFormatHooksUntil = 0;
// 上次載入的主檔版本：fileVersion 依主檔檔案 mtime/size（後端 mtime_ns/file_size），
// 舊後端沒這欄才退回比對 loaded_at；null = 不確定，下次切回分頁一定重抓
let _lastFreshness = null;
let _partLocations = {};
let _batchLocations = {};
let _keyboardScrollBound = false;
let _undoKeyBound = false;
let _saveStatusTimer = null;
let _headerTexts = new Map();
let _partTexts = new Map();
let _mountId = 0;
// 已存進主檔、可以復原的修改；重新載入表格就清空
let _undoStack = [];
let _editSeq = 0;
let _pendingSaves = 0;
// 最後一次存檔之後，只改到畫面的動作（排序、插列、調欄寬…），由 Luckysheet 自己復原；
// true = 會讓畫面和主檔對不起來，復原或重新整理前不能再改格子
let _screenOps = [];
let _ignoreScreenOp = false;
let _undoBlocked = false;
let _needsRefresh = false;
let _programmatic = false;
let _cellOps = new Map();

export async function navigateToPart(partNumber, batchCode = "") {
  const key = String(partNumber || "").trim().toUpperCase();
  if (!key) return false;
  if (!_luckyMounted || !window.luckysheet) {
    await refreshMainPreviewV2({ eager: true, force: false });
  }
  const rowIndex = _partLocations[key];
  if (rowIndex === undefined) return false;
  try {
    const ls = window.luckysheet;
    const sheet = ls.getAllSheets ? ls.getAllSheets()[0] : null;
    const cells = sheet?.celldata || [];
    let lastCol = 0;
    const code = String(batchCode || "").trim();
    if (code && _batchLocations[code] !== undefined) {
      lastCol = _batchLocations[code] + 2;
    } else {
      for (const cell of cells) {
        if ((cell.r ?? -1) === rowIndex && (cell.c ?? -1) > lastCol && cell.v?.v != null && cell.v?.v !== "") {
          lastCol = cell.c;
        }
      }
    }
    if (ls.setRangeShow) {
      ls.setRangeShow({ row: [rowIndex, rowIndex], column: [lastCol, lastCol] });
    }
    // setRangeShow 不會自動捲到位置，手動設 DOM scrollTop/Left
    const stage = document.getElementById("main-preview-v2-stage");
    const scrollY = stage?.querySelector(".luckysheet-scrollbar-y");
    const scrollX = stage?.querySelector(".luckysheet-scrollbar-x");
    if (scrollY) {
      const rowConfig = sheet?.config?.rowlen || {};
      let top = 0;
      for (let i = 0; i < rowIndex; i++) top += Number(rowConfig[i] || 19);
      scrollY.scrollTop = Math.max(0, top - 100);
    }
    if (scrollX && lastCol > 0) {
      const colConfig = sheet?.config?.columnlen || {};
      let left = 0;
      for (let i = 0; i < lastCol; i++) left += Number(colConfig[i] || 73);
      scrollX.scrollLeft = Math.max(0, left - 200);
    }
    return true;
  } catch (err) {
    console.error("[main_preview_v2] navigateToPart failed", err);
    return false;
  }
}

const LS_WRAP_KEY = "mainPreviewV2.headerWrap";
const LS_COLLEN_PREFIX = "mainPreviewV2.columnlen.";
const LS_ROWLEN_PREFIX = "mainPreviewV2.rowlen.";
const HEADER_WRAP_ROW_HEIGHT = 80;
const HEADER_WRAP_VALUE = "2";
const HEADER_CLIP_VALUE = "0";
const NEGATIVE_FONT_COLOR = "#FF0000";
const NORMAL_FONT_COLOR = "#000000";
const HEADER_DISPLAY_BREAK_MIN_LENGTH = 9;
const SCREEN_MOVED_MESSAGE = "排序、插列、取代或拖曳只改了畫面，沒有存進主檔。請先復原，或按「重新讀取」，再修改";
// 這些動作不會改變格子內容或位置
const HARMLESS_SCREEN_OPS = new Set([
  "resize", "cellRowChange", "showHidRows", "showHidCols", "filtershow", "datachangeAll_filter",
  "datachangeAll_filter_clear", "zoomChange", "viewChange", "borderChange", "postil", "imageCtrl", "updateCF", "updateAF",
]);
let _wrapEnabled = (() => {
  try { return localStorage.getItem(LS_WRAP_KEY) !== "0"; } catch (_) { return true; }
})();

function loadLayout(sheetName) {
  const safe = (key, fallback) => {
    try { return JSON.parse(localStorage.getItem(key) || "null") ?? fallback; } catch (_) { return fallback; }
  };
  return {
    columnlen: safe(LS_COLLEN_PREFIX + sheetName, {}),
    rowlen: safe(LS_ROWLEN_PREFIX + sheetName, {}),
  };
}

function saveLayoutPart(prefix, sheetName, idx, value) {
  if (!sheetName) return;
  const key = prefix + sheetName;
  let obj = {};
  try { obj = JSON.parse(localStorage.getItem(key) || "{}") || {}; } catch (_) { obj = {}; }
  obj[idx] = value;
  try { localStorage.setItem(key, JSON.stringify(obj)); } catch (_) {}
}

function updateWrapButtonLabel() {
  const btn = document.getElementById("btn-main-preview-v2-toggle-wrap");
  if (btn) btn.textContent = `標題列換行: ${_wrapEnabled ? "開" : "關"}`;
}

function setSaveStatus(text, tone = "ok", duration = 0) {
  const el = document.getElementById("main-preview-v2-save-status");
  if (!el) return;
  if (_saveStatusTimer) {
    clearTimeout(_saveStatusTimer);
    _saveStatusTimer = null;
  }
  el.classList.toggle("is-working", tone === "working");
  el.classList.toggle("is-warn", tone === "warn");
  el.classList.toggle("is-error", tone === "error");
  const textEl = el.querySelector("span:last-child");
  if (textEl) textEl.textContent = text || "已同步";
  if (duration > 0) {
    _saveStatusTimer = setTimeout(() => {
      setSaveStatus("已同步", "ok");
    }, duration);
  }
}

export function initMainPreviewV2() {
  if (_initialized) return;
  _initialized = true;

  document.getElementById("btn-main-preview-v2-refresh")?.addEventListener("click", () => {
    void refreshMainPreviewV2({ force: true, eager: true });
  });

  document.getElementById("main-preview-v2-sheet-select")?.addEventListener("change", event => {
    const sheet = event.target.value || "";
    if (!sheet || sheet === _activeSheet) return;
    void refreshMainPreviewV2({ force: true, sheet, eager: true });
  });

  updateWrapButtonLabel();
  document.getElementById("btn-main-preview-v2-toggle-wrap")?.addEventListener("click", () => {
    _wrapEnabled = !_wrapEnabled;
    try { localStorage.setItem(LS_WRAP_KEY, _wrapEnabled ? "1" : "0"); } catch (_) {}
    updateWrapButtonLabel();
    void refreshMainPreviewV2({ force: true, eager: true });
  });

  document.getElementById("btn-main-preview-v2-scroll-right")?.addEventListener("click", () => {
    if (!_luckyMounted || !window.luckysheet) return;
    try {
      const stage = document.getElementById("main-preview-v2-stage");
      const scrollEl = stage?.querySelector(".luckysheet-scrollbar-x");
      if (scrollEl) {
        scrollEl.scrollLeft = scrollEl.scrollWidth;
      }
      if (window.luckysheet?.scroll) {
        window.luckysheet.scroll({ scrollWidth: Number.MAX_SAFE_INTEGER });
      }
    } catch (err) {
      console.error("[main_preview_v2] scrollToRight failed", err);
    }
  });
}

export async function onMainPreviewV2TabActivated() {
  // 已 mount 過 → 快速 check 主檔是否變動，沒變就跳過重 mount
  if (_luckyMounted && _lastFreshness) {
    try {
      // meta=1 只回 filename / loaded_at / mtime_ns / file_size，不重抓整張表
      const payload = await apiJson("/api/main-file/preview?meta=1");
      if (isSameMainFile(_lastFreshness, payload)) return;
    } catch (_) {}
  }
  await refreshMainPreviewV2({ eager: true });
}

export async function refreshMainPreviewV2({ force = false, sheet = "", eager = false } = {}) {
  const panel = document.getElementById("tab-main-preview-v2");
  const isActive = panel?.classList.contains("active");
  if (!isActive && !eager) return;
  if (_isLoading && !force) return;

  const stage = document.getElementById("main-preview-v2-stage");
  if (!stage) return;

  if (typeof window.luckysheet === "undefined") {
    renderStatus("Luckysheet 尚未載入完成，請稍候再試。");
    return;
  }

  const token = ++_loadToken;
  _isLoading = true;
  renderStatus("正在載入目前 live 主檔...");

  try {
    const requestedSheet = sheet || _activeSheet || "";
    const url = new URL("/api/main-file/preview", window.location.origin);
    if (requestedSheet) url.searchParams.set("sheet", requestedSheet);
    // compact=1 省略空白格（前端本來就不畫），JSON 小約 7 倍
    url.searchParams.set("compact", "1");

    const payload = await apiJson(`${url.pathname}${url.search}`);
    if (token !== _loadToken) return;

    _workbookMeta = {
      filename: payload.filename || "",
      loaded_at: payload.loaded_at || "",
    };
    _sheetNames = payload.sheet_names || [];
    _activeSheet = payload.selected_sheet || payload.sheet?.name || requestedSheet || _sheetNames[0] || "";

    renderSheetSelect();
    mountLuckysheet(payload);
    renderMeta(payload.sheet);
    _lastFreshness = freshnessOf(payload);
  } catch (error) {
    if (token !== _loadToken) return;
    renderStatus(error.message || "讀取主檔失敗");
  } finally {
    if (token === _loadToken) _isLoading = false;
  }
}

function mountLuckysheet(payload) {
  const stage = document.getElementById("main-preview-v2-stage");
  if (!stage) return;

  const sheet = payload.sheet || {};
  const celldata = buildCelldata(sheet);
  rememberPositions(sheet);

  _partLocations = {};
  _batchLocations = {};
  const batchCodeRe = /^\d+-\d+$/;
  for (const rowEntry of (sheet?.rows || [])) {
    const rowIndex = (rowEntry?.index || 1) - 1;
    if (rowIndex === 0) {
      // 第 1 列：找批次 code → col 起點
      for (const cell of (rowEntry?.cells || [])) {
        const value = String(cell?.value || "").trim();
        if (batchCodeRe.test(value)) {
          const col0 = (cell.col || 1) - 1;
          if (!(value in _batchLocations)) _batchLocations[value] = col0;
        }
      }
      continue;
    }
    const partCell = (rowEntry?.cells || []).find(c => (c?.col || 0) === 1);
    const partKey = String(partCell?.value || "").trim().toUpperCase();
    if (!partKey || partKey in _partLocations) continue;
    _partLocations[partKey] = rowIndex;
  }
  const rowCount = Math.max(sheet.row_count || sheet.rows?.length || 100, 100);
  const colCount = Math.max(sheet.col_count || (sheet.columns?.length) || 26, 26);

  if (_luckyMounted && window.luckysheet?.destroy) {
    try { window.luckysheet.destroy(); } catch (_) {}
  }

  stage.innerHTML = "";
  stage.style.minHeight = "600px";

  _suppressNextHook = true;
  _mountId += 1;
  _undoStack = [];
  _screenOps = [];
  _undoBlocked = false;
  _needsRefresh = false;

  window.luckysheet.create({
    container: "main-preview-v2-stage",
    title: _workbookMeta.filename || "主檔預覽 v2",
    lang: "zh",
    showinfobar: false,
    showsheetbar: false,
    showstatisticBar: false,
    enableAddRow: false,
    enableAddBackTop: false,
    showtoolbarConfig: {
      undoRedo: true,
      paintFormat: false,
      currencyFormat: false,
      percentageFormat: false,
      numberDecrease: false,
      numberIncrease: false,
      moreFormats: false,
      font: false,
      fontSize: false,
      bold: false,
      italic: false,
      strikethrough: false,
      underline: false,
      textColor: false,
      fillColor: false,
      border: false,
      mergeCell: false,
      horizontalAlignMode: false,
      verticalAlignMode: false,
      textWrapMode: false,
      textRotateMode: false,
      image: false,
      link: false,
      chart: false,
      postil: false,
      pivotTable: false,
      function: false,
      frozenMode: true,
      sortAndFilter: true,
      conditionalFormat: false,
      dataVerification: false,
      splitColumn: false,
      screenshot: false,
      findAndReplace: true,
      protection: false,
      print: false,
    },
    data: [{
      name: sheet.name || _activeSheet || "Sheet1",
      celldata,
      row: rowCount,
      column: colCount,
      config: buildLuckysheetConfig(sheet),
      status: 1,
      order: 0,
      frozen: {
        type: "rangeBoth",
        range: { row_focus: 0, column_focus: 1 },
      },
    }],
    hook: {
      cellUpdateBefore: function () {
        if (_programmatic || !isScreenMoved()) return true;
        showToast(SCREEN_MOVED_MESSAGE, { tone: "error" });
        return false;
      },
      cellUpdated: function (r, c, oldValue, newValue) {
        markCellOp(r, c);
        if (r === 0 && Date.now() < _suppressHeaderFormatHooksUntil) {
          return;
        }
        if (_suppressProgrammaticUpdates > 0) {
          _suppressProgrammaticUpdates -= 1;
          return;
        }
        if (_suppressNextHook) {
          _suppressNextHook = false;
          return;
        }
        // 只是套格式、內容沒變就不寫主檔（慢電腦上標題列套格式會晚於上面的時間限制才觸發）
        if (cellText(oldValue) === cellText(newValue)) return;
        saveCell(r, c, oldValue, newValue);
      },
      updated: function (op) {
        noteScreenOp(op);
      },
      rangePasteBefore: function (ranges, text) {
        pasteSingleCell(ranges, text);
        return false; // Luckysheet 自己的貼上只改畫面、不會存檔
      },
      workbookCreateAfter: function () {
        _luckyMounted = true;
        _suppressNextHook = false;
        applyHeaderWrapFormat(colCount);
        bindClearCell();
        bindPasteAndUndo();
        // 上面套標題格式的通知排在這之前，等它們跑完再開始計算
        setTimeout(() => {
          _screenOps = [];
          _cellOps.clear();
        }, 0);
        // Luckysheet 固定 setTimeout 500ms 才拿掉白色 loading 遮罩；表格此時已畫好，直接移除
        document.getElementById("luckysheetloadingdata")?.remove();
        // 鍵盤左推到凍結邊界時，畫面跟著往左捲（避免 cursor 被凍結 A/B 欄壓住）
        bindFrozenBoundaryKeyboardScroll();
        // Luckysheet 沒 column/row resize hook，改用 mouseup 後 dump 整個 sheet
        // 的 columnlen / rowlen 到 localStorage（debounce 200ms）
        const stage = document.getElementById("main-preview-v2-stage");
        if (stage && !stage.dataset.layoutListenerBound) {
          stage.dataset.layoutListenerBound = "1";
          let timer = null;
          stage.addEventListener("mouseup", () => {
            if (timer) clearTimeout(timer);
            timer = setTimeout(() => {
              try {
                const ls = window.luckysheet;
                const sh = ls?.getAllSheets?.()[0];
                if (!sh || !_activeSheet) return;
                if (sh.config?.columnlen) {
                  localStorage.setItem(LS_COLLEN_PREFIX + _activeSheet, JSON.stringify(sh.config.columnlen));
                }
                if (sh.config?.rowlen) {
                  localStorage.setItem(LS_ROWLEN_PREFIX + _activeSheet, JSON.stringify(sh.config.rowlen));
                }
              } catch (_) {}
            }, 200);
          });
        }
      },
    },
  });
}

function buildLuckysheetConfig(sheet) {
  const layout = loadLayout(_activeSheet);
  const rowlen = { ...(layout.rowlen || {}), ...buildRowConfig(sheet) };
  if (!_wrapEnabled) delete rowlen[0];
  return {
    rowlen,
    columnlen: layout.columnlen || {},
  };
}

function applyHeaderWrapFormat(colCount) {
  const ls = window.luckysheet;
  const lastCol = Math.max(0, Number(colCount || 1) - 1);
  if (!ls || lastCol < 0) return;

  const tbValue = _wrapEnabled ? HEADER_WRAP_VALUE : HEADER_CLIP_VALUE;
  _suppressHeaderFormatHooksUntil = Date.now() + 1500;

  try {
    const sheet = ls.getluckysheetfile?.()[0] || ls.getAllSheets?.()[0];
    const rowData = sheet?.data?.[0] || [];
    for (let col = 0; col <= lastCol; col++) {
      const cell = rowData[col];
      if (cell && typeof cell === "object") cell.tb = tbValue;
    }

    if (ls.setRangeFormat) {
      ls.setRangeFormat("tb", tbValue, {
        range: { row: [0, 0], column: [0, lastCol] },
        order: 0,
      });
    }

    const refreshedSheet = ls.getluckysheetfile?.()[0] || sheet;
    if (refreshedSheet) {
      const refreshedRowData = refreshedSheet.data?.[0] || [];
      if (_wrapEnabled) {
        for (let col = 0; col <= lastCol; col++) {
          const cell = refreshedRowData[col];
          if (!cell || typeof cell !== "object") continue;
          cell.tb = HEADER_WRAP_VALUE;
          const richText = buildHeaderWrapRichText(cell.v ?? cell.m);
          if (richText) cell.ct = richText;
        }
      }

      const config = refreshedSheet.config || {};
      config.rowlen = { ...(config.rowlen || {}) };
      if (_wrapEnabled) {
        config.rowlen[0] = HEADER_WRAP_ROW_HEIGHT;
      } else {
        delete config.rowlen[0];
      }
      refreshedSheet.config = config;
      if (ls.jfrefreshgrid) {
        ls.jfrefreshgrid(refreshedSheet.data, [{ row: [0, 0], column: [0, lastCol] }], { cfg: config, RowlChange: true }, false);
      } else if (ls.luckysheetrefreshgrid) {
        ls.luckysheetrefreshgrid();
      }
    }
  } catch (err) {
    console.error("[main_preview_v2] apply header wrap failed", err);
  }
}

// 把一格存進主檔。undo 有值時是復原：伺服器會寫回當時的原始值，不看畫面上的文字
function saveCell(r, c, oldValue, newValue, undoEntry = null) {
  const row = r + 1;
  const col = c + 1;
  const mountId = _mountId;
  const seq = ++_editSeq;
  if (!undoEntry) _undoBlocked = false;
  const value = plainNumberText(cellText(newValue));
  // 字色只依當下值：改成 >=0 立刻變回黑字，改成 <0 立刻變紅字
  syncEditedCellFontColor(r, c, newValue);
  setSaveStatus(`R${row}C${col} 儲存中，正在重算後續結餘`, "working");
  const position = expectedPosition(row, col);
  // 改的是欄標題 / 料號本身：重新載入前不再拿它來核對
  if (row === 1) _headerTexts.delete(col);
  if (col === 1) _partTexts.delete(row);
  const done = undoEntry ? "已復原" : "已儲存";
  _pendingSaves += 1;
  apiPatch("/api/main-file/cell", {
    sheet: _activeSheet,
    row,
    col,
    value,
    ...(undoEntry ? { undo: undoEntry.undo } : {}),
    ...position,
  }).finally(() => {
    _pendingSaves -= 1;
  }).then(async json => {
    if (json?.ok) {
      const isCurrentView = mountId === _mountId;
      if (isCurrentView) rememberSavedEdit({ seq, r, c, oldValue, position, undo: json.undo || "" }, undoEntry);
      // 主檔已存檔，mtime 已變：有帶新版本就記下，沒帶就清掉讓下次切回分頁重抓
      if (isCurrentView) updateFreshnessAfterSave(json);
      else _lastFreshness = null;
      const affectedCells = Array.isArray(json.affected_cells) ? json.affected_cells : [];
      if (isCurrentView && affectedCells.length > 0 && isScreenMoved()) {
        _needsRefresh = true; // 等待期間畫面被排序，重算的結餘不知道該寫在哪一列
      } else if (isCurrentView && affectedCells.length > 0 && window.luckysheet?.setCellValue) {
        for (const cell of affectedCells) {
          // hook 會被 _suppressProgrammaticUpdates 擋掉，字色必須在這裡一起設（黑字也明確設）
          const nextValue = cell.value ?? "";
          setCellOnScreen(
            Number(cell.row || 1) - 1,
            Number(cell.col || 1) - 1,
            { v: nextValue, fc: fontColorForValue(nextValue) },
          );
        }
      }
      let scheduleRefreshMessage = "";
      if (json.schedule_refresh_required === true) {
        try {
          await refreshSchedule();
          scheduleRefreshMessage = "，排程缺料已重新計算";
        } catch (err) {
          console.error("[main_preview_v2] refresh schedule failed", err);
          scheduleRefreshMessage = "，但排程重新整理失敗";
        }
      }
      const syncReason = json.supplement_sync_reason || "";
      const batchContext = json.batch_context || null;
      const isBatchArea = Boolean(batchContext && batchContext.batch_code);
      const isNotSupplementCol = syncReason === "not_supplement_column";
      const isSupplementSynced = json.supplement_synced === true;
      const syncMessage = isSupplementSynced
        ? "，補料已同步到發料單"
        : (isBatchArea && isNotSupplementCol
          ? `，這格不是補料欄；補料請改 ${batchContext.batch_code} 的第 ${batchContext.batch_col} 欄`
          : "");
      if (isSupplementSynced) {
        setSaveStatus(`R${row}C${col} ${done}，補料已同步`, "ok", 6000);
      } else if (isBatchArea && isNotSupplementCol) {
        setSaveStatus(`R${row}C${col} ${done}，但不是補料欄`, "warn", 9000);
      } else if (affectedCells.length > 0) {
        setSaveStatus(`R${row}C${col} ${done}，已重算 ${affectedCells.length} 格`, "ok", 6000);
      } else {
        setSaveStatus(`R${row}C${col} ${done}`, "ok", 4500);
      }
      if (affectedCells.length > 0) {
        showToast(`${undoEntry ? "已復原" : "已寫入"}並重算 ${affectedCells.length} 個結餘 cell${syncMessage}${scheduleRefreshMessage}`);
      } else {
        showToast(`${undoEntry ? "已復原" : "已修改"} R${row}C${col}: ${json.old_value ?? ""} → ${json.new_value ?? value}${syncMessage}${scheduleRefreshMessage}`);
      }
    } else {
      throw new Error(json?.detail || "");
    }
  }).catch(err => {
    if (mountId === _mountId) {
      undoFailedEdit(r, c, oldValue, newValue, position);
      // 連線失敗可以再按一次復原；409 代表這格已被別人改過，不能再復原
      if (undoEntry && err.status !== 409) pushUndo(undoEntry);
    }
    if (undoEntry) {
      setSaveStatus(`R${row}C${col} 復原失敗`, "error", 9000);
      showToast(`復原失敗：${err.message}`, { tone: "error" });
    } else {
      setSaveStatus(`R${row}C${col} 儲存失敗，已還原`, "error", 9000);
      showToast(`儲存失敗：${err.message}`, { tone: "error" });
    }
  });
}

function pushUndo(entry) {
  _undoStack.push(entry);
  _undoStack.sort((a, b) => a.seq - b.seq); // 回應順序可能和修改順序不同
}

function rememberSavedEdit(edit, undoEntry) {
  if (!undoEntry) {
    pushUndo(edit);
    return;
  }
  // 欄標題 / 料號已改回原值，之後又可以拿來核對位置
  restorePositionText(edit.r, edit.c, undoEntry.position);
}

// 復原上一筆存進主檔的修改，主檔會一起改回去
function undoLastEdit() {
  const ls = window.luckysheet;
  if (_needsRefresh) {
    showToast(SCREEN_MOVED_MESSAGE, { tone: "error" });
    return;
  }
  if (_undoBlocked) {
    _undoBlocked = false;
    showToast("剛才的畫面動作無法復原；再按一次會復原上一筆存檔的修改");
    return;
  }
  if (_screenOps.length > 0) {
    _screenOps.pop();
    _ignoreScreenOp = true;
    ls.undo();
    _ignoreScreenOp = false;
    return;
  }
  if (_pendingSaves > 0) {
    showToast("上一筆還在儲存，等存好再復原");
    return;
  }
  const entry = _undoStack.pop();
  if (!entry) {
    showToast("沒有可以復原的修改");
    return;
  }
  if (!entry.undo) {
    showToast(`R${entry.r + 1}C${entry.c + 1} 原本的內容無法復原，請手動改回`, { tone: "error" });
    return;
  }
  const before = JSON.parse(JSON.stringify(sheetCell(entry.r, entry.c) ?? null));
  restoreCell(entry.r, entry.c, entry.oldValue);
  ls.setRangeShow?.({ row: [entry.r, entry.r], column: [entry.c, entry.c] });
  saveCell(entry.r, entry.c, before, entry.oldValue, entry);
}

function markCellOp(r, c) {
  const key = `${r},${c}`;
  _cellOps.set(key, (_cellOps.get(key) || 0) + 1);
}

// Luckysheet 每個可復原的動作都會通知；單格內容由 cellUpdated 存檔，其餘都只改到畫面
function noteScreenOp(op) {
  if (_ignoreScreenOp) return;
  const range = op?.type === "datachange" && op.range?.length === 1 ? op.range[0] : null;
  if (range && range.row[0] === range.row[1] && range.column[0] === range.column[1]) {
    const key = `${range.row[0]},${range.column[0]}`;
    const count = _cellOps.get(key) || 0;
    if (count > 0) {
      _cellOps.set(key, count - 1);
      if (isScreenMoved()) _needsRefresh = true; // 排序已被壓在下面，復原不回去了
      _screenOps = [];
      return;
    }
  }
  const moved = !HARMLESS_SCREEN_OPS.has(op?.type)
    && !(op?.type === "datachange" && hasSameContent(op.data, op.curdata));
  _screenOps.push(moved);
  if (moved) showToast(SCREEN_MOVED_MESSAGE, { tone: "error", duration: 6000 });
}

function hasSameContent(before, after) {
  if (!before || !after || before.length !== after.length) return false;
  return before.every((row, r) => row.length === after[r].length
    && row.every((cell, c) => cell === after[r][c] || cellText(cell) === cellText(after[r][c])));
}

function isScreenMoved() {
  return _needsRefresh || _screenOps.includes(true);
}

// 程式自己改畫面，不觸發存檔
function setCellOnScreen(r, c, cell) {
  if (_screenOps.length > 0) _undoBlocked = true; // 之後 Luckysheet 復原到的會是這格，不是使用者的動作
  _suppressProgrammaticUpdates += 1;
  _programmatic = true;
  try {
    window.luckysheet.setCellValue(r, c, cell);
  } finally {
    _programmatic = false;
  }
}

function bindPasteAndUndo() {
  const $ = window.jQuery;
  $?.("#luckysheet-icon-undo").off("click").on("click", undoLastEdit);
  // 右鍵選單的貼上讀不到剪貼簿
  $?.("#luckysheet-copy-paste, #luckysheet-cols-paste-btn").off("click").on("click", () => {
    $("#luckysheet-rightclick-menu").hide();
    document.getElementById("main-preview-v2-stage")?.focus();
    showToast("請按 Ctrl+V 貼上");
  });
  if (_undoKeyBound) return;
  _undoKeyBound = true;
  document.addEventListener("keydown", event => {
    if (event.key.toLowerCase() !== "z" || !(event.ctrlKey || event.metaKey) || event.shiftKey || event.altKey) return;
    const stage = document.getElementById("main-preview-v2-stage");
    if (!stage || stage.offsetParent === null || !_luckyMounted) return;
    // 正在打字：復原的是輸入框裡的文字
    if (parseInt(document.getElementById("luckysheet-input-box")?.style.top, 10) > 0) return;
    const field = event.target.closest?.("input, textarea, select, [contenteditable='true']");
    if (field && field.id !== "luckysheet-rich-text-editor") return;
    event.preventDefault();
    event.stopImmediatePropagation();
    undoLastEdit();
  }, true);
}

// 剪貼簿內容只有一格就回傳文字；多格回 null
function singleClipboardText(text) {
  const table = new DOMParser().parseFromString(text, "text/html").querySelector("table");
  if (table) {
    const cells = table.querySelectorAll("td, th");
    return cells.length > 1 ? null : (cells[0]?.textContent ?? "").replace(/\s+/g, " ").trim();
  }
  const plain = (window.event?.clipboardData?.getData("text/plain") || text).replace(/\r?\n$/, "");
  return /[\t\r\n]/.test(plain) ? null : plain.trim();
}

function pasteSingleCell(ranges, clipboard) {
  const range = ranges?.length === 1 ? ranges[0] : null;
  const text = clipboard ? singleClipboardText(clipboard) : "";
  if (text === null || !range || range.row[0] !== range.row[1] || range.column[0] !== range.column[1]) {
    showToast("一次只能貼上一格，請只複製一格、只選一格再貼上", { tone: "error" });
    return;
  }
  if (!clipboard) {
    showToast("剪貼簿裡沒有文字可以貼上", { tone: "error" });
    return;
  }
  if (text.startsWith("=")) {
    showToast("不能貼上公式，請貼上數字或文字", { tone: "error" });
    return;
  }
  if (text === "") {
    clearCell(range.row[0], range.column[0]);
    return;
  }
  const num = parseDisplayNumber(text);
  window.luckysheet.setCellValue(range.row[0], range.column[0], num === null
    // 標成文字，Luckysheet 才不會把 12-4 這類單號當成日期
    ? { v: text, m: text, ct: { fa: "@", t: "s" } }
    : { v: num, m: String(num), ct: { fa: "General", t: "n" } });
}

function clearCell(r, c) {
  if (cellText(sheetCell(r, c)) === "") return;
  // 長標題的換行文字存在 ct，要一起清，否則畫面還留著舊標題
  window.luckysheet.setCellValue(r, c, { v: "", m: "", ct: { fa: "General", t: "g" } });
}

// Delete、Backspace、右鍵「清除內容」都走這個選單項；Luckysheet 原本只清畫面、不觸發 cellUpdated，
// 主檔不會變。改用 setCellValue 清空，才會跟一般修改一樣存檔。
function bindClearCell() {
  window.jQuery?.("#luckysheet-delete-text").off("click").on("click", () => {
    window.jQuery("#luckysheet-rightclick-menu").hide();
    document.getElementById("main-preview-v2-stage")?.focus(); // 選單收起後方向鍵才能繼續用
    const ranges = window.luckysheet.getRange?.() || [];
    if (ranges.length === 0) return;
    const { row, column } = ranges[0];
    if (ranges.length > 1 || row[0] !== row[1] || column[0] !== column[1]) {
      showToast("一次只能清空一格，請只選一格再按 Delete", "error");
      return;
    }
    clearCell(row[0], column[0]);
  });
}

function bindFrozenBoundaryKeyboardScroll() {
  if (_keyboardScrollBound) return;
  _keyboardScrollBound = true;
  document.addEventListener("keydown", (event) => {
    if ((event.key !== "ArrowLeft" && event.keyCode !== 37) || event.ctrlKey || event.metaKey || event.altKey || event.shiftKey) return;

    // Luckysheet 的 .luckysheet-cell-input 是 floating div 不在 stage 子樹裡，
    // 因此用「stage 是否可見」+「luckysheet 已 mount」當作接管條件，不檢查 event.target 位置
    const stage = document.getElementById("main-preview-v2-stage");
    if (!stage || stage.offsetParent === null || !_luckyMounted) return;

    // 真的進入編輯模式 (cell-input contenteditable=true 且有文字) 時不接管
    const cellInput = document.getElementById("luckysheet-input-box");
    if (cellInput && cellInput.style.display !== "none" && cellInput.style.zIndex !== "" && Number(cellInput.style.zIndex) > 0) {
      const inputBoxStyle = window.getComputedStyle(cellInput);
      if (inputBoxStyle.visibility !== "hidden" && inputBoxStyle.display !== "none") {
        const editing = !!cellInput.querySelector?.(".luckysheet-cell-input[contenteditable='true']:focus");
        if (editing) return;
      }
    }

    if (moveSelectionLeftAwayFromFrozenBoundary()) {
      event.preventDefault();
      event.stopImmediatePropagation();
    }
  }, true);
}

function moveSelectionLeftAwayFromFrozenBoundary() {
  try {
    const stage = document.getElementById("main-preview-v2-stage");
    const ls = window.luckysheet;
    const sheet = ls?.getAllSheets?.()[0];
    if (!stage || !ls || !sheet || !ls.setRangeShow) return false;

    const selection = getCurrentLuckysheetSelection(ls, sheet);
    const selectedCol = getSelectionFocusColumn(selection);
    const selectedRow = getSelectionFocusRow(selection);
    if (selectedCol == null || selectedRow == null || selectedCol <= 0) return false;

    const nextCol = selectedCol - 1;
    const frozenCol = Number(sheet.frozen?.range?.column_focus ?? -1);
    const firstScrollableCol = frozenCol + 1;
    if (frozenCol < 0) return false;

    const scrollX = stage.querySelector(".luckysheet-scrollbar-x");
    const currentLeft = Number(scrollX?.scrollLeft || 0);
    if (nextCol >= firstScrollableCol) {
      const frozenWidth = getColumnLeft(sheet, firstScrollableCol);
      const nextVisibleLeft = getColumnLeft(sheet, nextCol) - currentLeft;
      if (nextVisibleLeft >= frozenWidth) return false;
    }

    ls.setRangeShow({ row: [selectedRow, selectedRow], column: [nextCol, nextCol] });
    adjustFrozenBoundaryScrollLeft(nextCol);
    return true;
  } catch (err) {
    console.error("[main_preview_v2] manual ArrowLeft failed", err);
    return false;
  }
}

function adjustFrozenBoundaryScrollLeft(focusCol = null) {
  try {
    const stage = document.getElementById("main-preview-v2-stage");
    const ls = window.luckysheet;
    const sheet = ls?.getAllSheets?.()[0];
    if (!stage || !ls || !sheet) return;

    const selection = focusCol == null ? getCurrentLuckysheetSelection(ls, sheet) : null;
    const selectedCol = focusCol == null ? getSelectionFocusColumn(selection) : Number(focusCol);
    if (selectedCol == null) return;

    const frozenCol = Number(sheet.frozen?.range?.column_focus ?? -1);
    const firstScrollableCol = frozenCol + 1;
    if (frozenCol < 0) return;

    const scrollX = stage.querySelector(".luckysheet-scrollbar-x");
    const currentLeft = Number(scrollX?.scrollLeft || 0);
    if (selectedCol < firstScrollableCol) {
      if (currentLeft > 0) setLuckysheetScrollLeft(ls, stage, 0);
      return;
    }

    const frozenWidth = getColumnLeft(sheet, firstScrollableCol);
    const selectedLeft = getColumnLeft(sheet, selectedCol);
    const visibleLeft = selectedLeft - currentLeft;
    const margin = 0;
    if (visibleLeft >= frozenWidth + margin) return;

    const targetLeft = Math.max(0, selectedLeft - frozenWidth - margin);
    setLuckysheetScrollLeft(ls, stage, targetLeft);
  } catch (_) {}
}

function getCurrentLuckysheetSelection(ls, sheet) {
  const legacySelection = ls.getluckysheet_select_save?.();
  if (Array.isArray(legacySelection) && legacySelection.length > 0) return legacySelection[legacySelection.length - 1];

  const sheetSelection = sheet?.luckysheet_select_save;
  if (Array.isArray(sheetSelection) && sheetSelection.length > 0) return sheetSelection[sheetSelection.length - 1];

  const range = ls.getRange?.();
  if (Array.isArray(range) && range.length > 0) return range[range.length - 1];
  return null;
}

function getSelectionFocusColumn(selection) {
  if (!selection) return null;
  const column = selection.column_focus ?? (Array.isArray(selection.column) ? selection.column[0] : selection.column);
  const colNumber = Number(column);
  return Number.isFinite(colNumber) ? colNumber : null;
}

function getSelectionFocusRow(selection) {
  if (!selection) return null;
  const row = selection.row_focus ?? (Array.isArray(selection.row) ? selection.row[0] : selection.row);
  const rowNumber = Number(row);
  return Number.isFinite(rowNumber) ? rowNumber : null;
}

function getColumnWidth(sheet, colIndex) {
  const customWidth = Number(sheet?.config?.columnlen?.[colIndex]);
  if (Number.isFinite(customWidth) && customWidth > 0) return customWidth;
  const defaultWidth = Number(sheet?.defaultColWidth || 73);
  return Number.isFinite(defaultWidth) && defaultWidth > 0 ? defaultWidth : 73;
}

function getColumnLeft(sheet, colIndex) {
  let left = 0;
  for (let i = 0; i < colIndex; i++) left += getColumnWidth(sheet, i);
  return left;
}

function setLuckysheetScrollLeft(ls, stage, scrollLeft) {
  const normalizedLeft = Math.max(0, Number(scrollLeft) || 0);
  if (ls?.scroll) {
    ls.scroll({ scrollWidth: normalizedLeft });
  }

  const scrollX = stage.querySelector(".luckysheet-scrollbar-x");
  if (scrollX) {
    scrollX.scrollLeft = normalizedLeft;
    scrollX.dispatchEvent(new Event("scroll", { bubbles: true }));
  }
}

function cellText(cell) {
  if (!cell || typeof cell !== "object") return String(cell ?? "");
  // 儲存格內換行的文字只放在 ct.s
  const multiLine = cell.ct?.t === "inlineStr" ? (cell.ct.s || []).map(part => part.v ?? "").join("") : "";
  return String(cell.v ?? cell.m ?? multiLine).replace(/\r\n/g, "\n");
}

// 讓後端確認這格還是同一個料號、同一欄（主檔可能剛被插欄或刪欄）。
// 用後端給的原文，不用 Luckysheet 的值：它會把日期、開頭的 0、1E5 轉成數字。
function rememberPositions(sheet) {
  _headerTexts = new Map();
  _partTexts = new Map();
  for (const row of sheet?.rows || []) {
    for (const cell of row.cells || []) {
      if (row.index === 1) _headerTexts.set(cell.col, String(cell.value ?? ""));
      if (cell.col === 1) _partTexts.set(row.index, String(cell.value ?? ""));
    }
  }
}

// 存檔失敗就把畫面還原，避免看起來像已存進主檔
function undoFailedEdit(r, c, oldValue, newValue, position) {
  restorePositionText(r, c, position);
  if (isScreenMoved()) {
    _needsRefresh = true; // 這格已不在原來的位置，不能還原到別列
    return;
  }
  if (cellText(sheetCell(r, c)) !== cellText(newValue)) return; // 之後又改過，不要蓋掉
  restoreCell(r, c, oldValue);
}

function restorePositionText(r, c, position) {
  if (r === 0 && position.expected_headers[c + 1] !== undefined) _headerTexts.set(c + 1, position.expected_headers[c + 1]);
  if (c === 0 && position.expected_part !== undefined) _partTexts.set(r + 1, position.expected_part);
}

function sheetCell(r, c) {
  return window.luckysheet?.getluckysheetfile?.()[0]?.data?.[r]?.[c];
}

// 只改畫面、不觸發存檔；格式和字色也一起換回，不留下新值的
function restoreCell(r, c, cell) {
  const value = cellText(cell);
  setCellOnScreen(r, c, {
    ...(cell && typeof cell === "object" ? cell : {}),
    v: cell?.v ?? value,
    m: cell?.m ?? value,
    ct: cell?.ct || { fa: "General", t: "g" },
    fc: cell?.fc || fontColorForValue(value),
  });
}

function expectedPosition(row, col) {
  const headers = {};
  for (const [headerCol, text] of _headerTexts) {
    if (headerCol <= col) headers[headerCol] = text;
  }
  return { expected_headers: headers, ...(_partTexts.has(row) ? { expected_part: _partTexts.get(row) } : {}) };
}

function parseDisplayNumber(value) {
  if (typeof value === "number") return Number.isFinite(value) ? value : null;
  if (typeof value !== "string") return null;
  // 只有正確的千分位（1,234）才去掉逗號；1,2 或 3,5 是文字，不能變成 12 或 35
  const trimmed = value.trim();
  const text = /^[+-]?\d{1,3}(,\d{3})+(\.\d+)?$/.test(trimmed) ? trimmed.replace(/,/g, "") : trimmed;
  if (!/^[+-]?(\d+(\.\d*)?|\.\d+)(e[+-]?\d+)?$/i.test(text)) return null;
  const num = Number(text);
  return Number.isFinite(num) ? num : null;
}

// 1,234 要存成數字 1234；其他文字原樣
function plainNumberText(text) {
  return text.includes(",") && parseDisplayNumber(text) !== null ? text.replace(/,/g, "") : text;
}

function isNonNegativeNumber(value) {
  const num = parseDisplayNumber(value);
  return num !== null && num >= 0;
}

// 紅字只看當下值 < 0；0、正數、非數字一律黑字
function fontColorForValue(value) {
  const num = parseDisplayNumber(value);
  return num !== null && num < 0 ? NEGATIVE_FONT_COLOR : NORMAL_FONT_COLOR;
}

function syncEditedCellFontColor(r, c, newValue) {
  const ls = window.luckysheet;
  if (!ls?.setCellFormat) return;
  const isObject = newValue && typeof newValue === "object";
  const current = isObject ? newValue.v ?? newValue.m ?? "" : newValue ?? "";
  const wanted = fontColorForValue(current);
  const existing = isObject ? String(newValue.fc || "").toUpperCase() : "";
  // 原本沒字色又是黑字就不用動；其餘（含舊紅字要變黑）明確設定
  if (existing === wanted || (!existing && wanted === NORMAL_FONT_COLOR)) return;
  try {
    // setCellFormat 不會觸發 cellUpdated hook，只改 fc，不動底色/粗體
    markCellOp(r, c);
    ls.setCellFormat(r, c, "fc", wanted);
  } catch (err) {
    console.error("[main_preview_v2] sync font color failed", err);
  }
}

function freshnessOf(payload) {
  const hasVersion = payload?.mtime_ns !== undefined && payload?.mtime_ns !== null;
  return {
    fileVersion: hasVersion ? `${payload.mtime_ns}:${payload.file_size ?? ""}` : "",
    loadedAt: payload?.loaded_at || "",
  };
}

function isSameMainFile(previous, payload) {
  if (!previous) return false;
  const current = freshnessOf(payload);
  // 有主檔檔案版本就只比它；舊後端沒這欄才退回比 loaded_at
  if (current.fileVersion) return current.fileVersion === previous.fileVersion;
  return current.loadedAt === previous.loadedAt;
}

function updateFreshnessAfterSave(json) {
  if (!_lastFreshness) return;
  const saved = freshnessOf({ ...json, loaded_at: _lastFreshness.loadedAt });
  _lastFreshness = saved.fileVersion ? saved : null;
}

function buildCelldata(sheet) {
  const rows = sheet?.rows || [];
  const result = [];
  for (const rowEntry of rows) {
    const rowIndex = (rowEntry?.index || 1) - 1;
    const cells = rowEntry?.cells || [];
    for (const cell of cells) {
      const colIndex = (cell?.col || 1) - 1;
      const rawValue = cell?.value;
      if (rawValue === null || rawValue === undefined || rawValue === "") continue;
      const cellValue = {
        v: rawValue,
        m: String(rawValue),
      };
      if (rowIndex === 0) {
        cellValue.tb = _wrapEnabled ? HEADER_WRAP_VALUE : HEADER_CLIP_VALUE;
      }
      // 負數紅字只改字色，不動背景/粗體等其他樣式；後端 negative 標記若與當下值不符（值 >=0）不上紅字
      if (cell?.negative && !isNonNegativeNumber(rawValue)) cellValue.fc = NEGATIVE_FONT_COLOR;
      result.push({
        r: rowIndex,
        c: colIndex,
        v: cellValue,
      });
    }
  }
  return result;
}

function buildHeaderWrapRichText(rawValue) {
  const text = String(rawValue ?? "");
  if (text.length < HEADER_DISPLAY_BREAK_MIN_LENGTH) return null;

  // Luckysheet 2.1.13 only wraps when its width estimate says text overflows.
  // Row 0 headers near that boundary can be clipped, so add a display-only
  // inlineStr hard break while keeping cell.v / cell.m as the original value.
  const breakAt = Math.ceil(text.length / 2);
  return {
    t: "inlineStr",
    s: [
      { v: `${text.slice(0, breakAt)}\n${text.slice(breakAt)}` },
    ],
  };
}

function buildRowConfig(sheet) {
  const rows = sheet?.rows || [];
  const rowlen = {};
  if (rows.length > 0 && _wrapEnabled) {
    rowlen[0] = HEADER_WRAP_ROW_HEIGHT;
  }
  return rowlen;
}

function renderSheetSelect() {
  const sel = document.getElementById("main-preview-v2-sheet-select");
  if (!sel) return;
  sel.innerHTML = "";
  for (const name of _sheetNames) {
    const opt = document.createElement("option");
    opt.value = name;
    opt.textContent = name;
    if (name === _activeSheet) opt.selected = true;
    sel.appendChild(opt);
  }
}

function renderMeta(sheet) {
  const meta = document.getElementById("main-preview-v2-meta");
  if (!meta) return;
  const rows = sheet?.row_count ?? sheet?.rows?.length ?? 0;
  const cols = sheet?.col_count ?? sheet?.columns?.length ?? 0;
  const parts = [];
  if (_workbookMeta.filename) parts.push(_workbookMeta.filename);
  parts.push(`共 ${rows} 列 × ${cols} 欄`);
  if (_workbookMeta.loaded_at) parts.push(`載入於 ${_workbookMeta.loaded_at}`);
  meta.textContent = parts.join("　");

  const titleEl = document.getElementById("main-preview-v2-title");
  if (titleEl) {
    titleEl.textContent = _workbookMeta.filename || "主檔預覽 v2";
  }
}

function renderStatus(text) {
  const stage = document.getElementById("main-preview-v2-stage");
  if (!stage) return;
  stage.innerHTML = `<div class="main-preview-v2-empty">${text || ""}</div>`;
}
