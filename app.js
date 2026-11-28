/* 지표 사전 — 화면.
 *
 * 이 파일에는 지표 이름도, «무엇을 셀지»도 없다. metrics/ 폴더의 정의서(JSON)를 읽고 그대로 계산한다.
 * 정의서를 고치면 코드를 고치지 않아도 카드가 바뀐다.
 *
 * 정의서 한 장(JSON)에 들어 있는 것
 *   name · purpose · unit · kind("base" 테이블에서 계산 | "derived" 다른 지표로 계산)
 *   show      "numerator" 면 큰 숫자로 분자(개수)를 보여 준다 — 분모가 있어도. 비율은 «분모(단위) 중 몇 %» 로 함께 적는다
 *   elements  분자 · 분모 · 기간 · 거르기 · 제외 · 최소 표본 — 빈 요소가 있으면 카드에 «정의 미완성»이 뜬다
 *   sql       numerator(와 denominator) 열을 돌려주는 SELECT. {day} 를 기준일(YYYY-MM-DD)로 바꿔 돌린다
 *   sources   어느 테이블의 어느 컬럼에서 오는지 (계보)
 *   rejected  버린 정의 — 이름 · SQL · 버린 이유. 같은 달 숫자를 나란히 보여 준다
 *   inputs · formula   derived 일 때: 다른 지표의 id 와 계산식 (예: a / b)
 *   view · view_sql    다른 정의서가 «테이블처럼» 가져다 쓰는 계산 결과(DuckDB view). view 는 이름, view_sql 은 그 view 를 만드는 SELECT
 *   uses               이 정의서의 SQL 이 읽는 다른 정의서(view)의 id 목록 — 계보에 선이 그어진다
 *   columns            table 일 때: SQL 이 돌려주는 여러 행을 표로 보여 줄 열 목록 (key · label · type[text|code|num] · decimals)
 *
 * 대시보드의 범위(고객사 · 차량)는 dashboard.json 의 scope · hide · vehicle_feedback 로 정한다:
 *   scope             고객사 · 차량 선택 상자가 걸러 낼 테이블 — owner_table(고객사와 차량을 가진 표) · company_col · company_name_col · vin_col · scoped_tables
 *                     (고르면 이 테이블들을 «고른 범위만 보이는 view» 로 바꿔서, 정의서 SQL 은 그대로 두고 그 범위의 값이 나온다)
 *   hide              {지표 id: ["all" | "company" | "vehicle", …]} — 그 범위에서는 대시보드에 숨긴다
 *   vehicle_feedback  차량을 하나 골랐을 때 한 지표(metric)의 전일 대비 방향에 따라: 내려가면 worse(표 지표 id)를, 올라가면 better(문구 · 이미지)를 보여 준다
 * 대시보드 탭은 dashboard.json 에 적힌 지표 id 로 «어디에 둘지»만 정한다(top 큰 숫자 · trend 일별 추이).
 * 숫자는 카드와 같은 계산(seriesOf)을 그대로 읽고, 대시보드에는 SQL이 없다.
 *
 * 대시보드의 일별 추이 그래프는 Plotly 로 그린다(CDN). 아직 못 받았거나 못 받으면 같은 자리에 SVG 그래프가 그대로 보인다.
 * DuckDB-WASM 이 브라우저 안에서 parquet 을 읽는다. 실행하는 SQL은 전부 «읽기 전용» 검사를 거친다.
 */
import * as duckdb from "https://cdn.jsdelivr.net/npm/@duckdb/duckdb-wasm@1.32.0/+esm";

const $ = s => document.querySelector(s);
const esc = v => String(v ?? "").replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
// 기준일(캘린더). 데이터는 2026-08-01 ~ 2026-11-30. 하루 뒤(12-01)까지 고를 수 있다:
// 그날의 직전 30일(Eco 점수의 D-30 ~ D-1)이 11월 전체를 덮는다.
const DATA_START = "2026-08-01", DATA_END = "2026-11-30", PICK_MAX = "2026-12-01";
const TREND_DAYS = 30;   // 추이 그래프는 기준일까지 최근 30일
const addDays = (d, n) => new Date(Date.parse(d + "T00:00:00Z") + n * 86400000).toISOString().slice(0, 10);
const trendDays = () => Array.from({ length: TREND_DAYS }, (_, i) => addDays(S.day, i - (TREND_DAYS - 1))).filter(d => d >= DATA_START);
const S = { db: null, conn: null, loaded: new Set(), schema: null, metrics: [], byId: {}, series: {}, day: DATA_END, company: "ALL", vin: "", companies: [], run: 0, tables: {}, views: new Set(), computed: new Set(), dash: null };

// ── 엔진 ─────────────────────────────────────────────
async function startEngine() {
  const bundle = await duckdb.selectBundle(duckdb.getJsDelivrBundles());
  const workerUrl = URL.createObjectURL(new Blob([`importScripts("${bundle.mainWorker}");`], { type: "text/javascript" }));
  const db = new duckdb.AsyncDuckDB(new duckdb.VoidLogger(), new Worker(workerUrl));
  await db.instantiate(bundle.mainModule, bundle.pthreadWorker);
  S.db = db;
  S.conn = await db.connect();
}

// 정의서가 내놓는 view(예: 일별 운전점수)를 SQL 에 나올 때 만든다. view 가 읽는 테이블도 그때 받는다.
async function ensureViews(sql) {
  for (const m of S.metrics) {
    if (!m.view || S.views.has(m.view) || !new RegExp(`\\b${m.view}\\b`, "i").test(sql)) continue;
    const safe = readOnly(m.view_sql);
    if (!safe) throw new Error(`${m.view} 의 view_sql 이 읽기 전용(SELECT · WITH 한 문장)이 아닙니다.`);
    await ensureViews(safe);
    await ensureTables(safe);
    await S.conn.query(`CREATE VIEW ${m.view} AS ${safe}`);
    S.views.add(m.view);
  }
}

const q1 = v => String(v).replaceAll("'", "''");
const scopeCfg = () => S.dash?.scope || null;

// 고객사 · 차량을 골랐으면 그 범위만 보이는 SELECT 를 돌려준다
function viewSql(t) {
  const c = scopeCfg(), plain = `SELECT * FROM '${t}.parquet'`;
  if (!c || (S.company === "ALL" && !S.vin)) return plain;
  const cond = [];
  if (S.company !== "ALL") cond.push(`${c.company_col} = '${q1(S.company)}'`);
  if (S.vin) cond.push(`${c.vin_col} = '${q1(S.vin)}'`);
  const owner = `SELECT ${c.vin_col} FROM '${c.owner_table}.parquet' WHERE ${cond.join(" AND ")}`;
  if (t === c.owner_table) return `${plain} WHERE ${cond.join(" AND ")}`;
  if ((c.scoped_tables || []).includes(t)) return `${plain} WHERE ${c.vin_col} IN (${owner})`;
  return plain;
}

async function loadTable(t) {
  if (S.loaded.has(t)) return;
  const c = scopeCfg();
  if (c && (c.scoped_tables || []).includes(t)) await loadTable(c.owner_table);   // 범위를 걸러 내려면 소유 테이블 파일이 먼저 필요하다
  if (S.loaded.has(t)) return;
  $("#engine").textContent = `테이블 «${t}» 받는 중…`;
  const buf = new Uint8Array(await (await fetch(`data/${t}.parquet`)).arrayBuffer());
  await S.db.registerFileBuffer(`${t}.parquet`, buf);
  await S.conn.query(`CREATE VIEW ${t} AS ${viewSql(t)}`);
  S.loaded.add(t);
}

async function ensureTables(sql) {
  await ensureViews(sql);
  const names = Object.keys(S.schema.tables).filter(t => new RegExp(`\\b${t}\\b`, "i").test(sql));
  for (const t of names) await loadTable(t);
}

// 이미 받은 테이블의 view 를 지금 고른 범위로 바꾼다 (정의서가 만든 view 는 이름으로 읽으므로 그대로 둔다)
async function applyScope() {
  const c = scopeCfg();
  if (!c) return;
  for (const t of [c.owner_table, ...(c.scoped_tables || [])])
    if (S.loaded.has(t)) await S.conn.query(`CREATE OR REPLACE VIEW ${t} AS ${viewSql(t)}`);
}

const FORBIDDEN = /\b(insert|update|delete|drop|create|alter|attach|detach|copy|pragma|install|load|export|import|call|set)\b/i;
function readOnly(sql) {
  const s = String(sql || "").replace(/--[^\n]*/g, "").trim().replace(/;\s*$/, "").trim();
  if (!s || s.includes(";")) return null;
  if (!/^(select|with)\b/i.test(s)) return null;
  if (FORBIDDEN.test(s.replace(/'[^']*'/g, "''"))) return null;
  return s;
}

// 정의서 SQL 안의 {day} 는 화면의 기준일(YYYY-MM-DD)로 바뀐다
function fill(sql, day) {
  return String(sql).replaceAll("{day}", day);
}

// 정의의 SQL 한 번 = 하루의 분자(와 분모)
// 기준일을 빠르게 바꿔도 질의가 한 줄로 차례대로 돌게 한다 (테이블을 받는 중에 겹치지 않도록)
let queue = Promise.resolve();
function enqueue(fn) {
  const job = queue.then(fn);
  queue = job.catch(() => {});
  return job;
}
const runDef = (sql, day) => enqueue(() => runDefNow(sql, day));
const runRows = (sql, day) => enqueue(() => runRowsNow(sql, day));
async function runRowsNow(sql, day) {
  const safe = readOnly(fill(sql, day));
  if (!safe) throw new Error("읽기(SELECT · WITH)만 실행합니다. 한 문장만, 바꾸는 명령 없이.");
  await ensureTables(safe);
  const t = await S.conn.query(safe);
  const names = t.schema.fields.map(f => f.name);
  return t.toArray().map(r => Object.fromEntries(names.map(n => [n.toLowerCase(), typeof r[n] === "bigint" ? Number(r[n]) : r[n]])));
}
async function runDefNow(sql, day) {
  const safe = readOnly(fill(sql, day));
  if (!safe) throw new Error("읽기(SELECT · WITH)만 실행합니다. 한 문장만, 바꾸는 명령 없이.");
  await ensureTables(safe);
  const t = await S.conn.query(safe);
  const names = t.schema.fields.map(f => f.name.toLowerCase());
  if (!names.includes("numerator")) throw new Error("SQL이 numerator 열을 돌려주지 않습니다.");
  const r = t.toArray()[0];
  const get = k => { const f = t.schema.fields.find(x => x.name.toLowerCase() === k); return f ? r[f.name] : null; };
  const num = get("numerator"), den = names.includes("denominator") ? get("denominator") : null;
  return { num: num == null ? null : Number(num), den: den == null ? null : Number(den) };
}

// ── 정의서 읽기 · 점검 ───────────────────────────────────
const ELEMENTS = [["numerator", "분자"], ["denominator", "분모"], ["period", "기간"], ["filter", "거르기"], ["exclusion", "제외"]];
const blank = v => v == null || String(v).trim() === "";

function problems(m) {
  if (m.loadError) return [m.loadError];
  const p = [], e = m.elements || {};
  if (blank(m.name)) p.push("지표 이름이 없다");
  if (blank(m.purpose)) p.push("무엇을 재려는지(purpose)가 없다");
  for (const [k, label] of ELEMENTS) if (blank(e[k])) p.push(`${label}가 비어 있다`);
  if (!e.min_sample || blank(e.min_sample.reason)) p.push("최소 표본과 그 이유가 비어 있다");
  if (m.kind === "derived") {
    if (!m.inputs || blank(m.formula)) p.push("계산식(inputs · formula)이 없다");
    else for (const id of Object.values(m.inputs)) if (!S.byId[id]) p.push(`가져다 쓰는 지표 «${id}»가 사전에 없다`);
  } else {
    if (blank(m.sql)) p.push("계산 SQL이 없다");
    if (!(m.sources || []).length && !(m.uses || []).length) p.push("출처(sources)가 없다");
    for (const id of m.uses || []) if (!S.byId[id]) p.push(`가져다 쓰는 지표 «${id}»가 사전에 없다`);
    if (m.kind === "table" && !(m.columns || []).length) p.push("표의 열(columns)이 없다");
  }
  const rej = m.rejected || [];
  if (!rej.length) p.push("버린 정의가 없다");
  rej.forEach((r, i) => {
    if (blank(r.name)) p.push(`버린 정의 ${i + 1}의 이름이 없다`);
    if (blank(r.reason)) p.push(`버린 정의 «${r.name || i + 1}»의 이유가 비어 있다`);
    if (m.kind !== "derived" && m.kind !== "table" && blank(r.sql)) p.push(`버린 정의 «${r.name || i + 1}»의 SQL이 없다`);
  });
  return p;
}

async function loadMetrics() {
  const names = await (await fetch("metrics/index.json")).json();
  const out = [];
  for (const n of names) {
    try {
      const j = await (await fetch(`metrics/${encodeURIComponent(n)}`)).json();
      out.push({ ...j, file: n });
    } catch (err) {
      out.push({ id: n, name: n, file: n, loadError: `정의서 파일을 읽지 못했다: ${err.message}` });
    }
  }
  S.metrics = out;
  S.byId = Object.fromEntries(out.map(m => [m.id, m]));
}

// ── 계산 ─────────────────────────────────────────────
function valueOf(m, num, den) {
  if (m.show === "numerator") return num == null ? null : num;   // 개수로 보여 주는 지표 (예: 개선 필요 차량 «대»)
  const scale = m.scale ?? (den != null ? 100 : 1);
  if (den != null) return den === 0 ? null : (num / den) * scale;
  return num == null ? null : num * scale;
}
function hidden(m, num, den) {
  const ms = m.elements?.min_sample;
  if (!ms || ms.value == null) return false;
  const basis = ms.applies_to === "numerator" ? num : (den ?? num);
  return basis != null && basis < ms.value;
}
function evalFormula(f, vars) {
  if (!/^[a-z0-9_+\-*/().\s]+$/i.test(f)) throw new Error("계산식에는 변수 · 숫자 · + − × ÷ ( )만 쓸 수 있습니다.");
  const ids = f.match(/[a-z_][a-z0-9_]*/gi) || [];
  for (const id of ids) if (!(id in vars)) throw new Error(`계산식의 «${id}»가 inputs에 없습니다.`);
  const v = Function(...Object.keys(vars), `"use strict"; return (${f});`)(...Object.values(vars));
  return Number.isFinite(v) ? v : null;
}

// 기준일까지 최근 30일 중 아직 계산 안 한 날만 계산한다 (날짜를 옮겨도 겹치는 날은 다시 계산하지 않는다).
// tok 이 S.run 과 달라지면(그 사이 기준일을 또 바꿈) 멈춘다.
async function seriesOf(id, stack = [], tok = S.run) {
  const m = S.byId[id];
  if (stack.includes(id)) throw new Error(`지표가 서로를 가져다 씁니다: ${[...stack, id].join(" → ")}`);
  const res = (S.series[id] ??= { days: {}, rej: [], error: null });
  if (m.kind === "table") return res;   // 표 지표는 기준일 하루의 표만 있다 (tableOf)
  if (res.error) return res;
  if (m.loadError || problems(m).some(p => /SQL이 없다|계산식|사전에 없다/.test(p))) {
    res.error = "정의서가 완성되지 않아 계산하지 않았습니다.";
    return res;
  }
  const days = trendDays().filter(d => !(d in res.days));
  try {
    if (m.kind === "derived") {
      const inp = {};
      for (const [k, sid] of Object.entries(m.inputs)) inp[k] = await seriesOf(sid, [...stack, id], tok);
      for (const d of days) {
        const vars = {};
        let ok = true;
        for (const [k, s] of Object.entries(inp)) { const v = s.days[d]?.value; if (v == null) ok = false; vars[k] = v; }
        res.days[d] = { value: ok ? evalFormula(m.formula, vars) : null, parts: vars };
      }
    } else {
      for (const d of days) {
        if (tok !== S.run) return res;
        const { num, den } = await runDef(m.sql, d);
        for (const r of m.rejected || []) {
          if (blank(r.sql)) continue;
          let row = res.rej.find(x => x.name === r.name);
          if (!row) res.rej.push(row = { name: r.name, days: {} });
          const rv = await runDef(r.sql, d);
          row.days[d] = valueOf(m, rv.num, rv.den);
        }
        res.days[d] = { num, den, value: hidden(m, num, den) ? null : valueOf(m, num, den), hidden: hidden(m, num, den) };
      }
    }
  } catch (err) {
    res.error = err.message;
  }
  return res;
}

// table 지표: 기준일 하루의 결과 표(여러 행). 날짜별로 한 번만 계산한다.
async function tableOf(id) {
  const m = S.byId[id], day = S.day;
  const t = (S.tables[id] ??= { rows: {}, error: null });
  if (m.loadError || problems(m).some(p => /SQL이 없다|columns/.test(p))) { t.error = "정의서가 완성되지 않아 계산하지 않았습니다."; return t; }
  if (day in t.rows) return t;
  try { t.error = null; t.rows[day] = await runRows(m.sql, day); }
  catch (err) { t.error = err.message; }
  return t;
}

// ── 화면 ─────────────────────────────────────────────
const hasDen = m => Object.values(S.series[m.id]?.days || {}).some(x => x.den != null);
const decimalsOf = m => m.decimals ?? (hasDen(m) ? 1 : 0);
const unitOf = m => m.unit ?? (hasDen(m) ? "%" : "");
function fmt(v, m) {
  if (v == null) return "—";
  const d = decimalsOf(m);
  return v.toLocaleString("ko-KR", { minimumFractionDigits: d, maximumFractionDigits: d });
}

function spark(s) {
  const days = trendDays(), vals = days.map(d => s.days[d]?.value);
  const nums = vals.filter(v => v != null);
  if (nums.length < 2) return "";
  const lo = Math.min(...nums), hi = Math.max(...nums), w = 120, h = 28;
  const x = i => (i / Math.max(vals.length - 1, 1)) * (w - 4) + 2, y = v => hi === lo ? h / 2 : h - 3 - ((v - lo) / (hi - lo)) * (h - 6);
  const pts = vals.map((v, i) => v == null ? null : `${x(i).toFixed(1)},${y(v).toFixed(1)}`).filter(Boolean).join(" ");
  const cur = vals.length - 1;
  const cv = vals[cur];
  return `<svg class="spark" viewBox="0 0 ${w} ${h}" aria-hidden="true"><polyline points="${pts}"/>${cv == null ? "" : `<circle cx="${x(cur).toFixed(1)}" cy="${y(cv).toFixed(1)}" r="2.6"/>`}</svg>`;
}

// solo=true: 대시보드용 — 채택한 정의 한 줄만, 값 범위에 맞춰 세로 눈금을 잡는다
function chart(m, s, solo = false) {
  const days = trendDays();
  const lines = [{ name: "채택한 정의", cls: "l0", vals: days.map(d => s.days[d]?.value) },
    ...(solo ? [] : s.rej.map((r, i) => ({ name: r.name, cls: `l${i + 1}`, vals: days.map(d => r.days[d]) })))];
  if (!solo && lines.length < 2) return "";
  const all = lines.flatMap(l => l.vals).filter(v => v != null);
  if (!all.length) return "";
  const pad = solo ? ((Math.max(...all) - Math.min(...all)) || Math.abs(all[0]) || 1) * 0.1 : 0;
  const hi = solo ? Math.max(...all) + pad : Math.max(...all, 0), lo = solo ? Math.min(...all) - pad : Math.min(...all, 0);
  const W = 640, H = 190, L = 56, R = 12, T = 12, B = 26;
  const x = i => L + (i / Math.max(days.length - 1, 1)) * (W - L - R), y = v => T + (1 - (v - lo) / ((hi - lo) || 1)) * (H - T - B);
  const cur = days.length - 1;
  const grid = [lo, (lo + hi) / 2, hi].map(v => `<line class="g" x1="${L}" x2="${W - R}" y1="${y(v)}" y2="${y(v)}"/><text class="t" x="${L - 6}" y="${y(v) + 4}" text-anchor="end">${esc(fmt(v, m))}</text>`).join("");
  const xs = days.map((d, i) => (days.length - 1 - i) % 7 === 0
    ? `<text class="t" x="${x(i)}" y="${H - 8}" text-anchor="middle">${+d.slice(5, 7)}/${+d.slice(8)}</text>` : "").join("");
  const paths = lines.map(l => {
    const pts = l.vals.map((v, i) => v == null ? null : `${x(i).toFixed(1)},${y(v).toFixed(1)}`).filter(Boolean).join(" ");
    const cv = l.vals[cur];
    return `<polyline class="ln ${l.cls}" points="${pts}"/>${cv == null ? "" : `<circle class="dot ${l.cls}" cx="${x(cur)}" cy="${y(cv)}" r="4"/>`}`;
  }).join("");
  const legend = solo ? "" : `<div class="legend">${lines.map(l => `<span class="lg"><i class="sw ${l.cls}"></i>${esc(l.name)}</span>`).join("")}</div>`;
  return `<svg class="chart" viewBox="0 0 ${W} ${H}" role="img" aria-label="${solo ? `${esc(m.name)} 일별 추이` : "일별 값 — 채택한 정의와 버린 정의"}">${grid}${xs}<line class="cur" x1="${x(cur)}" x2="${x(cur)}" y1="${T}" y2="${H - B}"/>${paths}</svg>${legend}`;
}

const errOf = m => m.kind === "table" ? S.tables[m.id]?.error : S.series[m.id]?.error;

function tableValueHtml(m) {
  const t = S.tables[m.id], rows = t?.rows[S.day];
  if (t?.error) return `<span class="v none">계산 못 함</span>`;
  if (!rows) return `<span class="v none">…</span>`;
  return `<span class="v">${rows.length.toLocaleString("ko-KR")}<small>${esc(m.unit || "행")}</small></span>`;
}

// table 지표의 결과 표 — 카드와 대시보드가 함께 쓴다
function tableHtml(m) {
  const t = S.tables[m.id], rows = t?.rows[S.day];
  if (t?.error) return `<div class="alert"><b>계산하지 못했습니다</b><br>${esc(t.error)}</div>`;
  if (!rows) return `<p class="small muted">계산 중…</p>`;
  const cols = m.columns || [];
  const cell = (c, v) => v == null ? "—" : c.type === "num" ? Number(v).toLocaleString("ko-KR", { minimumFractionDigits: c.decimals ?? 0, maximumFractionDigits: c.decimals ?? 0 }) : c.type === "code" ? `<code>${esc(v)}</code>` : esc(v);
  const cls = c => c.type === "num" ? ' class="n"' : "";
  return `<div class="scroll tall"><table class="cmp bytab"><thead><tr>${cols.map(c => `<th${cls(c)}>${esc(c.label)}</th>`).join("")}</tr></thead><tbody>${rows.map(r => `<tr>${cols.map(c => `<td${cls(c)}>${cell(c, r[c.key])}</td>`).join("")}</tr>`).join("")}</tbody></table></div>`;
}

// 기준일의 값 표시 — 카드와 대시보드가 함께 쓴다
function valueHtml(m, s) {
  const cur = s?.days[S.day];
  if (s?.error) return `<span class="v none">계산 못 함</span>`;
  if (cur?.hidden) return `<span class="v none">표시 안 함</span><span class="sub">분모 ${cur.den?.toLocaleString("ko-KR")} — 최소 표본 ${m.elements.min_sample.value.toLocaleString("ko-KR")} 미만</span>`;
  // 분모가 있는 지표는 «분자 ÷ 분모» 를 작게 보태 준다. 개수로 보여 주는 지표는 «분모 중 몇 %» 로 보태 준다
  const hasParts = cur?.den != null && cur?.num != null && !S.vin;
  const sub = !hasParts ? "" : m.show === "numerator"
    ? (cur.den === 0 ? "" : `<span class="sub">전체 ${cur.den.toLocaleString("ko-KR")}${esc(unitOf(m))} 중 ${(cur.num / cur.den * 100).toLocaleString("ko-KR", { minimumFractionDigits: 1, maximumFractionDigits: 1 })}%</span>`)
    : `<span class="sub">${cur.num.toLocaleString("ko-KR")} ÷ ${cur.den.toLocaleString("ko-KR")}</span>`;
  return `<span class="v">${fmt(cur?.value, m)}<small>${esc(unitOf(m))}</small></span>${sub}`;
}

function cardHtml(m) {
  const s = S.series[m.id];
  const probs = problems(m);
  const cur = s?.days[S.day];
  const value = m.kind === "table" ? tableValueHtml(m) : valueHtml(m, s);
  const pill = errOf(m) ? `<span class="pill warn">계산 오류</span>` : probs.length ? `<span class="pill warn">정의 미완성 ${probs.length}</span>` : `<span class="pill ok">정의서 완성</span>`;

  const e = m.elements || {};
  const rows = [
    ...ELEMENTS.map(([k, label]) => `<tr><th>${label}</th><td class="${blank(e[k]) ? "empty" : ""}">${blank(e[k]) ? "비어 있음" : esc(e[k])}</td></tr>`),
    `<tr><th>최소 표본</th><td class="${blank(e.min_sample?.reason) ? "empty" : ""}">${blank(e.min_sample?.reason) ? "비어 있음" : `${e.min_sample.value == null ? "없음" : `${e.min_sample.value.toLocaleString("ko-KR")} 미만이면 값을 표시하지 않는다`} — ${esc(e.min_sample.reason)}`}</td></tr>`,
    ...(m.kind === "derived" && m.formula ? [`<tr><th>계산식</th><td><code>${esc(m.formula)}</code> — ${Object.entries(m.inputs || {}).map(([k, id]) => `${esc(k)} = ${esc(S.byId[id]?.name || id)}`).join(" · ")}</td></tr>`] : [])
  ].join("");

  const mine = cur && !s.error ? (cur.hidden ? null : cur.value) : null;
  const cmpRows = [`<tr class="adopt"><td>★ 채택 — ${esc(m.name)}</td><td class="n">${fmt(mine, m)}</td><td class="n">—</td><td>${esc(m.purpose || "")}</td></tr>`]
    .concat((m.rejected || []).map(r => {
      const rs = s?.rej.find(x => x.name === r.name);
      const v = rs?.days[S.day];
      const diff = v != null && mine != null ? v - mine : null;
      return `<tr><td>${esc(r.name)}</td><td class="n">${v == null ? "—" : fmt(v, m)}</td><td class="n">${diff == null ? "—" : (diff > 0 ? "+" : "") + fmt(diff, m)}</td><td class="${blank(r.reason) ? "empty" : ""}">${blank(r.reason) ? "이유 미기재" : esc(r.reason)}</td></tr>`;
    })).join("");

  const chips = [...(m.sources || []).map(x => `<span class="chip tb">${esc(x)}</span>`),
    ...[...Object.values(m.inputs || {}), ...(m.uses || [])].map(id => `<span class="chip mt">${esc(S.byId[id]?.name || id)}</span>`)].join("") || `<span class="muted small">출처가 적혀 있지 않다</span>`;
  const used = S.metrics.filter(o => Object.values(o.inputs || {}).includes(m.id) || (o.uses || []).includes(m.id)).map(o => `<span class="chip mt">${esc(o.name)}</span>`).join("");

  const sqls = m.kind === "derived" ? "" : `<details class="sql"><summary>SQL 보기 — 모든 숫자 옆에 SQL이 있습니다</summary>
      <p class="label">채택한 정의</p><pre>${esc(m.sql || "")}</pre>
      ${(m.rejected || []).filter(r => !blank(r.sql)).map(r => `<p class="label">버린 정의 — ${esc(r.name)}</p><pre>${esc(r.sql)}</pre>`).join("")}</details>`;

  return `<details class="mcard" data-id="${esc(m.id)}">
    <summary>
      <span class="name"><b>${esc(m.name)}</b><span class="purpose">${esc(m.purpose || "")}</span></span>
      <span class="val">${value}</span>
      ${s && !s.error ? spark(s) : ""}
      ${pill}
    </summary>
    <div class="body">
      ${probs.length ? `<div class="alert"><b>정의서에 빠진 곳</b><ul>${probs.map(p => `<li>${esc(p)}</li>`).join("")}</ul></div>` : ""}
      ${errOf(m) ? `<div class="alert"><b>계산하지 못했습니다</b><br>${esc(errOf(m))}</div>` : ""}
      <h3>정의서</h3>
      <table class="def"><tbody>${rows}</tbody></table>
      ${m.kind === "table" ? `<h3>기준일 ${S.day} 결과 <span class="muted small">${S.tables[m.id]?.rows[S.day]?.length ?? ""}${S.tables[m.id]?.rows[S.day] ? "행" : ""}</span></h3>${tableHtml(m)}
      ${(m.rejected || []).length ? `<h3>버린 정의</h3><ul class="small">${m.rejected.map(r => `<li><b>${esc(r.name)}</b> — ${esc(r.reason || "이유 미기재")}</li>`).join("")}</ul>` : ""}`
      : cmpRows && !s?.error ? `<h3>정의에 따라 숫자가 달라진다 <span class="muted small">${S.day}</span></h3>
      <div class="scroll"><table class="cmp"><thead><tr><th>정의</th><th>값</th><th>채택과의 차이</th><th>이유</th></tr></thead><tbody>${cmpRows}</tbody></table></div>
      ${s ? chart(m, s) : ""}` : ""}
      <h3>계보</h3>
      <div class="chips"><span class="muted small">이 숫자는</span>${chips}<span class="muted small">에서 온다</span></div>
      ${used ? `<div class="chips"><span class="muted small">이 지표를 가져다 쓰는 지표</span>${used}</div>` : ""}
      ${m.unanswerable ? `<h3>이 지표로 답할 수 없는 것</h3><p>${esc(m.unanswerable)}</p>` : ""}
      ${m.decision ? `<p class="small muted">결정 기록 ${esc(m.decision)}</p>` : ""}
      <p class="small muted">정의서 파일: <code>metrics/${esc(m.file)}</code></p>
      ${sqls}
    </div>
  </details>`;
}

function renderCards() {
  const open = new Set([...document.querySelectorAll(".mcard[open]")].map(d => d.dataset.id));
  $("#cards").innerHTML = S.metrics.length ? S.metrics.map(cardHtml).join("")
    : `<p class="muted">metrics/ 폴더에 정의서가 없습니다. 정의서를 넣고 metrics/index.json에 파일 이름을 적으면 카드가 생깁니다.</p>`;
  document.querySelectorAll(".mcard").forEach(d => { if (open.has(d.dataset.id)) d.open = true; });
}

// ── 대시보드 ─────────────────────────────────────────────
// dashboard.json: { "top": [지표 id…], "trend": [지표 id…] } — id 만 적는다. 숫자는 카드와 같은 S.series 를 읽는다.
async function loadDashboard() {
  try {
    const j = await (await fetch("dashboard.json")).json();
    const ids = k => Array.isArray(j[k]) ? j[k].map(String) : [];
    S.dash = { top: ids("top"), trend: ids("trend"), tables: ids("tables"), hide: j.hide || {}, scope: j.scope || null, feedback: j.vehicle_feedback || null };
  } catch (err) {
    S.dash = { top: [], trend: [], tables: [], hide: {}, scope: null, feedback: null, error: `dashboard.json 을 읽지 못했습니다: ${err.message}` };
  }
}

// 전일 대비: 증감률(%)이 아니라 절대 차이를 지표 단위로 — 점 · 일은 그대로, 비율(%) 지표는 %p
function deltaHtml(m, s) {
  const cur = s?.days[S.day]?.value, prev = s?.days[addDays(S.day, -1)]?.value;
  if (s?.error || cur == null || prev == null) return `<span class="delta none">전일 대비 —</span>`;
  const u = unitOf(m) === "%" ? "%p" : unitOf(m);
  const diff = cur - prev;
  // 증감은 소수 첫째자리까지만 보여 준다(개수 지표처럼 값이 정수면 정수로). 그 자릿수에서 0 이 되는 변화는 «변동 없음»
  const dec = Math.min(decimalsOf(m), 1);
  if (Number(diff.toFixed(dec)) === 0) return `<span class="delta">전일 대비 변동 없음</span>`;
  const txt = `${diff > 0 ? "▲" : "▼"} ${Math.abs(diff).toLocaleString("ko-KR", { minimumFractionDigits: dec, maximumFractionDigits: dec })}${u} ${diff > 0 ? "증가" : "감소"}`;
  return `<span class="delta ${diff > 0 ? "up" : "down"}">전일 대비 ${txt}</span>`;
}

function dashHead(m) {
  return `<div class="dh"><b>${esc(m.name)}</b><button type="button" class="mid" data-goto="${esc(m.id)}" title="지표 카드 탭에서 정의서 보기">${esc(m.id)}</button></div>`;
}

function dashItem(id, kind) {
  const m = S.byId[id];
  if (!m) return `<div class="tile miss"><div class="dh"><b>정의서 없음</b><code>${esc(id)}</code></div><p class="small muted">dashboard.json 에 적힌 id 가 metrics/ 정의서에 없습니다.</p></div>`;
  if (!S.computed.has(id)) return `<div class="${kind}">${dashHead(m)}<p class="small muted">계산 중…</p></div>`;
  const s = S.series[id];
  const body = kind === "tile"
    ? `<div class="val">${valueHtml(m, s)}</div>${deltaHtml(m, s)}`
    : `<div class="trendtop"><span class="val">${valueHtml(m, s)}</span>${deltaHtml(m, s)}</div>${s.error ? "" : `<div class="plt" data-pid="${esc(id)}">${chart(m, s, true)}</div>`}`;
  return `<div class="${kind}">${dashHead(m)}${body}</div>`;
}

// ── Plotly (일별 추이) ───────────────────────────────
const PLOTLY_URL = "https://cdn.jsdelivr.net/npm/plotly.js-dist-min@2.35.2/plotly.min.js";
let plotlyLoading = null;
function loadPlotly() {
  if (window.Plotly) return Promise.resolve(window.Plotly);
  return (plotlyLoading ??= new Promise(res => {
    const el = document.createElement("script");
    el.src = PLOTLY_URL;
    el.onload = () => res(window.Plotly);
    el.onerror = () => res(null);                 // 못 받으면 SVG 그래프를 그대로 둔다
    document.head.appendChild(el);
  }));
}

function drawPlots() {
  if (!window.Plotly || $("#tab-dashboard").hidden) return;   // 숨은 탭에서는 폭이 0 이라 그리지 않는다 (탭을 열 때 다시 그린다)
  const days = trendDays();
  if (!days.length) return;
  const last = days.length - 1;
  document.querySelectorAll("#dashboard .plt").forEach(el => {
    const m = S.byId[el.dataset.pid], s = S.series[el.dataset.pid];
    if (!m || !s || s.error) return;
    const vals = days.map(d => s.days[d]?.value ?? null);
    if (!vals.some(v => v != null)) return;
    const dec = decimalsOf(m), u = unitOf(m);
    const nums = vals.filter(v => v != null), span = Math.max(...nums) - Math.min(...nums);
    // 왼쪽 눈금은 소수 첫째자리까지(개수 지표처럼 값이 정수면 정수). 값 범위가 좁아도 같은 숫자가 반복되지 않게
    // 눈금 간격을 «보기 좋은 값(1 · 2 · 5 × 10ⁿ)» 으로 잡고, 표시 자릿수의 한 칸(0.1 또는 1)보다 작아지지 않게 한다
    const tdec = Math.min(dec, 1), minStep = Math.pow(10, -tdec);
    const niceStep = x => { const p = Math.pow(10, Math.floor(Math.log10(x))), f = x / p; return (f < 1.5 ? 1 : f < 3 ? 2 : f < 7 ? 5 : 10) * p; };
    const tstep = span > 0 ? Math.max(niceStep(span / 4), minStep) : minStep;
    const ymin = Math.min(...nums), ymax = Math.max(...nums), ypad = span > 0 ? span * 0.08 : tstep * 0.5;
    let r0 = ymin - ypad, r1 = ymax + ypad;
    if (Math.floor(r1 / tstep) * tstep < r0 - 1e-9) {          // 보이는 범위 안에 눈금이 하나도 없으면 가까운 눈금까지 넓힌다
      r0 = Math.floor(ymin / tstep) * tstep; r1 = Math.ceil(ymax / tstep) * tstep;
      if (r1 - r0 < 1e-9) r1 = r0 + tstep;
    }
    const trace = {
      x: days, y: vals, type: "scatter", mode: "lines+markers", connectgaps: false,
      line: { color: "#4f46e5", width: 2 },
      marker: { color: "#4f46e5", size: days.map((_, i) => i === last ? 9 : 4) },
      hovertemplate: `%{x|%Y-%m-%d}<br><b>%{y:,.${dec}f}${u}</b><extra></extra>`,
    };
    const layout = {
      height: 190, margin: { l: 52, r: 14, t: 8, b: 28 },
      paper_bgcolor: "rgba(0,0,0,0)", plot_bgcolor: "rgba(0,0,0,0)",
      font: { family: 'Pretendard, "Apple SD Gothic Neo", "Malgun Gothic", system-ui, sans-serif', size: 11, color: "#6b7280" },
      xaxis: { type: "date", tickformat: "%-m/%-d", gridcolor: "#eef0f3", fixedrange: true, showline: false },
      yaxis: { tickformat: `,.${tdec}f`, tick0: 0, dtick: tstep, range: [r0, r1], gridcolor: "#e3e6eb", zeroline: false, fixedrange: true },
      shapes: [{ type: "line", xref: "x", yref: "paper", x0: days[last], x1: days[last], y0: 0, y1: 1, line: { color: "#9ca3af", width: 1, dash: "dot" } }],
      hoverlabel: { font: { size: 12 } },
    };
    el.innerHTML = "";
    window.Plotly.newPlot(el, [trace], layout, { displayModeBar: false, responsive: true });
  });
}

function dashTable(id) {
  const m = S.byId[id];
  if (!m) return `<div class="tile miss"><div class="dh"><b>정의서 없음</b><code>${esc(id)}</code></div><p class="small muted">dashboard.json 에 적힌 id 가 metrics/ 정의서에 없습니다.</p></div>`;
  return `<div class="trend">${dashHead(m)}${S.computed.has(id) ? tableHtml(m) : `<p class="small muted">계산 중…</p>`}</div>`;
}

const scopeKind = () => S.vin ? "vehicle" : S.company !== "ALL" ? "company" : "all";
const hiddenHere = id => ((S.dash?.hide || {})[id] || []).includes(scopeKind());

// 지금 보는 범위를 굵은 글씨 · 녹색 음영 칩으로: ALL 은 «전체 차량 N대 기준», 고객사는 «고객사 · 보유 차량 N대», 차량은 «고객사 · 차량 VIN»
function scopeLabel() {
  const chip = t => ` · <span class="scope-chip">${t}</span>`;
  if (S.company === "ALL") {
    const n = new Set(S.companies.flatMap(c => c.vins)).size;
    return n ? chip(`전체 차량 ${n.toLocaleString("ko-KR")}대 기준`) : "";
  }
  const co = S.companies.find(c => c.id === S.company);
  return chip(`고객사 ${esc(co?.name || S.company)}${S.vin ? ` · 차량 ${esc(S.vin)}` : ` · 보유 차량 ${co?.vins.length ?? ""}대`}`);
}

// 차량 하나를 골랐을 때: 기준 지표가 전일보다 내려갔으면 worse 표, 올라갔으면 better 문구 · 이미지
function feedbackHtml() {
  const f = S.dash?.feedback;
  if (!f || scopeKind() !== "vehicle") return "";
  const m = S.byId[f.metric], s = S.series[f.metric];
  if (!m || !S.computed.has(f.metric)) return "";
  if (s?.error) return "";
  const cur = s.days[S.day]?.value, prev = s.days[addDays(S.day, -1)]?.value;
  const nm = esc(m.name);
  if (cur == null || prev == null) return `<div class="fb note">${nm}를 전일과 비교할 수 없습니다 — 기준일이나 전일에 이 차량의 점수가 없습니다.</div>`;
  const eq = Math.abs(cur - prev) < 1e-9;   // 구간이 같아 점수가 같은 날은 계산 오차(1e-14쯤)로 ▲▼ 가 갈리지 않게 같다고 본다
  const line = `<p class="fbline">${nm} 전일 <b>${fmt(prev, m)}</b> → 기준일 <b>${fmt(cur, m)}</b>${esc(unitOf(m))} (${eq ? "" : cur > prev ? "▲ " : "▼ "}${fmt(eq ? 0 : Math.abs(cur - prev), m)})</p>`;
  if (!eq && cur < prev && f.worse) return `${line}<h3 class="dtitle">${esc(f.worse_title || "전일보다 점수가 내려갔습니다")}</h3><div class="trends">${dashTable(f.worse)}</div>`;
  if (!eq && cur > prev && f.better) return `${line}<div class="fb good">${f.better.image ? `<img src="${esc(f.better.image)}" alt="${esc(f.better.alt || "")}">` : ""}<p class="msg">${esc(f.better.message || "")}</p></div>`;
  return `${line}<div class="fb note">전일과 점수가 같습니다.</div>`;
}

function renderDashboard() {
  const d = S.dash;
  if (!d) return;
  const top = d.top.filter(id => !hiddenHere(id)), trend = d.trend.filter(id => !hiddenHere(id)), tables = d.tables.filter(id => !hiddenHere(id));
  const none = !top.length && !trend.length && !tables.length && !d.feedback;
  $("#dashboard").innerHTML = `${d.error ? `<div class="alert"><b>${esc(d.error)}</b></div>` : ""}
    <p class="small muted dnote">기준일 <b>${esc(S.day)}</b>${scopeLabel()} · 지표 아래 id 는 정의서 이름이며, 누르면 지표 카드에서 정의를 볼 수 있습니다.</p>
    ${none && !d.error ? `<p class="muted">dashboard.json 에 지표 id 가 없습니다.</p>` : ""}
    ${top.length ? `<div class="tiles">${top.map(id => dashItem(id, "tile")).join("")}</div>` : ""}
    ${trend.length ? `<h3 class="dtitle">일별 추이 (최근 30일)</h3><div class="trends">${trend.map(id => dashItem(id, "trend")).join("")}</div>` : ""}
    ${tables.length ? `<h3 class="dtitle">기준일 표</h3><div class="trends">${tables.map(dashTable).join("")}</div>` : ""}
    ${feedbackHtml()}`;
  drawPlots();
}

$("#dashboard").addEventListener("click", e => {
  const b = e.target.closest("[data-goto]");
  if (!b) return;
  showTab("cards");
  const card = document.querySelector(`.mcard[data-id="${CSS.escape(b.dataset.goto)}"]`);
  if (card) { card.open = true; card.scrollIntoView({ block: "start" }); }
});

// ── 계보 ─────────────────────────────────────────────
function renderLineage() {
  const dep = m => m.kind === "derived" || (m.uses || []).length > 0;   // 다른 정의서를 가져다 쓰는 정의서
  // 열은 «표에서 몇 단계 떨어졌나»로 정한다: 표만 읽으면 1단, 1단 정의서를 가져다 쓰면 2단, … (정의서 → 정의서 선은 항상 오른쪽으로 간다)
  const depsOf = m => [...Object.values(m.inputs || {}), ...(m.uses || [])].filter(id => S.byId[id]);
  const level = {};
  const lv = (m, seen = new Set()) => {
    if (level[m.id] != null) return level[m.id];
    if (seen.has(m.id)) return 0;                                       // 서로 가져다 쓰는 순환이 있어도 멈추게
    seen.add(m.id);
    return (level[m.id] = depsOf(m).length ? 1 + Math.max(...depsOf(m).map(id => lv(S.byId[id], seen))) : 0);
  };
  S.metrics.forEach(m => lv(m));
  const nLv = Math.max(0, ...Object.values(level)) + 1;
  const levels = Array.from({ length: nLv }, (_, k) => S.metrics.filter(m => level[m.id] === k));
  const cols = {};
  for (const m of S.metrics.filter(m => m.kind !== "derived")) for (const src of m.sources || []) { const [t, c] = src.split("."); (cols[t] ??= new Set()).add(c || ""); }
  const tables = Object.keys(cols).sort();
  const W = 230, H = 46, GX = 90, GY = 16;
  const nCol = nLv + 1;   // 표 열 + 단계마다 한 열
  const pos = {};
  tables.forEach((t, i) => pos["t:" + t] = { x: 0, y: i * (H + GY) });
  levels.forEach((ms, k) => ms.forEach((m, i) => pos["m:" + m.id] = { x: (k + 1) * (W + GX), y: i * (H + GY) }));
  const rows = Math.max(tables.length, ...levels.map(l => l.length), 1);
  const width = nCol * W + (nCol - 1) * GX + 4, height = rows * (H + GY);
  // 한 열 넘게 건너뛰는 선(표를 바로 읽는 2단 이상 정의서)은 점선으로 그려, 사이에 있는 정의서 뒤를 지나도 «그 정의서에서 온다»로 읽히지 않게 한다
  const edge = (a, b) => { const x1 = a.x + W, y1 = a.y + H / 2, x2 = b.x, y2 = b.y + H / 2, c = (x2 - x1) / 2;
    return `<path class="${x2 - x1 > GX + 1 ? "edge far" : "edge"}" d="M${x1},${y1} C${x1 + c},${y1} ${x2 - c},${y2} ${x2},${y2}"/>`; };
  let edges = "";
  for (const m of S.metrics) for (const t of new Set((m.sources || []).map(s => s.split(".")[0]))) if (pos["t:" + t] && pos["m:" + m.id]) edges += edge(pos["t:" + t], pos["m:" + m.id]);
  for (const m of S.metrics) for (const id of depsOf(m)) if (pos["m:" + id]) edges += edge(pos["m:" + id], pos["m:" + m.id]);
  const node = (p, cls, title, sub) => `<g class="nd ${cls}" transform="translate(${p.x},${p.y})"><rect width="${W}" height="${H}" rx="8"/><text x="12" y="20" class="n1">${esc(title)}</text><text x="12" y="37" class="n2">${esc(sub)}</text></g>`;
  const nodes = tables.map(t => node(pos["t:" + t], "tb", t, (j => j.length > 34 ? j.slice(0, 33) + "…" : j)([...cols[t]].filter(Boolean).join(" · "))))
    .concat(S.metrics.filter(m => !dep(m)).map(m => node(pos["m:" + m.id], "mt", m.name, `정의서 ${problems(m).length ? "미완성" : "완성"}`)))
    .concat(S.metrics.filter(dep).map(m => node(pos["m:" + m.id], "dv", m.name, (j => j.length > 30 ? j.slice(0, 29) + "…" : j)(m.formula || (m.uses || []).map(id => S.byId[id]?.name || id).join(" · ")))));
  $("#lineage").innerHTML = `<div class="scroll"><svg class="lin" viewBox="0 0 ${width} ${height}" width="${width}" height="${height}" role="img" aria-label="테이블에서 지표로 가는 계보">${edges}${nodes.join("")}</svg></div>`;
}

// ── 시작 ─────────────────────────────────────────────
function showTab(name) {
  document.querySelectorAll(".tabs button").forEach(x => x.setAttribute("aria-selected", String(x.dataset.tab === name)));
  for (const t of ["dashboard", "cards", "lineage"]) $(`#tab-${t}`).hidden = t !== name;
  if (name === "dashboard") requestAnimationFrame(drawPlots);
}
document.querySelectorAll(".tabs button").forEach(b => b.addEventListener("click", () => showTab(b.dataset.tab)));
const dayEl = $("#day");
dayEl.min = DATA_START; dayEl.max = PICK_MAX; dayEl.value = S.day;
function setDay(d) {
  if (!d || d < DATA_START || d > PICK_MAX) { dayEl.value = S.day; return; }   // 범위 밖·빈 값은 되돌린다
  dayEl.value = S.day = d;
  $("#day-prev").disabled = d <= DATA_START;
  $("#day-next").disabled = d >= PICK_MAX;
  if (S.conn) computeAll(); else { renderCards(); renderDashboard(); }
}
dayEl.addEventListener("change", e => setDay(e.target.value));
$("#day-prev").addEventListener("click", () => setDay(addDays(S.day, -1)));
$("#day-next").addEventListener("click", () => setDay(addDays(S.day, 1)));
$("#day-next").disabled = S.day >= PICK_MAX;

// ── 고객사 · 차량 선택 ──────────────────────────────────
function fillCompanies() {
  const box = $("#scope");
  if (!scopeCfg() || !S.companies.length) { box.hidden = true; return; }
  box.hidden = false;
  $("#company").innerHTML = `<option value="ALL">ALL</option>` + S.companies.map(c => `<option value="${esc(c.id)}">${esc(c.name)} (${c.vins.length}대)</option>`).join("");
  $("#company").value = S.company;
}
function fillVins() {
  const co = S.companies.find(c => c.id === S.company);
  $("#vin-wrap").hidden = !co;
  if (!co) { $("#vin").innerHTML = ""; return; }
  $("#vin").innerHTML = `<option value="">고객사 전체 (${co.vins.length}대)</option>` + co.vins.map(v => `<option value="${esc(v)}">${esc(v)}</option>`).join("");
  $("#vin").value = S.vin;
}
async function loadScopeLists() {
  const c = scopeCfg();
  if (!c) return;
  await loadTable(c.owner_table);
  const t = await enqueue(() => S.conn.query(`SELECT ${c.company_col} AS cid, ${c.company_name_col} AS cname, ${c.vin_col} AS vin FROM '${c.owner_table}.parquet' ORDER BY 1, 3`));
  const by = new Map();
  for (const r of t.toArray()) { if (!by.has(r.cid)) by.set(r.cid, { id: r.cid, name: r.cname, vins: [] }); by.get(r.cid).vins.push(r.vin); }
  S.companies = [...by.values()];
  fillCompanies();
}
// 범위가 바뀌면 이전 계산은 버리고(다른 범위의 값이다) view 를 바꾼 뒤 다시 계산한다
async function changeScope() {
  S.series = {}; S.tables = {}; S.computed = new Set(); S.run++;
  renderCards(); renderDashboard();
  if (S.conn) { await enqueue(applyScope); computeAll(); }
}
$("#company").addEventListener("change", e => { S.company = e.target.value; S.vin = ""; fillVins(); changeScope(); });
$("#vin").addEventListener("change", e => { S.vin = e.target.value; changeScope(); });

// 모든 지표를 기준일 기준으로 (다시) 계산한다. 기준일을 또 바꾸면 이전 계산은 멈춘다.
async function computeAll() {
  const tok = ++S.run;
  S.computed = new Set();
  renderCards(); renderDashboard();
  let done = 0;
  for (const m of S.metrics) {
    $("#engine").textContent = `계산 중 — ${m.name} (${++done}/${S.metrics.length})`;
    if (m.kind === "table") await tableOf(m.id); else await seriesOf(m.id, [], tok);
    if (tok !== S.run) return;
    S.computed.add(m.id);
    renderCards();
    renderDashboard();
  }
  if (tok !== S.run) return;
  renderLineage();
  $("#engine").textContent = `준비됨 · 지표 ${S.metrics.length}개 · 불러온 테이블 ${S.loaded.size}개`;
  $("#engine").classList.add("ready");
  document.body.dataset.ready = "1";
}

loadPlotly().then(P => { if (P) drawPlots(); });

(async () => {
  try {
    S.schema = await (await fetch("schema.json")).json();
    await loadMetrics();
    await loadDashboard();
    renderCards();
    renderDashboard();
    $("#engine").textContent = "데이터 엔진 준비 중…";
    await startEngine();
    await loadScopeLists();
    await computeAll();
  } catch (err) {
    $("#engine").textContent = `시작하지 못했습니다: ${err.message}`;
    document.body.dataset.ready = "error";
  }
})();
