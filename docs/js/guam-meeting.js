/* 괌 주간회의자료 — 공용 계산·PPT·엑셀 (guam-golf-weekly.html · guam-golf.html)
 * 회의 묶음: 회원(16)·홈페이지(21)·여행사(22)·일본(39), 괌 = 네 묶음 합(현지·군인·기타 제외), TOTAL = 괌(하이퐁 없음).
 * FCST = 메인 탭 규칙: 잎 = 저장값 ?? 온북 × (1 + (배수−1) × 반영률), 위 = 잎 합, 마감월 = 실적.
 * 금액은 모두 USD — 원화(백만원) = USD × 1,480 ÷ 1,000,000. */
(function (root) {
  'use strict';
  const RATE = 1480, MIN_LY = 20;
  const CATS = [[16, '회원'], [21, '홈페이지'], [22, '여행사'], [39, '일본']];
  const COURSES = ['망길라오', '탈로포포'];
  const CAT_ROWS = [16, 21, 22, 40, 47, 58, 61];
  const ymAdd = (ym, k) => { let [y, m] = ym.split('-').map(Number); m += k; while (m > 12) { m -= 12; y++; } while (m < 1) { m += 12; y--; } return `${y}-${String(m).padStart(2, '0')}`; };
  const sumN = a => { let s = 0, any = false; for (const v of a) if (v != null) { s += v; any = true; } return any ? s : null; };

  function buildTree(rowsMeta) {
    const META = {}, LEAVES = {}, CAT_OF = {};
    for (const m of rowsMeta) META[m.row] = m;
    for (const m of rowsMeta) { let a = m.row; while (a && !CAT_ROWS.includes(a)) a = META[a] && META[a].parent; CAT_OF[m.row] = a || null; }
    const isLeaf = m => m.leaf && !m.dup && !m.merged && ![13, 14].includes(m.row) && CAT_OF[m.row];
    for (const m of rowsMeta) { if (!isLeaf(m)) continue; let a = m.row; while (a) { (LEAVES[a] = LEAVES[a] || []).push(m.row); a = META[a] && META[a].parent; } }
    return { META, LEAVES, CAT_OF };
  }

  // 날짜 인덱스 목록(내림차순): day = 기준일부터 매일, week = 기준일 이하 가장 가까운 그 요일부터 7일 간격
  function dateList(dates, baseIdx, mode, weekday, count) {
    const out = [];
    if (mode === 'week') {
      let k = baseIdx;
      while (k >= 0 && new Date(dates[k] + 'T00:00:00Z').getUTCDay() !== weekday) k--;
      for (; k >= 0 && out.length < count; k -= 7) out.push(k);
    } else {
      for (let k = baseIdx; k >= 0 && out.length < count; k--) out.push(k);
    }
    return out;
  }

  function logIndex(log) {
    const by = {};
    for (const e of (log || [])) { if (!e || !e.key) continue; (by[e.key] = by[e.key] || []).push({ at: e.at, value: e.value == null || e.value === '' ? null : Number(e.value) }); }
    for (const k in by) by[k].sort((a, b) => new Date(a.at) - new Date(b.at));
    return by;
  }
  // 그 시점 저장값(변경 기록 → 없으면 지금 저장값이 그 전에 저장됐으면 그 값). 지운 값(null) = 추천으로
  function savedAt(LOGBY, SAVED, key, t) {
    const es = LOGBY[key];
    if (es && es.length) { let v; for (const e of es) { if (new Date(e.at) <= t) v = e.value; else break; } return v == null ? undefined : v; }
    const s = SAVED[key];
    if (s && s.updated_at && new Date(s.updated_at) <= t) return Number(s.value);
    return undefined;
  }

  function indexRows(rows) { const I = {}; for (const x of rows) I[`${x.month}|${x.course}|${x.row}`] = x; return I; }
  const idxOf = O => O._I || Object.defineProperty(O, '_I', { value: indexRows(O.rows), enumerable: false })._I;
  // 줄 열쇠(rk) → [골프장들, 묶음 행들] — '괌|계' · '괌|16' · '망길라오|계' · '탈로포포|39' · 'TOTAL|계'(= 괌)
  function rkParts(rk) {
    const [c, k] = rk.split('|');
    return [c === '괌' || c === 'TOTAL' ? COURSES : [c], k === '계' ? CATS.map(x => x[0]) : [Number(k)]];
  }

  // 기준일 i 의 접근자 — 날짜별 자료(W) + 서버 저장값(그 시점). 기준일 달보다 앞 달 = 마감(실적)
  function accFromDaily({ D, W, LOGBY, SAVED, tree, i, now }) {
    const WI = idxOf(W), DI = idxOf(D);
    const day = W.dates[i], dym = day.slice(0, 7);
    const t = i === W.dates.length - 1 ? (now || new Date()) : new Date(`${day}T23:59:59+09:00`);
    const ty = (ym, c, r) => { const x = WI[`${ym}|${c}|${r}`]; return x && x.ty[i] ? x.ty[i] : null; };
    const mult = (ym, c, cr) => { const x = WI[`${ym}|${c}|${cr}`]; if (!x || !x.ly || !x.lyFinal) return null; const lo = x.ly[i]; return lo && lo[0] >= MIN_LY && lo[1] > 0 ? x.lyFinal[1] / lo[1] : null; };
    const L = LOGBY || {}, S = SAVED || {};
    function leafFc(ym, c, leaf) {
      const sv = savedAt(L, S, `${ym}|${c}|${leaf}`, t);
      if (sv != null) return sv;
      const o = ty(ym, c, leaf); if (!o) return null;
      const cr = tree.CAT_OF[leaf], mu = mult(ym, c, cr) || mult(ym, c, 12) || 1;
      const rv = savedAt(L, S, `${ym}|${c}|${900 + cr}`, t), rt = rv == null ? 1 : rv / 100;
      return o[1] * (1 + (mu - 1) * rt);
    }
    const act = (ym, c, r) => (DI[`${ym}|${c}|${r}`] || {}).actRev ?? null;
    return {
      day, t,
      otb: (ym, c, r) => ym < dym ? act(ym, c, r) : (ty(ym, c, r) ? ty(ym, c, r)[1] : null),
      lyOtb: (ym, c, r) => { const x = WI[`${ym}|${c}|${r}`]; return x && x.ly && x.ly[i] ? x.ly[i][1] : null; },
      fc: (ym, c, r) => ym < dym ? act(ym, c, r) : sumN((tree.LEAVES[r] || []).map(l => leafFc(ym, c, l))),
      // 날짜 k 하루 끝 온북(표 ③ 날짜별 OTB) — 그 날짜에 계산하지 않은 달은 null
      otbAt: (ym, c, r, k) => { const x = WI[`${ym}|${c}|${r}`]; return x && x.ty[k] ? x.ty[k][1] : null; },
    };
  }
  // 메인 탭: 최신 날짜, FCST 는 화면의 fcOne(초안 포함) — 마감월은 실적
  function accFromMain({ D, fcOne }) {
    const DI = idxOf(D), dym = D.asOf.slice(0, 7);
    const act = (ym, c, r) => (DI[`${ym}|${c}|${r}`] || {}).actRev ?? null;
    return { day: D.asOf, otb: act, lyOtb: (ym, c, r) => (DI[`${ym}|${c}|${r}`] || {}).lyOtbRev ?? null,
             fc: (ym, c, r) => ym < dym ? act(ym, c, r) : fcOne(ym, c, r) };
  }

  // 목표: 일본(39) 목표가 없고 아웃바운드(12) 목표가 있으면 12 − 15 (27년 사업계획 달). 0 = 목표 없음(예: 탈로포포 27년)
  function budget(D, ym, c, r) {
    const cell = (a, b, x) => idxOf(D)[`${a}|${b}|${x}`] || {};
    let b = cell(ym, c, r).budgetRev;
    if (r === 39 && !b) { const o = cell(ym, c, 12).budgetRev, k = cell(ym, c, 15).budgetRev; if (o) b = Math.max(0, o - (k || 0)); }
    return b ? b : null;
  }
  // 한 달 블록 {목표, FCST, OTB, 전년(마감), 전년 동기간}
  function blockOf(D, acc, ym, rk) {
    const [cs, cats] = rkParts(rk), DI = idxOf(D);
    const pick = f => sumN(cs.flatMap(c => cats.map(r => f(ym, c, r))));
    return { bud: pick((a, c, r) => budget(D, a, c, r)), fc: pick(acc.fc), otb: pick(acc.otb),
             ly: pick((a, c, r) => (DI[`${a}|${c}|${r}`] || {}).lyRev ?? null), lyOtb: pick(acc.lyOtb) };
  }

  function model({ D, T, acc, viewYm, asOfLabel }) {
    const DI = idxOf(D);
    const m1 = viewYm, m2 = ymAdd(viewYm, 1), y = Number(m1.slice(0, 4)), mm = Number(m1.slice(5));
    const ytdMonths = Array.from({ length: mm }, (_, k) => `${y}-${String(k + 1).padStart(2, '0')}`);
    // 누계(기준 달 연도 1월~기준 달): FCST = 마감월 실적 + 그 뒤 달 FCST · OTB = 마감월 실적 + 그 뒤 달 OTB(접근자가 마감월은 실적을 줌)
    function ytd(rk) {
      const [cs, cats] = rkParts(rk);
      const over = f => sumN(ytdMonths.flatMap(a => cs.flatMap(c => cats.map(r => f(a, c, r)))));
      const fixed = key => { const F = T && T[key]; if (!F) return null; const s = sumN(cs.flatMap(c => cats.map(r => (F[c] || {})[String(r)] ?? null))); return s == null ? null : s / RATE; };
      let b = null, ly = over((a, c, r) => (DI[`${a}|${c}|${r}`] || {}).lyRev ?? null);
      if (y === 2026) {      // 26년 1~8월 월 목표가 없어 연간 목표(고정값, 원)를 씀 — 12월 누계일 때만
        if (mm === 12) {
          b = fixed('2026');
          const f = fixed('ly2026');   // 25년 실적: 회의 묶음 기준 고정값(예약 이력 재분류는 묶음 나누는 기준이 달라 — 예: 홈페이지)
          if (f != null) ly = f;
        }
      } else b = over((a, c, r) => budget(D, a, c, r));
      const cur = blockOf(D, acc, m1, rk), fcs = over(acc.fc), otbs = over(acc.otb);
      return { bud: b, fc: cur.fc == null ? null : fcs, otb: cur.otb == null ? null : otbs, ly };
    }
    const rows = [], v = {};
    const add = (key, course, cat, name) => {
      const rk = `${course || '괌'}|${cat || '계'}`;
      rows.push({ key, course, cat, name, rk });
      v[rk] = { m1: blockOf(D, acc, m1, rk), m2: blockOf(D, acc, m2, rk), ytd: ytd(rk) };
    };
    add('괌', null, null, '괌');
    for (const [r, nm] of CATS) add('괌', null, r, nm);
    for (const c of COURSES) { add(c, c, null, c); for (const [r, nm] of CATS) add(c, c, r, nm); }
    v['TOTAL|계'] = v['괌|계'];
    return { m1, m2, asOf: asOfLabel, label: { m1: `${mm}월`, m2: `${Number(m2.slice(5))}월`, ytd: `${mm}월 누계 예상 실적`, ytdShort: `${mm}월 누계` }, rows, v };
  }

  // 날짜별 OTB(표 ③·엑셀 상세·OB 시트) — 전월·당월·익월·익익월 × 고른 날짜(내림차순 인덱스)
  function snaps({ D, W, acc, md, idx }) {
    const months = [-1, 0, 1, 2].map(k => ymAdd(md.m1, k));
    return {
      dates: idx.map(k => W.dates[k]), idx, months,
      otb: (ym, rk, k) => { const [cs, cats] = rkParts(rk); return sumN(cs.flatMap(c => cats.map(r => acc.otbAt(ym, c, r, k)))); },
      lyOtb: (ym, rk) => blockOf(D, acc, ym, rk).lyOtb,
      block: (ym, rk) => { const b = blockOf(D, acc, ym, rk); return { bud: b.bud, fc: b.fc, ly: b.ly, otb: b.otb, lyOtb: b.lyOtb }; },
    };
  }

  // [목표, FCST, OTB, 증감(FCST−목표), 달성률(FCST/목표), 전년, 증감(FCST−전년), 증감률]
  function cols8(b) {
    const d = (a, c) => a == null || c == null ? null : a - c;
    return [b.bud, b.fc, b.otb, d(b.fc, b.bud), b.bud ? (b.fc == null ? null : b.fc / b.bud) : null, b.ly, d(b.fc, b.ly), b.ly ? (b.fc == null ? null : (b.fc - b.ly) / Math.abs(b.ly)) : null];
  }

  // ── PPT (회의 PPT 「3. 해외 실적 현황」 양식, 숫자만 지운 것) ─────────────────────────
  // 백만원 정수(천 단위 쉼표, 음수 '-') · 비율 정수 % · 값 없으면 '-' — 회의 PPT 와 같은 모양
  const toMil = v => v == null ? null : v * RATE / 1e6;
  function fmtInt(v) { if (v == null || !isFinite(v)) return '-'; const r = Math.round(v); return (r === 0 ? 0 : r).toLocaleString('en-US'); }
  function fmtPct(p) { if (p == null || !isFinite(p)) return '-'; const r = Math.round(p * 100); return (r === 0 ? 0 : r) + '%'; }
  function cellTexts(b) { const c = cols8(b); return [0, 1, 2, 3].map(k => fmtInt(toMil(c[k]))).concat([fmtPct(c[4]), fmtInt(toMil(c[5])), fmtInt(toMil(c[6])), fmtPct(c[7])]); }
  // 숫자 칸 글자 크기: 양식 그대로 8pt, 칸(27pt − 오른쪽 여백)을 넘으면 칸마다 줄임 — 대명체 글자 폭(1/1000 em)
  const PPT_ADV = { '0': 572, '1': 572, '2': 572, '3': 572, '4': 572, '5': 572, '6': 572, '7': 572, '8': 582, '9': 572, ',': 256, '.': 256, '-': 392, '+': 500, '%': 828 };
  function pptSz(t) { for (const sz of [8, 7.5, 7, 6.5, 6, 5.5]) { let w = 0; for (const ch of t) w += PPT_ADV[ch] || 600; if (w * sz / 1000 <= 24) return Math.round(sz * 100); } return 500; }
  // 표에 넣을 내용: {t: 0 = 아래 큰 표(22행×29열), 1 = 위 요약 표(7행×25열), r, c, text, sz} — 하이퐁 줄은 건드리지 않음(빈칸)
  function pptEdits(md) {
    const out = [];
    const put = (t, r, c0s, rk) => { const b = md.v[rk]; [b.m1, b.m2, b.ytd].forEach((blk, bi) => cellTexts(blk).forEach((tx, k) => out.push({ t, r, c: c0s[bi] + k, text: tx, sz: pptSz(tx), right: true }))); };
    const big = [5, 13, 21], small = [1, 9, 17];
    put(0, 2, big, 'TOTAL|계'); put(0, 3, big, '괌|계');
    CATS.forEach(([r], k) => put(0, 4 + k, big, `괌|${r}`));
    put(0, 8, big, '망길라오|계'); CATS.forEach(([r], k) => put(0, 9 + k, big, `망길라오|${r}`));
    put(0, 13, big, '탈로포포|계'); CATS.forEach(([r], k) => put(0, 14 + k, big, `탈로포포|${r}`));
    put(1, 2, small, 'TOTAL|계'); put(1, 3, small, '괌|계'); put(1, 4, small, '망길라오|계'); put(1, 5, small, '탈로포포|계');
    [[0, big, md.label.ytd], [1, small, md.label.ytdShort]].forEach(([t, cs, y]) => [md.label.m1, md.label.m2, y].forEach((tx, k) => out.push({ t, r: 0, c: cs[k], text: tx, header: true })));
    return out;
  }
  const xe = s => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  // 표 칸 하나의 글자만 바꿈 — 글꼴·선·여백은 양식 그대로(빈 칸은 문단 끝 서식을 글자 서식으로 씀)
  function setTc(tc, text, sz, right) {
    return tc.replace(/<a:p>([\s\S]*?)<\/a:p>/, (all, inner) => {
      let pPr = (inner.match(/<a:pPr\b[^>]*\/>|<a:pPr\b[^>]*>[\s\S]*?<\/a:pPr>/) || [''])[0];
      if (right) pPr = !pPr ? '<a:pPr algn="r"/>' : /\salgn="/.test(pPr) ? pPr.replace(/\salgn="\w+"/, ' algn="r"') : pPr.replace('<a:pPr', '<a:pPr algn="r"');
      const end = (inner.match(/<a:endParaRPr\b[^>]*\/>|<a:endParaRPr\b[^>]*>[\s\S]*?<\/a:endParaRPr>/) || [''])[0];
      let rPr = (inner.match(/<a:rPr\b[^>]*\/>|<a:rPr\b[^>]*>[\s\S]*?<\/a:rPr>/) || [''])[0];
      if (!rPr) rPr = end ? end.replace(/^<a:endParaRPr/, '<a:rPr').replace(/<\/a:endParaRPr>$/, '</a:rPr>') : '<a:rPr lang="ko-KR"/>';
      const fix = x => !sz || !x ? x : /\ssz="\d+"/.test(x) ? x.replace(/\ssz="\d+"/, ` sz="${sz}"`) : x.replace(/^<a:(rPr|endParaRPr)/, `<a:$1 sz="${sz}"`);
      rPr = fix(rPr.replace(/\s(dirty|err)="\d"/g, ''));
      return `<a:p>${pPr}${text === '' ? '' : `<a:r>${rPr}<a:t>${xe(text)}</a:t></a:r>`}${fix(end)}</a:p>`;
    });
  }
  // 슬라이드 XML 의 표 두 개를 채움 — 표는 줄 수로 구분(22줄 = 큰 표, 7줄 = 요약 표)
  function fillPptXml(xml, edits) {
    const by = [new Map(), new Map()];
    for (const e of edits) by[e.t].set(e.r + '|' + e.c, e);
    return xml.replace(/<a:tbl>[\s\S]*?<\/a:tbl>/g, tbl => {
      const n = (tbl.match(/<a:tr\b/g) || []).length, ti = n === 22 ? 0 : n === 7 ? 1 : -1;
      if (ti < 0) return tbl;
      let ri = -1;
      tbl = tbl.replace(/<a:tr\b[^>]*>[\s\S]*?<\/a:tr>/g, tr => {
        ri++; let ci = -1;
        return tr.replace(/<a:tc\b[^>]*>[\s\S]*?<\/a:tc>/g, tc => { ci++; const e = by[ti].get(ri + '|' + ci); return e ? setTc(tc, e.text, e.header ? null : e.sz, !!e.right) : tc; });
      });
      return tbl.replace(/틸로포포/g, '탈로포포');
    });
  }
  // 양식(pptx 바이트) + model → 채운 pptx (type: 'blob' | 'arraybuffer' | 'nodebuffer')
  async function makePpt(JSZip, buf, md, type) {
    const zip = await JSZip.loadAsync(buf);
    const edits = pptEdits(md);
    let done = 0;
    for (const p of Object.keys(zip.files).filter(n => /^ppt\/slides\/slide\d+\.xml$/.test(n))) {
      const xml = await zip.file(p).async('string');
      if (!xml.includes('<a:tbl>')) continue;
      zip.file(p, fillPptXml(xml, edits)); done++;
    }
    if (!done) throw new Error('PPT 양식에서 표를 찾지 못했어요');
    return zip.generateAsync({ type: type || 'blob', mimeType: 'application/vnd.openxmlformats-officedocument.presentationml.presentation', compression: 'DEFLATE' });
  }

  // ── 엑셀 (수치정리 양식 3시트: 갑지 · 상세 · OB(USD)) — ExcelJS ──────────────────────
  // 표 줄: PPT 아래 표와 같음. 하이퐁 줄은 빈칸(담당자가 직접 채움)
  const XROWS = [{ name: '합계', rk: 'TOTAL|계', top: true }, { name: '괌', rk: '괌|계', top: true }, ...CATS.map(([r, nm]) => ({ name: nm, rk: `괌|${r}` }))]
    .concat(...COURSES.map(c => [{ name: c, rk: `${c}|계`, top: true }, ...CATS.map(([r, nm]) => ({ name: nm, rk: `${c}|${r}` }))]))
    .concat([{ name: '하이퐁', rk: null, top: true }, { name: '회원', rk: null }, { name: '여행사', rk: null }, { name: 'F&B', rk: null }]);
  function colL(n) { let s = ''; while (n > 0) { const m = (n - 1) % 26; s = String.fromCharCode(65 + m) + s; n = Math.floor((n - 1) / 26); } return s; }
  const WD = ['일', '월', '화', '수', '목', '금', '토'];
  const dLabel = iso => `${Number(iso.slice(5, 7))}/${Number(iso.slice(8, 10))}(${WD[new Date(iso + 'T00:00:00Z').getUTCDay()]})`;
  const won = v => v == null || !isFinite(v) ? null : Math.round(v * RATE);

  async function buildXlsx(ExcelJS, { md, snaps: sn }) {
    const FONT = '대명체 보통';
    const NUM = '#,##0,,', DLT = '#,##0,,;[Red]\\-#,##0,,', PCT = '0%;[Red]\\-0%;', USD = '#,##0';
    const thin = { style: 'thin', color: { argb: 'FFBFBFBF' } }, BORDER = { top: thin, left: thin, bottom: thin, right: thin };
    const HFILL = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FF595959' } }, SUBFILL = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFF2F2F2' } };
    const wb = new ExcelJS.Workbook();
    wb.calcProperties = { fullCalcOnLoad: true };
    const base = md.asOf, baseLabel = dLabel(base);

    function sheet(name, title, lastCol) {
      const ws = wb.addWorksheet(name, { views: [{ state: 'frozen', xSplit: 3, ySplit: 5, topLeftCell: 'D6', activeCell: 'D6' }] });
      ws.getColumn(1).width = 1.5; ws.getColumn(2).width = 3; ws.getColumn(3).width = 9;
      for (let c = 4; c <= lastCol; c++) ws.getColumn(c).width = 8.5;
      const t = ws.getCell(1, 2); t.value = title; t.font = { name: FONT, size: 11, bold: true };
      const u = ws.getCell(1, lastCol); u.value = name === 'OB (USD)' ? '단위 : USD' : '단위 : 백만원 (환율 1,480원)'; u.font = { name: FONT, size: 9 }; u.alignment = { horizontal: 'right' };
      const s = ws.getCell(2, 2); s.value = '대외비·관리자용'; s.font = { name: FONT, size: 9, bold: true };
      ws.mergeCells(4, 2, 5, 3);
      const g = ws.getCell(4, 2); g.value = '구  분';
      return ws;
    }
    function hdr(ws, r1, c1, r2, c2, text) {
      if (r2 > r1 || c2 > c1) ws.mergeCells(r1, c1, r2, c2);
      ws.getCell(r1, c1).value = text;
    }
    function styleHeader(ws, lastCol) {
      for (let r = 4; r <= 5; r++) for (let c = 2; c <= lastCol; c++) {
        const x = ws.getCell(r, c);
        x.font = { name: FONT, size: 7, bold: true, color: { argb: 'FFFFFFFF' } }; x.fill = HFILL; x.border = BORDER;
        x.alignment = { horizontal: 'center', vertical: 'middle', wrapText: true };
      }
      ws.getRow(4).height = 15; ws.getRow(5).height = 15;
    }
    function nameCells(ws, r, x) {
      if (x.top) { ws.mergeCells(r, 2, r, 3); ws.getCell(r, 2).value = x.name; }
      else ws.getCell(r, 3).value = x.name;
      for (const c of [2, 3]) { const y = ws.getCell(r, c); y.font = { name: FONT, size: 8, bold: !!x.top }; y.border = BORDER; y.alignment = { vertical: 'middle', horizontal: 'left', indent: x.top ? 0 : 1 }; }
    }
    function put(ws, r, c, v, fmt, bold) {
      const x = ws.getCell(r, c);
      if (v != null) x.value = v;
      x.numFmt = fmt; x.font = { name: FONT, size: 9, bold: !!bold }; x.border = BORDER; x.alignment = { horizontal: 'right', vertical: 'middle' };
    }
    // 수식 + 미리 계산한 값(수식을 계산하지 않는 미리보기에서도 숫자가 보이게 — 엑셀은 열 때 다시 계산). 빈 칸 = 0 (엑셀과 같게)
    const f = (formula, result) => ({ formula, result });
    const z = x => x ?? 0;
    const dif = (a, b) => z(a) - z(b), rate = (a, b) => b ? 1 + (z(a) - b) / Math.abs(b) : '', grow = (a, b) => b ? (z(a) - b) / Math.abs(b) : '';
    function finishRow(ws, r, x, lastCol) {
      if (x.top && x.rk) for (let c = 2; c <= lastCol; c++) ws.getCell(r, c).fill = SUBFILL;
    }

    // 1) 갑지 — 당월 · 익월 · 누계 × 목표·FCST·OTB·比증감·달성률·전년·증감·증감률
    {
      const last = 3 + 24;
      const ws = sheet('주간회의자료 갑지 (보고용)', `괌 해외 실적 현황 — 기준일 ${Number(base.slice(5, 7))}/${Number(base.slice(8, 10))}`, last);
      [md.label.m1, md.label.m2, md.label.ytd].forEach((lab, bi) => {
        const s = 4 + bi * 8;
        hdr(ws, 4, s, 4, s + 7, lab);
        ['목표', 'FCST', 'OTB', '比증감', '달성률', '전년', '증감', '증감률'].forEach((h, k) => { ws.getCell(5, s + k).value = h; });
      });
      styleHeader(ws, last);
      XROWS.forEach((x, k) => {
        const r = 6 + k;
        nameCells(ws, r, x);
        const v = x.rk && md.v[x.rk];
        ['m1', 'm2', 'ytd'].forEach((b, bi) => {
          const s = 4 + bi * 8, D = colL(s), E = colL(s + 1), I = colL(s + 5);
          const blk = v ? v[b] : {};
          const bud = v ? won(blk.bud) : null, fc = v ? won(blk.fc) : null, ly = v ? won(blk.ly) : null;
          put(ws, r, s, bud, NUM, x.top);
          put(ws, r, s + 1, fc, NUM, x.top);
          put(ws, r, s + 2, v ? won(blk.otb) : null, NUM, x.top);
          put(ws, r, s + 3, v ? f(`IFERROR(${E}${r}-${D}${r},"")`, dif(fc, bud)) : null, DLT, x.top);
          put(ws, r, s + 4, v ? f(`IFERROR(1+(${E}${r}-${D}${r})/ABS(${D}${r}),"")`, rate(fc, bud)) : null, PCT, x.top);
          put(ws, r, s + 5, ly, NUM, x.top);
          put(ws, r, s + 6, v ? f(`IFERROR(${E}${r}-${I}${r},"")`, dif(fc, ly)) : null, DLT, x.top);
          put(ws, r, s + 7, v ? f(`IFERROR((${E}${r}-${I}${r})/ABS(${I}${r}),"")`, grow(fc, ly)) : null, PCT, x.top);
        });
        finishRow(ws, r, x, last);
      });
    }

    // 2) 상세 — 전월·당월·익월·익익월 × 목표·FCST·比증감·달성률·[날짜 OTB·증감]×N·전년·증감·증감률·전년 동기간·동기간 증감
    {
      const N = sn.idx.length, W_ = 9 + 2 * N, last = 3 + 4 * W_;
      const ws = sheet('주간회의자료 상세', `괌 해외 실적 상세 — 기준일 ${baseLabel} · 날짜별 OTB(그날 하루 끝)`, last);
      const tags = ['전월', '당월', '익월', '익익월'];
      sn.months.forEach((ym, bi) => {
        const s = 4 + bi * W_;
        hdr(ws, 4, s, 4, s + W_ - 1, `${Number(ym.slice(5))}월 (${tags[bi]})`);
        const heads = ['목표', 'FCST', '比증감', '달성률'];
        sn.dates.forEach(d => heads.push(dLabel(d), '증감'));
        heads.push('전년', '증감', '증감률', `동기간 (작년 ${Number(base.slice(5, 7))}/${Number(base.slice(8, 10))})`, '동기간 증감');
        heads.forEach((h, k) => { ws.getCell(5, s + k).value = h; });
      });
      styleHeader(ws, last);
      XROWS.forEach((x, k) => {
        const r = 6 + k;
        nameCells(ws, r, x);
        sn.months.forEach((ym, bi) => {
          const s = 4 + bi * W_, A = colL(s), B = colL(s + 1);
          const blk = x.rk ? sn.block(ym, x.rk) : {};
          const bud = x.rk ? won(blk.bud) : null, fc = x.rk ? won(blk.fc) : null, ly = x.rk ? won(blk.ly) : null;
          put(ws, r, s, bud, NUM, x.top);
          put(ws, r, s + 1, fc, NUM, x.top);
          put(ws, r, s + 2, x.rk ? f(`IFERROR(${B}${r}-${A}${r},"")`, dif(fc, bud)) : null, DLT, x.top);
          put(ws, r, s + 3, x.rk ? f(`IFERROR(1+(${B}${r}-${A}${r})/ABS(${A}${r}),"")`, rate(fc, bud)) : null, PCT, x.top);
          const os = sn.idx.map(di => x.rk ? won(sn.otb(ym, x.rk, di)) : null);
          sn.idx.forEach((di, j) => {
            const c = s + 4 + 2 * j, cur = colL(c), nxt = colL(c + 2), o = os[j];
            put(ws, r, c, o, NUM, x.top);
            const hasNext = j < N - 1 && o != null && os[j + 1] != null;
            put(ws, r, c + 1, hasNext ? f(`IFERROR(${cur}${r}-${nxt}${r},"")`, o - os[j + 1]) : null, DLT, x.top);
          });
          const L = s + 4 + 2 * N, LY = colL(L);
          put(ws, r, L, ly, NUM, x.top);
          put(ws, r, L + 1, x.rk ? f(`IFERROR(${B}${r}-${LY}${r},"")`, dif(fc, ly)) : null, DLT, x.top);
          put(ws, r, L + 2, x.rk ? f(`IFERROR((${B}${r}-${LY}${r})/ABS(${LY}${r}),"")`, grow(fc, ly)) : null, PCT, x.top);
          const lo = x.rk ? won(blk.lyOtb) : null, ot = x.rk ? won(blk.otb) : null;
          put(ws, r, L + 3, lo, NUM, x.top);
          // 동기간 증감 = 기준일 OTB − 전년 동기간 (첫 날짜 열이 기준일이면 수식, 아니면 값)
          put(ws, r, L + 4, lo != null && ot != null ? (sn.dates[0] === base && os[0] != null ? f(`IFERROR(${colL(s + 4)}${r}-${colL(L + 3)}${r},"")`, os[0] - lo) : ot - lo) : null, DLT, x.top);
        });
        finishRow(ws, r, x, last);
      });
    }

    // 3) OB (USD) — 달 × (괌 계·회원·홈페이지·여행사·일본) 줄, 날짜마다 TOTAL·망길라오·탈로포포 (USD 정수)
    {
      const N = sn.idx.length, last = 3 + 3 * N;
      const ws = sheet('OB (USD)', `괌 날짜별 온북(OTB) — 그날 하루 끝 · 기준일 ${baseLabel}`, last);
      sn.dates.forEach((d, j) => {
        const s = 4 + 3 * j;
        hdr(ws, 4, s, 4, s + 2, dLabel(d));
        ['TOTAL', '망길라오', '탈로포포'].forEach((h, k) => { ws.getCell(5, s + k).value = h; });
      });
      styleHeader(ws, last);
      let r = 6;
      for (const ym of sn.months) {
        const lines = [['괌 계', '계'], ...CATS.map(([cr, nm]) => [nm, String(cr)])];
        ws.mergeCells(r, 2, r + lines.length - 1, 2);
        const m = ws.getCell(r, 2); m.value = `${Number(ym.slice(5))}월`;
        lines.forEach(([nm, k], li) => {
          const top = li === 0;
          const n = ws.getCell(r, 3); n.value = nm; n.font = { name: FONT, size: 8, bold: top }; n.border = BORDER;
          const b = ws.getCell(r, 2); b.font = { name: FONT, size: 8, bold: true }; b.border = BORDER; b.alignment = { vertical: 'middle', horizontal: 'center' };
          sn.idx.forEach((di, j) => {
            const s = 4 + 3 * j;
            [`괌|${k}`, `망길라오|${k}`, `탈로포포|${k}`].forEach((rk, q) => { const v = sn.otb(ym, rk, di); put(ws, r, s + q, v == null ? null : Math.round(v), USD, top); });
          });
          if (top) for (let c = 3; c <= last; c++) ws.getCell(r, c).fill = SUBFILL;
          r++;
        });
      }
    }
    return wb.xlsx.writeBuffer();
  }

  const GM = { RATE, CATS, COURSES, buildTree, dateList, logIndex, savedAt, accFromDaily, accFromMain, model, snaps, cols8, ymAdd, rkParts, budget,
               toMil, fmtInt, fmtPct, cellTexts, pptSz, pptEdits, setTc, fillPptXml, makePpt, XROWS, colL, dLabel, buildXlsx };
  if (typeof module !== 'undefined' && module.exports) module.exports = GM; else root.GM = GM;
})(typeof window !== 'undefined' ? window : globalThis);
