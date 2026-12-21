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

  const GM = { RATE, CATS, COURSES, buildTree, dateList, logIndex, savedAt, accFromDaily, accFromMain, model, snaps, cols8, ymAdd, rkParts, budget,
               toMil, fmtInt, fmtPct, cellTexts, pptSz, pptEdits, setTc, fillPptXml, makePpt };
  if (typeof module !== 'undefined' && module.exports) module.exports = GM; else root.GM = GM;
})(typeof window !== 'undefined' ? window : globalThis);
