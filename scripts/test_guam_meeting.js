// node scripts/test_guam_meeting.js — 괌 주간회의 공용 모듈(docs/js/guam-meeting.js) 시험
const assert = require('assert'), fs = require('fs'), path = require('path');
const GM = require('../docs/js/guam-meeting.js');
const dir = path.join(__dirname, '..', 'docs', 'data', 'guam');
const D = JSON.parse(fs.readFileSync(path.join(dir, 'guam_golf.json')));
const W = JSON.parse(fs.readFileSync(path.join(dir, 'guam_golf_meeting.json')));
const T = JSON.parse(fs.readFileSync(path.join(dir, 'guam_meeting_targets.json')));
const mil = v => v == null ? null : Math.round(v * 1480 / 1e6);

// 1) 날짜 목록
const ds = ['2026-12-14','2026-12-15','2026-12-16','2026-12-17','2026-12-18','2026-12-19','2026-12-20','2026-12-21'];
assert.deepStrictEqual(GM.dateList(ds, 7, 'day', 1, 3), [7, 6, 5]);
assert.deepStrictEqual(GM.dateList(ds, 7, 'week', 1, 2), [7, 0]);          // 12/21(월)·12/14(월)
assert.deepStrictEqual(GM.dateList(ds, 6, 'week', 1, 2), [0]);             // 12/20 이하 월요일 = 12/14, 그 전은 창 밖
assert.deepStrictEqual(GM.dateList(ds, 7, 'week', 5, 2), [4]);             // 금요일 = 12/18

// 2) 최신 날짜 OTB·목표·전년 = guam_golf.json 묶음 합
const tree = GM.buildTree(D.rowsMeta);
const i = W.dates.length - 1;
const acc = GM.accFromDaily({D, W, LOGBY: {}, SAVED: {}, tree, i, now: new Date()});
const ym = D.asOf.slice(0, 7);
const md = GM.model({D, T, acc, viewYm: ym, asOfLabel: W.dates[i]});
let otb = 0, bud = 0, ly = 0;
for (const c of GM.COURSES) for (const [r] of GM.CATS) { const x = D.rows.find(y => y.month === ym && y.course === c && y.row === r) || {}; otb += x.actRev || 0; bud += x.budgetRev || 0; ly += x.lyRev || 0; }
const g = md.v['괌|계'].m1;
assert.ok(Math.abs(g.otb - otb) < 2, `OTB ${g.otb} vs ${otb}`);
assert.ok(Math.abs(g.bud - bud) < 2, `목표 ${g.bud} vs ${bud}`);
assert.ok(Math.abs(g.ly - ly) < 2, `전년 ${g.ly} vs ${ly}`);
assert.strictEqual(md.v['TOTAL|계'].m1.otb, g.otb);

// 3) 저장값 없을 때 FCST = 메인 탭 추천(잎 행 fcstRev 합, 반영률 100%)
let rec = 0;
for (const c of GM.COURSES) for (const [r] of GM.CATS) for (const leaf of (tree.LEAVES[r] || [])) { const x = D.rows.find(y => y.month === ym && y.course === c && y.row === leaf) || {}; rec += x.fcstRev || 0; }
assert.ok(Math.abs(g.fc - rec) / rec < 0.002, `FCST ${g.fc} vs 추천 ${rec}`);

// 3-1) 메인 탭 접근자(accFromMain)도 같은 숫자 — 메인 탭 PPT = 새 탭 PPT(초안 없을 때)
const fcMain = (y, c, r) => { let s = 0, any = false; for (const leaf of (tree.LEAVES[r] || [])) { const x = D.rows.find(z => z.month === y && z.course === c && z.row === leaf); if (x && x.fcstRev != null) { s += x.fcstRev; any = true; } } return any ? s : null; };
const mdM = GM.model({D, T, acc: GM.accFromMain({D, fcOne: fcMain}), viewYm: ym, asOfLabel: D.asOf});
for (const k of ['괌|계', '망길라오|22', '탈로포포|39']) for (const b of ['m1', 'm2', 'ytd']) for (const f of ['bud', 'fc', 'otb', 'ly']) {
  const a1 = md.v[k][b][f], a2 = mdM.v[k][b][f];
  assert.ok(a1 == null ? a2 == null : Math.abs(a1 - a2) <= Math.max(2, Math.abs(a2) * 0.002), `메인 ${k} ${b} ${f}: ${a1} vs ${a2}`);
}

// 4) 12/18 기준일: 회의 PPT(12/18) 괌 12월 목표 945 · 전년 607 · OTB 479(±5, 지금 자료로 다시 계산)
const k18 = W.dates.indexOf('2026-12-18');
if (k18 >= 0) {
  const a18 = GM.accFromDaily({D, W, LOGBY: {}, SAVED: {}, tree, i: k18, now: new Date('2026-12-18T23:59:59+09:00')});
  const m18 = GM.model({D, T, acc: a18, viewYm: '2026-12', asOfLabel: '2026-12-18'});
  assert.strictEqual(mil(m18.v['괌|계'].m1.bud), 945);
  assert.strictEqual(mil(m18.v['괌|계'].m1.ly), 607);
  assert.ok(Math.abs(mil(m18.v['괌|계'].m1.otb) - 479) <= 5, `12/18 OTB ${mil(m18.v['괌|계'].m1.otb)}`);
  assert.strictEqual(mil(m18.v['괌|계'].ytd.bud), 7326);
  // 누계 전년(25년 실적, 회의 묶음 기준) = 회의 PPT 4,038 · 회원 161 · 홈페이지 1,471 · 여행사 589 · 일본 1,817 · 망길라오 3,058 · 탈로포포 979
  assert.deepStrictEqual(['괌|계', '괌|16', '괌|21', '괌|22', '괌|39', '망길라오|계', '탈로포포|계'].map(k => mil(m18.v[k].ytd.ly)), [4038, 161, 1471, 589, 1817, 3058, 979]);
  // 1월(익월) 목표·전년 = 회의 PPT 490 · 682
  assert.strictEqual(mil(m18.v['괌|계'].m2.bud), 490);
  assert.strictEqual(mil(m18.v['괌|계'].m2.ly), 682);
  console.log('12/18 괌 12월 목표·전년·OTB(백만원):', mil(m18.v['괌|계'].m1.bud), mil(m18.v['괌|계'].m1.ly), mil(m18.v['괌|계'].m1.otb),
              '· 1월 OTB', mil(m18.v['괌|계'].m2.otb), '· 누계 목표·OTB·전년', mil(m18.v['괌|계'].ytd.bud), mil(m18.v['괌|계'].ytd.otb), mil(m18.v['괌|계'].ytd.ly));
}

// 4-1) 저장값·변경 기록: 그 시점 값
const LOG = GM.logIndex([{key: 'k', at: '2026-12-15T01:00:00Z', value: 100}, {key: 'k', at: '2026-12-17T01:00:00Z', value: null}, {key: 'k', at: '2026-12-19T01:00:00Z', value: '300'}]);
assert.strictEqual(GM.savedAt(LOG, {}, 'k', new Date('2026-12-14T00:00:00Z')), undefined);
assert.strictEqual(GM.savedAt(LOG, {}, 'k', new Date('2026-12-16T00:00:00Z')), 100);
assert.strictEqual(GM.savedAt(LOG, {}, 'k', new Date('2026-12-18T00:00:00Z')), undefined);   // 지운 값 = 추천으로
assert.strictEqual(GM.savedAt(LOG, {}, 'k', new Date('2026-12-20T00:00:00Z')), 300);
assert.strictEqual(GM.savedAt({}, {j: {value: 5, updated_at: '2026-12-10T00:00:00Z'}}, 'j', new Date('2026-12-11T00:00:00Z')), 5);
assert.strictEqual(GM.savedAt({}, {j: {value: 5, updated_at: '2026-12-10T00:00:00Z'}}, 'j', new Date('2026-12-09T00:00:00Z')), undefined);

// 5) cols8
const c8 = GM.cols8({bud: 945, fc: 524, otb: 479, ly: 607});
assert.deepStrictEqual(c8.map(v => typeof v === 'number' ? Math.round(v * 1000) / 1000 : v), [945, 524, 479, -421, 0.554, 607, -83, -0.137]);

// 6) PPT 칸
const ed = GM.pptEdits(md);
const at = (t, r, c) => (ed.find(e => e.t === t && e.r === r && e.c === c) || {}).text;
assert.strictEqual(at(1, 3, 1), GM.fmtInt(mil(md.v['괌|계'].m1.bud)));           // 요약 괌 당월 목표
assert.strictEqual(at(0, 2, 5), at(0, 3, 5));                                     // TOTAL = 괌
assert.ok(!ed.some(e => e.t === 0 && e.r >= 18) && !ed.some(e => e.t === 1 && e.r === 6));   // 하이퐁 건드리지 않음
assert.strictEqual(GM.fmtPct(0.554), '55%'); assert.strictEqual(GM.fmtPct(-0.137), '-14%'); assert.strictEqual(GM.fmtInt(-3850.4), '-3,850');
assert.strictEqual(GM.fmtInt(-0.3), '0'); assert.strictEqual(GM.fmtPct(-0.004), '0%'); assert.strictEqual(GM.fmtInt(null), '-');
assert.strictEqual(at(0, 0, 21), `${Number(ym.slice(5))}월 누계 예상 실적`); assert.strictEqual(at(1, 0, 17), `${Number(ym.slice(5))}월 누계`);
assert.strictEqual(GM.pptSz('-4,482'), 800); assert.ok(GM.pptSz('-10,123') < 800);
// 칸 XML: 빈 칸(문단 끝 서식만) → 글자 + 같은 서식, 크기만 바꿈
const tc = '<a:tc><a:txBody><a:bodyPr/><a:lstStyle/><a:p><a:pPr algn="r"/><a:endParaRPr lang="en-US" sz="800"><a:latin typeface="대명체 보통"/></a:endParaRPr></a:p></a:txBody><a:tcPr marR="36000"/></a:tc>';
assert.strictEqual(GM.setTc(tc, '1,234', 750, true), '<a:tc><a:txBody><a:bodyPr/><a:lstStyle/><a:p><a:pPr algn="r"/><a:r><a:rPr lang="en-US" sz="750"><a:latin typeface="대명체 보통"/></a:rPr><a:t>1,234</a:t></a:r><a:endParaRPr lang="en-US" sz="750"><a:latin typeface="대명체 보통"/></a:endParaRPr></a:p></a:txBody><a:tcPr marR="36000"/></a:tc>');
console.log('OK guam-meeting');
