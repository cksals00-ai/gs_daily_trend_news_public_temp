# 괌 「주간회의자료」 탭 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 괌 골프 대시보드에 「주간회의자료」 탭을 더해, 기준일(최근 60일 중 아무 날)·간격(일/주+요일)을 골라 회의 PPT 4장 「3. 해외 실적 현황」과 같은 숫자를 보고, 회의 양식 그대로 PPT·엑셀(수치정리 양식)로 내려받게 한다.

**Architecture:** 빌더(`build_guam_golf.py`)가 최근 60일 날짜별 하루 끝 온북(행별)과 작년 같은 날 온북을 `guam_golf_meeting.json`으로 만든다(주별 추이 `build_pace`와 같은 계산). 브라우저 공용 모듈 `docs/js/guam-meeting.js`가 그 자료 + `guam_golf.json`(목표·전년·마감 실적) + 서버 FCST(저장값·변경 기록)로 표 숫자를 계산하고, PPT(회의 PPT 4장을 숫자만 지운 양식에 JSZip으로 채움)·엑셀(ExcelJS로 3시트)을 만든다. 새 페이지 `docs/guam-golf-weekly.html`과 메인 탭 「주간회의 PPT 받기」가 같은 모듈을 쓴다.

**Tech Stack:** Python 3.12(openpyxl, python-pptx) · 빌드 없는 브라우저 JS · JSZip 3.10.1 · ExcelJS 4.4.0(jsdelivr CDN) · node(단위 시험)

## Global Constraints

- 저장소 `/Users/chanminpark/Projects/gs_daily_trend_news_public_temp`, 브랜치 main. 커밋은 경로를 지정해서만(`git commit -- <경로>`), `git add -A` 금지. `git pull --no-rebase origin main` 후 push, force 금지, 커밋 메시지에 `[skip ci]` 붙이지 않음. `_host_crawl_status.json`·`data/palatium_data.json`·`private-key.pem` 건드리지 않음.
- 커밋 메시지 끝: `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`
- 공개 저장소: 예약 개인정보(이름·수혜자 칸) 출력 금지. 내려받은 파일은 `python3.12 -I`로 읽음. 사람 이름 출력 금지.
- 화면은 한국어, 단순한 표, 흐린 글씨·카드 위 색 띠 금지.
- 환율 1,480원 고정. 백만원 = USD × 1,480 ÷ 1,000,000.
- 회의 묶음: 회원 = 행 16, 홈페이지 = 행 21, 여행사 = 행 22, 일본 = 행 39. 괌 = 네 묶음 합(현지·군인·기타 제외). TOTAL = 괌(하이퐁 없음).
- 하이퐁 줄: PPT·엑셀은 빈칸(담당자가 직접 채움), 화면은 '-'.
- FCST = 메인 탭 규칙 그대로: 잎 행 = 저장값 ?? 온북 × (1 + (배수 − 1) × 반영률), 위 행 = 잎 합, 마감월 = 실적. 배수 = 작년 마감 ÷ 작년 같은 날 온북(구분 행), 작년 같은 날 20명 미만·매출 0 이하면 아웃바운드(12행) 배수, 그것도 없으면 1.
- 날짜 창 60일. 주 간격 기본 요일 = 월요일. 보이는 날짜 수: 일 7·14(기본 7), 주 4·8(기본 8).
- 출력물에 출처 표현 금지(출처·주간보고·발췌·PDF·원본·이미지화).
- 배포 후 `gh run watch <id> --exit-status` + 라이브 URL curl 로 확인하고 나서 완료 보고.
- 다른 세션이 RM 분석을 하는 중: `data/RM자료/`, `rm_*`, `scripts/parse_rm_*` 는 건드리지 않음.

참고 파일(읽기 전용): 회의 엑셀 `~/Downloads/주간회의자료(수치정리) 20261217.xlsx`, 회의 PPT `~/Downloads/(GS) (12월4주)커머셜 주간회의 20261218.pptx`, 설계서 `docs/superpowers/specs/2026-12-18-guam-weekly-meeting-tab-design.md`.

---

## File Structure

| 파일 | 할 일 |
|---|---|
| Create `scripts/guam_meeting_assets.py` | 1회용: 회의 PPT → 4장만·숫자 지운 양식 `docs/data/guam/guam_meeting_template.pptx`, 회의 엑셀 갑지 → 26년 연간 목표 `docs/data/guam/guam_meeting_targets.json` |
| Modify `scripts/build_guam_golf.py` | `build_meeting()` 추가 · `guam_golf_meeting.json` 쓰기 |
| Modify `scripts/sync_guam_dashboard.sh` | FILES 에 `guam_golf_meeting.json` 추가 |
| Create `scripts/check_guam_meeting.py` | 날짜별 자료 ↔ `guam_golf.json` 대조(마지막 날 = 지금 온북, 7일 전 = 1주 전, 작년 같은 날 = 동기간) |
| Create `docs/js/guam-meeting.js` | 공용: 트리·날짜 목록·그 시점 FCST·표 숫자(model)·PPT 채우기·엑셀 만들기 |
| Create `scripts/test_guam_meeting.js` | node 시험(날짜 목록·숫자 규칙·12/18 대조) |
| Create `docs/guam-golf-weekly.html` | 새 탭 |
| Modify `docs/guam-golf.html` | 「주간회의 PPT 받기」를 공용 모듈·새 양식으로, 메뉴 링크 |
| Modify `docs/guam-golf-trend.html` · `-pace.html` · `-fcst.html` · `-jj.html` | 메뉴에 「주간회의자료」 링크 |
| Delete `docs/data/guam/guam_weekly_template.pptx` | 옛 양식(새 양식으로 대체) |

---

### Task 1: 회의 양식 자산 (PPT 양식 · 26년 연간 목표)

**Files:**
- Create: `scripts/guam_meeting_assets.py`
- Output: `docs/data/guam/guam_meeting_template.pptx`, `docs/data/guam/guam_meeting_targets.json`

**Interfaces:**
- Produces: PPT 양식 — 슬라이드 1장, XML 안 `<a:tbl>` 순서 0 = 아래 큰 표(22행×29열), 1 = 위 요약 표(7행×25열). 숫자 칸(큰 표 2~21행 × 5~28열, 요약 표 2~6행 × 1~24열)은 글자 없음(서식은 `a:endParaRPr`에 남김). 머리글 0행의 달 이름 칸(큰 표 5·13·21열, 요약 표 1·9·17열)은 코드가 바꿈.
- Produces: `guam_meeting_targets.json` = `{"unit":"KRW","note":"…","2026":{"망길라오":{"16":원,"21":원,"22":원,"39":원},"탈로포포":{…}}}` — 26년 1~12월 연간 목표(원).

- [ ] **Step 1: 스크립트 작성**

```python
#!/usr/bin/env python3
"""괌 주간회의 양식 자산 만들기 (1회용 — 회의 양식이 바뀌면 다시 돌림).
  python3.12 -I scripts/guam_meeting_assets.py <회의 PPT.pptx> <수치정리 엑셀.xlsx>
1) 회의 PPT 의 「3. 해외 실적 현황」 슬라이드만 남기고 표의 숫자 칸을 비운다(서식 유지) → docs/data/guam/guam_meeting_template.pptx
2) 수치정리 엑셀 갑지(보고용) 'N월 누계 예상 실적' 목표(26년 1~12월) → docs/data/guam/guam_meeting_targets.json
"""
import copy, json, sys
from pathlib import Path
import openpyxl
from pptx import Presentation
from lxml import etree

REPO = Path(__file__).resolve().parent.parent
OUT = REPO / 'docs' / 'data' / 'guam'
A = '{http://schemas.openxmlformats.org/drawingml/2006/main}'


def blank_cell(tc):
    for p in tc.iter(f'{A}p'):
        runs = p.findall(f'{A}r')
        if not runs:
            continue
        rpr = runs[0].find(f'{A}rPr')
        end = p.find(f'{A}endParaRPr')
        if rpr is not None:
            new = copy.deepcopy(rpr); new.tag = f'{A}endParaRPr'
            if end is not None:
                p.remove(end)
            p.append(new)
        for r in runs:
            p.remove(r)


def make_template(deck: Path):
    prs = Presentation(str(deck))
    keep = next(i for i, s in enumerate(prs.slides)
                if any(sh.has_text_frame and '해외 실적 현황' in sh.text_frame.text for sh in s.shapes))
    ids = prs.slides._sldIdLst
    for i, sid in reversed(list(enumerate(list(ids)))):
        if i != keep:
            prs.part.drop_rel(sid.rId); ids.remove(sid)
    s = prs.slides[0]
    for sh in list(s.shapes):
        if sh.has_text_frame and sh.text_frame.text.strip() == '검토 중':
            sh._element.getparent().remove(sh._element)
    tbls = [sh for sh in s.shapes if getattr(sh, 'has_table', False) and sh.has_table]
    big = next(t for t in tbls if len(t.table.rows) == 22)
    small = next(t for t in tbls if len(t.table.rows) == 7)
    for shape, r0, c0 in ((big, 2, 5), (small, 2, 1)):
        t = shape.table
        for r in range(r0, len(t.rows)):
            for c in range(c0, len(t.columns)):
                blank_cell(t.cell(r, c)._tc)
    for t in (big.table, small.table):
        for r in range(len(t.rows)):
            for c in range(len(t.columns)):
                for node in t.cell(r, c)._tc.iter(f'{A}t'):
                    if node.text and '틸로포포' in node.text:
                        node.text = node.text.replace('틸로포포', '탈로포포')
    out = OUT / 'guam_meeting_template.pptx'
    prs.save(str(out))
    return out


def make_targets(book: Path):
    wb = openpyxl.load_workbook(str(book), data_only=True, read_only=False)
    ws = wb['주간회의자료 갑지 (보고용)']
    col = None
    for c in range(1, ws.max_column + 1):            # 'N월 누계 예상 실적' 블록의 '목표' 열
        v = ws.cell(34, c).value
        if isinstance(v, str) and '누계' in v and '예상' in v:
            col = c; break
    assert col, '누계 예상 실적 열을 못 찾음'
    rows = {'망길라오': (43, 44, 45, 46), '탈로포포': (48, 49, 50, 51)}
    out = {'unit': 'KRW', 'note': '26년 1~12월 연간 목표(원) — 회의 엑셀 갑지 누계 예상 실적 목표. 27년부터는 월 목표 합', '2026': {}}
    for course, rr in rows.items():
        vals = [ws.cell(r, col).value or 0 for r in rr]
        out['2026'][course] = {str(k): round(float(v)) for k, v in zip((16, 21, 22, 39), vals)}
        assert abs(sum(vals) - (ws.cell(rr[0] - 1, col).value or 0)) < 1, f'{course} 묶음 합 ≠ 골프장 합'
    tot = sum(sum(v.values()) for v in out['2026'].values())
    assert abs(tot - (ws.cell(37, col).value or 0)) < 1, '골프장 합 ≠ 괌'
    p = OUT / 'guam_meeting_targets.json'
    p.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding='utf-8')
    return p, tot


if __name__ == '__main__':
    deck, book = Path(sys.argv[1]), Path(sys.argv[2])
    print('양식:', make_template(deck))
    p, tot = make_targets(book)
    print('목표:', p, f'괌 합 {tot / 1e6:,.0f}백만원')
```

- [ ] **Step 2: 실행**

Run: `cd /Users/chanminpark/Projects/gs_daily_trend_news_public_temp && python3.12 -I scripts/guam_meeting_assets.py "$HOME/Downloads/(GS) (12월4주)커머셜 주간회의 20261218.pptx" "$HOME/Downloads/주간회의자료(수치정리) 20261217.xlsx"`
Expected: `목표: … 괌 합 7,326백만원` (회의 PPT 12월 누계 목표 괌 = 7,326)

- [ ] **Step 3: 양식 확인** — 슬라이드 1장, 표 2개(22×29·7×25), 숫자 칸 글자 0개, '검토 중' 없음, '틸로포포' 없음.

```bash
python3.12 -I - docs/data/guam/guam_meeting_template.pptx <<'EOF'
import sys, re
from pptx import Presentation
p = Presentation(sys.argv[1]); assert len(p.slides) == 1
s = p.slides[0]; ts = [sh.table for sh in s.shapes if getattr(sh, 'has_table', False) and sh.has_table]
assert sorted((len(t.rows), len(t.columns)) for t in ts) == [(7, 25), (22, 29)]
for t in ts:
    c0 = 5 if len(t.rows) == 22 else 1
    left = [t.cell(r, c).text for r in range(2, len(t.rows)) for c in range(c0, len(t.columns)) if t.cell(r, c).text.strip()]
    assert not left, left[:5]
txt = ' '.join(sh.text_frame.text for sh in s.shapes if sh.has_text_frame)
assert '검토 중' not in txt and '틸로포포' not in txt
print('OK template')
EOF
```

- [ ] **Step 4: Commit**

```bash
F=(scripts/guam_meeting_assets.py docs/data/guam/guam_meeting_template.pptx docs/data/guam/guam_meeting_targets.json)
git add -- "${F[@]}" && git commit -m "feat(guam): 주간회의 양식 자산(PPT 4장 빈 양식·26년 연간 목표)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>" -- "${F[@]}"
```

---

### Task 2: 빌더 — 날짜별 온북 `guam_golf_meeting.json`

**Files:**
- Modify: `scripts/build_guam_golf.py` (상수 `PACE_NAME` 근처, `build_pace` 뒤, main 의 `pace = build_pace(...)` 근처 ~732행)
- Modify: `scripts/sync_guam_dashboard.sh` (FILES 배열)
- Create: `scripts/check_guam_meeting.py`

**Interfaces:**
- Consumes: `SheetCalc`, `agg_of`, `active_at`, `ym_shift`, `_ly_day`, `ROWS`, `COLS`, `MERGE_ROWS`, `EXTRA_AGENCY_ROWS` (모두 같은 파일).
- Produces: `guam_golf_meeting.json` =
  `{asOf, extractedAt, builtAt, dates:[ISO 오름차순 60개], months:[YYYY-MM…], rows:[{month, course, row, ty:[[인원,매출USD]|null × 날짜], ly?:[[인원,매출]|null × 날짜], lyFinal?:[인원,매출]}], rules:{…}}`
  - `ty[i]` = 그 날짜 23:59 기준 온북(마지막 날 = 지금). 그 날짜에 필요 없는 달(기준일 달 −1 ~ +3 밖)은 null.
  - `ly`·`lyFinal` 은 행 12·16·21·22·39·40·47 만(배수·전년 동기간용).
  - 행은 12, 15~57, 64~67 중 값이 있는 것.

- [ ] **Step 1: 상수·함수 추가** (`build_pace` 정의 바로 뒤)

```python
MEETING_NAME = 'guam_golf_meeting.json'
MEETING_DAYS = 60
MEETING_LY_ROWS = (12, 16, 21, 22, 39, 40, 47)      # 작년 같은 날 온북·작년 마감 — 배수(구분 행·아웃바운드)·전년 동기간(회의 묶음)
MEETING_TY_ROWS = [r for r in ROWS if r == 12 or 15 <= r <= 57 or r in EXTRA_AGENCY_ROWS]   # 아웃바운드 한국·일본 갈래


def build_meeting(by_ym, keep, calc_ws, as_of):
    """주간회의자료 탭 — 최근 60일 날짜별 하루 끝 온북(행별) + 작년 같은 날 온북.
    build_pace 와 같은 계산(SheetCalc · active_at), 점만 날짜별. 날짜마다 그 달 −1 ~ +2 달만 계산(회의 표 = 전월~익익월)."""
    cut = lambda d: datetime(d.year, d.month, d.day, 23, 59, 59)
    dates = [as_of - timedelta(days=k) for k in range(MEETING_DAYS - 1, -1, -1)]
    first, last = ym_shift(f'{dates[0]:%Y-%m}', -1), ym_shift(f'{as_of:%Y-%m}', 3)
    months, ym = [], first
    while ym <= last:
        months.append(ym); ym = ym_shift(ym, 1)

    def calc(rows, m, pred, sel):
        sc = SheetCalc(calc_ws, m, agg_of(rows, keep, pred), statics=False)
        out = {}
        for course, C in COLS.items():
            v = {r: [sc(f"{C['ap']}{r}") or 0.0, sc(f"{C['ar']}{r}") or 0.0] for r in sel}
            for dst, srcs in MERGE_ROWS.items():          # J&J 이전 거래처명 → 현재 행 (화면과 같게)
                for s_ in srcs:
                    if dst in v and s_ in v:
                        v[dst] = [v[dst][0] + v[s_][0], v[dst][1] + v[s_][1]]; v[s_] = [0.0, 0.0]
            out[course] = v
        return out

    sel_ty = sorted(set(MEETING_TY_ROWS) | {23})           # 23 은 31 로 합치기 위해 계산만
    n = len(dates)
    recs = {}
    for ym in months:
        m = int(ym[5:])
        ty_rows, ly_rows = by_ym.get(ym, []), by_ym.get(ym_shift(ym, -12), [])
        if not ty_rows and not ly_rows:
            continue
        fin_ly = calc(ly_rows, m, lambda r: not r['cancelled'], MEETING_LY_ROWS)
        for i, d in enumerate(dates):
            dym = f'{d:%Y-%m}'
            if not (ym_shift(dym, -1) <= ym <= ym_shift(dym, 3)):     # 기준월을 익월로 바꿔도 전월~익익월이 다 있게
                continue
            ty_v = calc(ty_rows, m, lambda r, t=cut(d): active_at(r, t), sel_ty)
            ly_v = calc(ly_rows, m, lambda r, t=cut(_ly_day(d)): active_at(r, t), MEETING_LY_ROWS)
            for course in COLS:
                for r in MEETING_TY_ROWS:
                    rec = recs.setdefault((ym, course, r), {'month': ym, 'course': course, 'row': r, 'ty': [None] * n})
                    rec['ty'][i] = [round(ty_v[course][r][0]), round(ty_v[course][r][1])]
                    if r in MEETING_LY_ROWS:
                        rec.setdefault('ly', [None] * n)[i] = [round(ly_v[course][r][0]), round(ly_v[course][r][1])]
        for course in COLS:
            for r in MEETING_LY_ROWS:
                if (ym, course, r) in recs:
                    recs[(ym, course, r)]['lyFinal'] = [round(fin_ly[course][r][0]), round(fin_ly[course][r][1])]
    rows_out = [x for x in recs.values()
                if any(v and (v[0] or v[1]) for v in x['ty'] + x.get('ly', [])) or any(x.get('lyFinal') or [])]
    return {'dates': [str(d) for d in dates], 'months': months, 'rows': rows_out,
            'rules': {'ty': '각 날짜 하루 끝(23:59) 온북 — 예약 생성·취소 시각으로 다시 계산(지금 자료 기준, 그 뒤 고쳐진 예약은 고쳐진 대로). 마지막 날 = 추출 시각까지',
                      'ly': '작년 같은 날 온북 · 작년 마감 = 작년 같은 달 최종(취소 제외)'}}
```

- [ ] **Step 2: main 에서 쓰기** — `pace = build_pace(...)` 와 그 파일 쓰기 바로 뒤에:

```python
    meeting = build_meeting(by_ym, keep, feb, as_of)
    meeting.update({'asOf': str(as_of), 'extractedAt': f'{extracted:%Y-%m-%d %H:%M}', 'builtAt': built_at})
    (a.out_dir / MEETING_NAME).write_text(json.dumps(meeting, ensure_ascii=False, separators=(',', ':')), encoding='utf-8')
```
(`extracted`·`built_at` 은 main 에 이미 있음 — pace.update 와 같은 값을 쓴다: `f'{extracted:%Y-%m-%d %H:%M}'`.)

- [ ] **Step 3: 동기화 목록** — `scripts/sync_guam_dashboard.sh` FILES 에 `docs/data/guam/guam_golf_meeting.json` 추가.

- [ ] **Step 4: 대조 스크립트** `scripts/check_guam_meeting.py`

```python
#!/usr/bin/env python3
"""guam_golf_meeting.json ↔ guam_golf.json 대조 — 마지막 날 = 지금 온북, 7일 전 = 1주 전 온북, 작년 같은 날 = 동기간."""
import json, sys
from pathlib import Path
D = Path(sys.argv[1] if len(sys.argv) > 1 else 'docs/data/guam')
g = json.loads((D / 'guam_golf.json').read_text()); m = json.loads((D / 'guam_golf_meeting.json').read_text())
G = {(x['month'], x['course'], x['row']): x for x in g['rows']}
W = {(x['month'], x['course'], x['row']): x for x in m['rows']}
last, bad, n = len(m['dates']) - 1, [], 0
assert m['dates'][-1] == g['asOf'], (m['dates'][-1], g['asOf'])
for ym in g['liveMonths']:
    for c in ('망길라오', '탈로포포'):
        for r in (16, 21, 22, 39):
            x, w = G.get((ym, c, r), {}), W.get((ym, c, r))
            if not w or w['ty'][last] is None:
                continue
            for got, want, lab in ((w['ty'][last][1], x.get('actRev'), '지금'), (w['ty'][last - 7][1] if w['ty'][last - 7] else None, x.get('d7Rev'), '1주 전'),
                                   (w.get('ly', [None] * (last + 1))[last][1] if w.get('ly') else None, x.get('lyOtbRev'), '작년 같은 날')):
                n += 1
                if want is not None and got is not None and abs(got - want) > 1:
                    bad.append((ym, c, r, lab, got, round(want)))
print(f'대조 {n}칸 · 다름 {len(bad)}', bad[:10])
sys.exit(1 if bad else 0)
```

- [ ] **Step 5: 빌드·대조**

Run: `OUT=/private/tmp/meeting_build && rm -rf $OUT && mkdir -p $OUT && python3.12 scripts/build_guam_golf.py --out-dir $OUT && python3.12 scripts/check_guam_meeting.py $OUT && ls -la $OUT/guam_golf_meeting.json`
Expected: `다름 0`, 파일 크기 대략 200~500KB, 빌드 시간 +30초 이내. (다르면: `d7` 은 `cut(as_of - 7일)`, `lyOtb` 는 `cut(_ly_day(as_of))` — 같은 함수인지 확인)

- [ ] **Step 6: Commit** (스크립트만 — 데이터 파일은 Task 8 배포 때 sync 가 커밋)

```bash
F=(scripts/build_guam_golf.py scripts/sync_guam_dashboard.sh scripts/check_guam_meeting.py)
git add -- "${F[@]}" && git commit -m "feat(guam): 주간회의 날짜별 온북(최근 60일) 자료

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>" -- "${F[@]}"
```

---

### Task 3: 공용 모듈 — 숫자 계산 (`docs/js/guam-meeting.js`)

**Files:**
- Create: `docs/js/guam-meeting.js`
- Create: `scripts/test_guam_meeting.js`

**Interfaces:**
- Produces (전역 `window.GM`, node 에선 `module.exports`):
  - `GM.RATE = 1480`, `GM.CATS = [[16,'회원'],[21,'홈페이지'],[22,'여행사'],[39,'일본']]`, `GM.COURSES = ['망길라오','탈로포포']`
  - `GM.buildTree(rowsMeta) → {META, LEAVES, CAT_OF}` (FCST 탭 `buildTree` 와 같은 규칙, CAT_ROWS = [16,21,22,40,47,58,61])
  - `GM.dateList(dates, baseIdx, mode, weekday, count) → number[]` (내림차순 날짜 인덱스; mode 'day'|'week', weekday 0=일~6=토)
  - `GM.logIndex(log) → LOGBY`, `GM.savedAt(LOGBY, SAVED, key, t) → number|undefined`
  - `GM.accFromDaily({D, W, LOGBY, SAVED, tree, i, now}) → acc` — 기준일 i 의 접근자 `{otb(ym,c,row), lyOtb(ym,c,row), fc(ym,c,row)}`
  - `GM.accFromMain({D, fcOne}) → acc` — 메인 탭(최신 날짜, 초안 포함 FCST)
  - `GM.model({D, T, acc, viewYm, asOfLabel}) → model` (아래 형식)
  - `GM.cols8(v, ytd) → [목표, FCST, OTB, 증감, 달성률, 전년, 증감, 증감률]` (USD·비율 숫자)
- model 형식:
```js
{ m1:'2026-12', m2:'2027-01', label:{m1:'12월', m2:'1월', ytd:'12월 누계 예상 실적'}, asOf:'2026-12-18',
  rows:[{key:'TOTAL'|'괌'|'망길라오'|'탈로포포'|'하이퐁', cat:null|16|21|22|39, name:'회원', course:null|'망길라오'|'탈로포포', haiphong:false}],
  v:{ '<rowKey>': { m1:{bud,fc,otb,ly,lyOtb}, m2:{…}, ytd:{bud,fc,otb,ly} } } }   // USD, 없으면 null
```
  rowKey = `${course||'괌'}|${cat||'계'}` (TOTAL 은 'TOTAL|계', 하이퐁은 'HP|…' 이며 값 없음)

규칙(설계서 그대로):
- 목표: `D` 의 `budgetRev`. 일본(39) 목표가 0/없고 아웃바운드(12) 목표가 있으면 `12 − 15`(27년 사업계획 달).
- 전년: `lyRev`(작년 마감). 마감월(기준 달보다 앞 달) 실적: `actRev`.
- 누계(기준 달 연도 1월~기준 달): 목표 = 26년이면 `T['2026']` 연간 목표(원 ÷ 1,480, 기준 달이 12월일 때만 — 그 외 26년 달은 null), 27년부터 1월~기준 달 목표 합 · FCST = 마감월 실적 합 + 기준 달 FCST · OTB = 마감월 실적 합 + 기준 달 OTB · 전년 = 1월~기준 달 `lyRev` 합.
- `cols8`: 증감 = FCST − 목표 · 달성률 = FCST ÷ 목표 · 전년 증감 = FCST − 전년 · 증감률 = (FCST − 전년) ÷ 전년.

- [ ] **Step 1: 실패하는 시험 작성** `scripts/test_guam_meeting.js`

```js
// node scripts/test_guam_meeting.js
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

// 4) 12/18 기준일: 회의 PPT(12/18) 괌 12월 목표 945 · 전년 607 · OTB 479(±5, 지금 자료로 다시 계산)
const k18 = W.dates.indexOf('2026-12-18');
if (k18 >= 0) {
  const a18 = GM.accFromDaily({D, W, LOGBY: {}, SAVED: {}, tree, i: k18, now: new Date('2026-12-18T23:59:59+09:00')});
  const m18 = GM.model({D, T, acc: a18, viewYm: '2026-12', asOfLabel: '2026-12-18'});
  assert.strictEqual(mil(m18.v['괌|계'].m1.bud), 945);
  assert.strictEqual(mil(m18.v['괌|계'].m1.ly), 607);
  assert.ok(Math.abs(mil(m18.v['괌|계'].m1.otb) - 479) <= 5, `12/18 OTB ${mil(m18.v['괌|계'].m1.otb)}`);
  assert.strictEqual(mil(m18.v['괌|계'].ytd.bud), 7326);
}
// 5) cols8
const c8 = GM.cols8({bud: 945, fc: 524, otb: 479, ly: 607});
assert.deepStrictEqual(c8.map(v => typeof v === 'number' ? Math.round(v * 1000) / 1000 : v), [945, 524, 479, -421, 0.554, 607, -83, -0.137]);
console.log('OK guam-meeting');
```

- [ ] **Step 2: 실패 확인** — Run: `node scripts/test_guam_meeting.js` · Expected: `Cannot find module '../docs/js/guam-meeting.js'`

- [ ] **Step 3: 모듈 작성** `docs/js/guam-meeting.js`

```js
/* 괌 주간회의자료 — 공용 계산·PPT·엑셀 (guam-golf-weekly.html · guam-golf.html)
 * 회의 묶음: 회원(16)·홈페이지(21)·여행사(22)·일본(39), 괌 = 네 묶음 합(현지·군인·기타 제외), TOTAL = 괌(하이퐁 없음).
 * FCST = 메인 탭 규칙: 잎 = 저장값 ?? 온북 × (1 + (배수−1) × 반영률), 위 = 잎 합, 마감월 = 실적. */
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
    for (const e of (log || [])) (by[e.key] = by[e.key] || []).push({ at: e.at, value: e.value == null || e.value === '' ? null : Number(e.value) });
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

  // 기준일 i 의 접근자 — 날짜별 자료(W) + 서버 저장값(그 시점)
  function accFromDaily({ D, W, LOGBY, SAVED, tree, i, now }) {
    const WI = W._I || (W._I = indexRows(W.rows)), DI = D._I || (D._I = indexRows(D.rows));
    const day = W.dates[i], dym = day.slice(0, 7);
    const t = i === W.dates.length - 1 ? (now || new Date()) : new Date(`${day}T23:59:59+09:00`);
    const ty = (ym, c, r) => { const x = WI[`${ym}|${c}|${r}`]; return x && x.ty[i] ? x.ty[i] : null; };
    const mult = (ym, c, cr) => { const x = WI[`${ym}|${c}|${cr}`]; if (!x || !x.ly || !x.lyFinal) return null; const lo = x.ly[i]; return lo && lo[0] >= MIN_LY && lo[1] > 0 ? x.lyFinal[1] / lo[1] : null; };
    function leafFc(ym, c, leaf) {
      const sv = savedAt(LOGBY, SAVED, `${ym}|${c}|${leaf}`, t);
      if (sv != null) return sv;
      const o = ty(ym, c, leaf); if (!o) return null;
      const cr = tree.CAT_OF[leaf], mu = mult(ym, c, cr) || mult(ym, c, 12) || 1;
      const rv = savedAt(LOGBY, SAVED, `${ym}|${c}|${900 + cr}`, t), rt = rv == null ? 1 : rv / 100;
      return o[1] * (1 + (mu - 1) * rt);
    }
    return {
      day,
      otb: (ym, c, r) => ym < dym ? ((DI[`${ym}|${c}|${r}`] || {}).actRev ?? null) : (ty(ym, c, r) ? ty(ym, c, r)[1] : null),
      lyOtb: (ym, c, r) => { const x = WI[`${ym}|${c}|${r}`]; return x && x.ly && x.ly[i] ? x.ly[i][1] : null; },
      fc: (ym, c, r) => ym < dym ? ((DI[`${ym}|${c}|${r}`] || {}).actRev ?? null) : sumN((tree.LEAVES[r] || []).map(l => leafFc(ym, c, l))),
    };
  }
  // 메인 탭: 최신 날짜, FCST 는 화면의 fcOne(초안 포함)
  function accFromMain({ D, fcOne }) {
    const DI = D._I || (D._I = indexRows(D.rows));
    return { day: D.asOf, otb: (ym, c, r) => (DI[`${ym}|${c}|${r}`] || {}).actRev ?? null,
             lyOtb: (ym, c, r) => (DI[`${ym}|${c}|${r}`] || {}).lyOtbRev ?? null, fc: (ym, c, r) => fcOne(ym, c, r) };
  }

  function model({ D, T, acc, viewYm, asOfLabel }) {
    const DI = D._I || (D._I = indexRows(D.rows));
    const cell = (ym, c, r) => DI[`${ym}|${c}|${r}`] || {};
    const bud = (ym, c, r) => {
      const b = cell(ym, c, r).budgetRev;
      if (r === 39 && !b) { const o = cell(ym, c, 12).budgetRev, k = cell(ym, c, 15).budgetRev; if (o) return Math.max(0, o - (k || 0)); }
      return b ?? null;
    };
    const m1 = viewYm, m2 = ymAdd(viewYm, 1), y = Number(m1.slice(0, 4)), mm = Number(m1.slice(5));
    const ytdMonths = Array.from({ length: mm }, (_, k) => `${y}-${String(k + 1).padStart(2, '0')}`);
    function one(ym, cs, cats) {
      const pick = f => sumN(cs.flatMap(c => cats.map(r => f(ym, c, r))));
      return { bud: pick(bud), fc: pick(acc.fc), otb: pick(acc.otb), ly: pick((a, c, r) => cell(a, c, r).lyRev ?? null), lyOtb: pick(acc.lyOtb) };
    }
    function ytd(cs, cats) {
      const closed = ytdMonths.slice(0, -1), act = sumN(closed.flatMap(a => cs.flatMap(c => cats.map(r => cell(a, c, r).actRev ?? null))));
      const cur = one(m1, cs, cats);
      let b = null;
      if (y === 2026) { if (mm === 12 && T && T['2026']) b = sumN(cs.flatMap(c => cats.map(r => (T['2026'][c] || {})[String(r)] ?? null))); if (b != null) b = b / RATE; }
      else b = sumN(ytdMonths.flatMap(a => cs.flatMap(c => cats.map(r => bud(a, c, r)))));
      return { bud: b, fc: cur.fc == null ? null : (act || 0) + cur.fc, otb: cur.otb == null ? null : (act || 0) + cur.otb,
               ly: sumN(ytdMonths.flatMap(a => cs.flatMap(c => cats.map(r => cell(a, c, r).lyRev ?? null)))) };
    }
    const rows = [], v = {};
    const add = (key, course, cat, name) => {
      const cs = course ? [course] : COURSES, cats = cat ? [cat] : CATS.map(x => x[0]);
      const rk = `${course || '괌'}|${cat || '계'}`;
      rows.push({ key, course, cat, name, rk });
      v[rk] = { m1: one(m1, cs, cats), m2: one(m2, cs, cats), ytd: ytd(cs, cats) };
    };
    add('괌', null, null, '괌');
    for (const [r, nm] of CATS) add('괌', null, r, nm);
    for (const c of COURSES) { add(c, c, null, c); for (const [r, nm] of CATS) add(c, c, r, nm); }
    v['TOTAL|계'] = v['괌|계'];
    return { m1, m2, asOf: asOfLabel, label: { m1: `${mm}월`, m2: `${Number(m2.slice(5))}월`, ytd: `${mm}월 누계 예상 실적` }, rows, v };
  }

  // [목표, FCST, OTB, 증감(FCST−목표), 달성률(FCST/목표), 전년, 증감(FCST−전년), 증감률]
  function cols8(b) {
    const d = (a, c) => a == null || c == null ? null : a - c;
    return [b.bud, b.fc, b.otb, d(b.fc, b.bud), b.bud ? (b.fc == null ? null : b.fc / b.bud) : null, b.ly, d(b.fc, b.ly), b.ly ? (b.fc == null ? null : (b.fc - b.ly) / Math.abs(b.ly)) : null];
  }

  const GM = { RATE, CATS, COURSES, buildTree, dateList, logIndex, savedAt, accFromDaily, accFromMain, model, cols8, ymAdd };
  if (typeof module !== 'undefined' && module.exports) module.exports = GM; else root.GM = GM;
})(typeof window !== 'undefined' ? window : globalThis);
```

- [ ] **Step 4: 시험 통과** — Run: `node scripts/test_guam_meeting.js` · Expected: `OK guam-meeting`
  - FCST 시험(3)이 어긋나면: 메인 탭 `sugRev` 는 `D.multipliers` 의 `revMult`(빌더가 계산) — 날짜별 자료의 `lyFinal/ly[i]` 와 같은지, 반영률 100%인지 확인. `tree.LEAVES[39]` 에 40·47 아래 잎이 다 들어갔는지 확인.

- [ ] **Step 5: Commit**

```bash
F=(docs/js/guam-meeting.js scripts/test_guam_meeting.js)
git add -- "${F[@]}" && git commit -m "feat(guam): 주간회의 공용 계산 모듈 + 시험

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>" -- "${F[@]}"
```

---

### Task 4: 공용 모듈 — PPT 채우기 (회의 PPT 4장 양식)

**Files:**
- Modify: `docs/js/guam-meeting.js` (GM 에 `pptEdits`, `fillPptXml`, `fmtInt`, `fmtPct` 추가)
- Modify: `scripts/test_guam_meeting.js` (PPT 칸 시험 추가)

**Interfaces:**
- Consumes: `model` (Task 3)
- Produces: `GM.pptEdits(model) → [{t, r, c, text, sz, right, header}]`, `GM.fillPptXml(xml, edits) → xml`
  - t 0 = 큰 표(22×29): 행 2 TOTAL, 3 괌, 4~7 괌 묶음, 8 망길라오, 9~12, 13 탈로포포, 14~17, 18~21 하이퐁(빈칸 그대로). 열 시작 5(당월)·13(익월)·21(누계).
  - t 1 = 요약 표(7×25): 행 2 TOTAL, 3 괌, 4 망길라오, 5 탈로포포, 6 하이퐁(빈칸). 열 시작 1·9·17.
  - 머리글: 큰 표 0행 5·13·21열, 요약 표 0행 1·9·17열 = `label.m1`·`label.m2`·`label.ytd`.
  - 숫자 형식(회의 PPT와 같음): 백만원 정수 천 단위 쉼표, 음수 '-', 비율 정수 % (예 `56%`, `-14%`), 값 없으면 '-'.

- [ ] **Step 1: 시험 추가** (test 파일 끝, `console.log` 앞)

```js
const ed = GM.pptEdits(md);
const at = (t, r, c) => (ed.find(e => e.t === t && e.r === r && e.c === c) || {}).text;
assert.strictEqual(at(1, 3, 1), GM.fmtInt(mil(md.v['괌|계'].m1.bud)));           // 요약 괌 당월 목표
assert.strictEqual(at(0, 2, 5), at(0, 3, 5));                                     // TOTAL = 괌
assert.ok(!ed.some(e => e.t === 0 && e.r >= 18) && !ed.some(e => e.t === 1 && e.r === 6));   // 하이퐁 건드리지 않음
assert.strictEqual(GM.fmtPct(0.554), '55%'); assert.strictEqual(GM.fmtPct(-0.137), '-14%'); assert.strictEqual(GM.fmtInt(-3850.4), '-3,850');
```

- [ ] **Step 2: 실패 확인** — `node scripts/test_guam_meeting.js` → `GM.pptEdits is not a function`

- [ ] **Step 3: 구현** (`cols8` 아래, GM 객체에 추가 export)

```js
  const toMil = v => v == null ? null : v * RATE / 1e6;
  function fmtInt(v) { if (v == null || !isFinite(v)) return '-'; const r = Math.round(v); return (r === 0 ? 0 : r).toLocaleString('en-US'); }
  function fmtPct(p) { if (p == null || !isFinite(p)) return '-'; const r = Math.round(p * 100); return (r === 0 ? 0 : r) + '%'; }
  function cellTexts(b) { const c = cols8(b); return [0, 1, 2, 3].map(k => fmtInt(toMil(c[k]))).concat([fmtPct(c[4]), fmtInt(toMil(c[5])), fmtInt(toMil(c[6])), fmtPct(c[7])]); }
  const PPT_ADV = {'0':572,'1':572,'2':572,'3':572,'4':572,'5':572,'6':572,'7':572,'8':582,'9':572,',':256,'.':256,'-':392,'+':500,'%':828};
  function pptSz(t) { for (const sz of [7, 6.5, 6, 5.5]) { let w = 0; for (const ch of t) w += PPT_ADV[ch] || 600; if (w * sz / 1000 <= 25) return Math.round(sz * 100); } return 500; }
  function pptEdits(md) {
    const out = [];
    const put = (t, r, c0s, rk) => { const b = md.v[rk]; [b.m1, b.m2, b.ytd].forEach((blk, bi) => cellTexts(blk).forEach((tx, k) => out.push({ t, r, c: c0s[bi] + k, text: tx, sz: pptSz(tx), right: true }))); };
    const big = [5, 13, 21], small = [1, 9, 17];
    put(0, 2, big, 'TOTAL|계'); put(0, 3, big, '괌|계');
    CATS.forEach(([r], k) => put(0, 4 + k, big, `괌|${r}`));
    put(0, 8, big, '망길라오|계'); CATS.forEach(([r], k) => put(0, 9 + k, big, `망길라오|${r}`));
    put(0, 13, big, '탈로포포|계'); CATS.forEach(([r], k) => put(0, 14 + k, big, `탈로포포|${r}`));
    put(1, 2, small, 'TOTAL|계'); put(1, 3, small, '괌|계'); put(1, 4, small, '망길라오|계'); put(1, 5, small, '탈로포포|계');
    [[0, big], [1, small]].forEach(([t, cs]) => [md.label.m1, md.label.m2, md.label.ytd].forEach((tx, k) => out.push({ t, r: 0, c: cs[k], text: tx, header: true })));
    return out;
  }
```
  그리고 `docs/guam-golf.html` 921~985행의 `setTc`·`fillPptXml`·`xe`(XML 이스케이프)를 그대로 옮겨 `GM.fillPptXml` 로 export(틸로포포 치환 줄 포함). `xe` 가 없으면: `const xe = s => String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');`

- [ ] **Step 4: 시험 통과** — `node scripts/test_guam_meeting.js` → `OK guam-meeting`
- [ ] **Step 5: Commit** — `docs/js/guam-meeting.js scripts/test_guam_meeting.js` ("feat(guam): 주간회의 PPT 채우기(회의 PPT 4장 양식)")

---

### Task 5: 공용 모듈 — 엑셀(수치정리 양식, ExcelJS)

**Files:**
- Modify: `docs/js/guam-meeting.js` (`GM.buildXlsx(ExcelJS, {md, snaps}) → Promise<ArrayBuffer>`)

**Interfaces:**
- Consumes: `model`, 날짜별 값 `snaps = {dates:[ISO…(내림차순)], months:[전월,당월,익월,익익월], otb:(ym, rk, dateIdx)→USD|null, lyOtb:(ym, rk)→USD|null, block:(ym, rk)→{bud, fc, ly}}`
- Produces: 시트 3개
  1. 「주간회의자료 갑지 (보고용)」: B4:C5 '구  분'(병합), D~K 당월 · L~S 익월 · T~AA 누계(머리글 4행 달 이름 병합, 5행 목표·FCST·OTB·比증감·달성률·전년·증감·증감률). 6행~: 합계·괌·회원·홈페이지·여행사·일본·망길라오(+4)·탈로포포(+4)·하이퐁·회원·여행사·F&B(하이퐁 줄 빈칸). 값은 원(USD×1,480), 比증감·달성률·증감·증감률은 수식(`=IFERROR(E6-D6,"")`, `=IFERROR(1+(E6-D6)/ABS(D6),"")`, `=IFERROR(E6-I6,"")`, `=IFERROR((E6-I6)/ABS(I6),"")`). 틀 고정 D6.
  2. 「주간회의자료 상세」: 같은 줄. 달 블록(전월·당월·익월·익익월)마다 목표·FCST·比증감·달성률·[날짜 OTB·증감]×N·전년·증감·증감률·전년 동기간·동기간 증감. 날짜 OTB 증감 = 다음(더 이른) 날짜 대비 수식, 마지막 날짜는 빈칸. 틀 고정 D6.
  3. 「OB (USD)」: 줄 = 달(4개) × (괌 계·회원·홈페이지·여행사·일본), 열 = 날짜마다 TOTAL·망길라오·탈로포포, 값 USD 정수.
- 서식: 글꼴 '대명체 보통' 9pt(줄 이름 8pt), 머리글 7pt 굵게 흰 글씨 · 채움 595959, 괌·골프장 합 줄 채움 F2F2F2, 숫자 `#,##0,,` · 증감 `#,##0,,;[Red]\-#,##0,,` · 비율 `0%;[Red]\-0%;`, 1행에 제목 '괌 해외 실적 현황 — 기준일 M/D' + '단위 : 백만원 (환율 1,480원)', 'B2' 에 '대외비·관리자용'.

- [ ] **Step 1: 구현** — ExcelJS 사용(`wb.addWorksheet`, `ws.getCell(r,c)`, `ws.mergeCells`, `cell.numFmt`, `cell.font`, `cell.fill={type:'pattern',pattern:'solid',fgColor:{argb:'FF595959'}}`, `ws.views=[{state:'frozen',xSplit:3,ySplit:5}]`, 수식 `cell.value={formula:'IFERROR(E6-D6,"")'}`), `wb.xlsx.writeBuffer()` 반환. 열 문자 변환 헬퍼 `colL(n)` 직접 작성.
- [ ] **Step 2: 브라우저에서 확인(Task 6 화면 후)** — 로컬 미리보기에서 `GM.buildXlsx` 결과를 base64 로 받아 저장 → `python3.12 -I` openpyxl 로: 시트 이름 3개, 갑지 괌 당월 목표 셀 값 = model 값×1,480(±1원), 수식 칸이 `=IFERROR(` 로 시작, 상세 날짜 열 수 = 고른 날짜 수.
- [ ] **Step 3: Commit** — `docs/js/guam-meeting.js` ("feat(guam): 주간회의 엑셀(수치정리 양식 3시트)")

---

### Task 6: 새 탭 `docs/guam-golf-weekly.html`

**Files:**
- Create: `docs/guam-golf-weekly.html`
- Modify: `docs/guam-golf.html`, `docs/guam-golf-trend.html`, `docs/guam-golf-pace.html`, `docs/guam-golf-fcst.html`, `docs/guam-golf-jj.html` (메뉴 `<a href="guam-golf-jj.html">…</a>` 뒤에 `<a href="guam-golf-weekly.html">주간회의자료</a>`, 새 탭에선 `class="on"`)

**Interfaces:**
- Consumes: `GM.*`, `data/guam/guam_golf.json`, `guam_golf_meeting.json`, `guam_meeting_targets.json`, 서버 `load_guam_fcst`·`load_guam_fcst_log`(FCST 탭 `api()` 함수와 같은 호출 — `docs/guam-golf-fcst.html` 371~395행 복사)
- 머리·스타일·메뉴·`auth.js`(executive 가드 메타)·`guam-stamp.js`·`guam-table-freeze.js`·`visit-log.js`·`menu-visibility.js` 는 `docs/guam-golf-pace.html` 과 같게(그 파일 상단 1~100행 복사 후 제목·본문 교체). JSON fetch 는 캐시버스터 `?t=Date.now()`.

화면(위→아래):
1. 머리: 제목 '주간회의자료', `guamStamp(stamp, W.extractedAt, W.builtAt)`.
2. 조작줄(한 줄): 기준일 `<select id="sel-day">`(W.dates 내림차순, 'M/D(요일)', 기본 마지막) · 기준월 `<select id="sel-ym">`(기준일 달·다음 달) · 간격 버튼 [일][주] · 요일 버튼 [월][화][수][목][금][토][일](주일 때만 보임, 기본 월) · 날짜 수 버튼(일: 7·14 / 주: 4·8) · 단위 [백만원][USD] · 버튼 「엑셀 받기」「PPT 받기」.
3. 표 ① 요약: 줄 TOTAL·괌·망길라오·탈로포포·하이퐁('-'), 열 3블록×8(회의 PPT 위 표와 같은 머리글). 숫자 = `GM.cols8`, 단위 전환(백만원 정수 / USD 정수), 비율 정수 %. 음수 빨강(`class="down"`).
4. 표 ② 상세: 괌(합·4묶음)·망길라오(합·4)·탈로포포(합·4)·하이퐁(회원·여행사·F&B '-').
5. 표 ③ 날짜별 OTB: 달 블록(전월·당월·익월·익익월)마다 열 = [목표·FCST] + 고른 날짜(`GM.dateList`)별 [OTB·증감(다음 날짜 대비)] + [전년 동기간·증감]. 날짜 머리글은 `<button data-day="i">` — 누르면 기준일 = 그 날짜(전체 다시 그림). 기준일 열은 굵게.
6. 읽는 법(작은 글씨 아님, 13px): 묶음 규칙·FCST 규칙·지난 날짜는 지금 자료로 다시 계산·저장 FCST 기록은 12/11부터·누계 목표(26년 연간 목표/27년 월 목표 합)·마감월은 예약 기준(회의 마감 기준과 소폭 차이).

상태 `S = {day: W.dates.length-1, ym, mode:'day', weekday:1, nDay:7, nWeek:8, cur:'KRW'}` · `render()` 가 `GM.accFromDaily({D,W,LOGBY,SAVED,tree,i:S.day})` → `GM.model` → 표 3개.
PPT 받기: JSZip(CDN 3.10.1) → `data/guam/guam_meeting_template.pptx?v=날짜` → `ppt/slides/slide*.xml` 중 표가 있는 슬라이드 XML 에 `GM.fillPptXml(xml, GM.pptEdits(md))` → 파일명 `괌_주간회의_${md.label.m1}_${기준일}.pptx`.
엑셀 받기: ExcelJS(CDN 4.4.0) 지연 로드 → `GM.buildXlsx` → `괌_주간회의자료_${기준일}.xlsx`.

- [ ] **Step 1: 페이지 작성**(위 구성)·메뉴 링크 5곳
- [ ] **Step 2: 로컬 확인** — `.claude/launch.json` 의 docs 서버(8791 docs-server-alt) 미리보기, localStorage 가짜 토큰(`btoa(JSON.stringify({exp:Date.now()/1000+3600, role:'admin'}))+'.local'`, `gsn_auth_user`)으로 열어:
  - 표 ① 괌 12월(기준일 최신) 목표·OTB·전년이 메인 탭 숫자와 같음
  - 기준일 12/18 → 괌 12월 목표 945·전년 607·OTB 479±5(백만원)
  - 주/금요일/4 → 날짜 머리글 4개가 모두 금요일, 날짜 머리글 클릭 → 기준일 바뀜
  - 콘솔 오류 없음
- [ ] **Step 3: PPT·엑셀 확인** — 브라우저에서 만든 파일을 base64 로 받아 저장(또는 로컬 수신 서버) → PPT 는 python-pptx 로 칸 글자 대조 + PowerPoint(osascript)로 PDF→PNG 그림 확인(글자 세로로 쌓임·넘침 없음). 엑셀은 Task 5 Step 2.
- [ ] **Step 4: Commit** — 새 페이지·메뉴 5곳 ("feat(guam): 주간회의자료 탭")

---

### Task 7: 메인 탭 「주간회의 PPT 받기」 통일

**Files:**
- Modify: `docs/guam-golf.html` (`pptEdits`~`downloadPpt` 921~1003행 부근, `<script src="./js/guam-meeting.js">` 추가)
- Delete: `docs/data/guam/guam_weekly_template.pptx`

- [ ] **Step 1:** `downloadPpt` 가 `const md = GM.model({D, T, acc: GM.accFromMain({D, fcOne}), viewYm: S.ym, asOfLabel: D.asOf})` → `GM.pptEdits(md)` → 새 양식(`guam_meeting_template.pptx`) → `GM.fillPptXml`. `T` 는 `data/guam/guam_meeting_targets.json` fetch(실패 시 null → 누계 목표 '-'). 옛 `pptMonth`·`pptMtd`·`pptBlock`·`pptEdits`·`setTc`·`fillPptXml` 삭제. 버튼 옆 안내 문구: '회의 PPT 4장 양식(당월·익월·누계)'.
- [ ] **Step 2:** `git rm docs/data/guam/guam_weekly_template.pptx`, 다른 곳에서 안 쓰는지 `grep -rn guam_weekly_template docs scripts` 로 확인(0건).
- [ ] **Step 3: 확인** — 메인 탭에서 PPT 받기 → 새 탭(기준일 최신·같은 달) PPT 와 숫자 칸이 같음(초안 없는 상태).
- [ ] **Step 4: Commit** — `docs/guam-golf.html` + 삭제 ("feat(guam): 메인 탭 주간회의 PPT 새 양식으로 통일")

---

### Task 8: 배포·라이브 확인·기록

- [ ] **Step 1:** 전체 시험: `node scripts/test_guam_meeting.js` · `python3.12 scripts/check_guam_meeting.py` (실제 docs/data 로)
- [ ] **Step 2:** 출처 표현 스윕: `grep -n -E "출처|주간보고|발췌|PDF|원본|이미지화" docs/guam-golf-weekly.html docs/js/guam-meeting.js` → 0건
- [ ] **Step 3:** 데이터 생성·배포: `FORCE=1 bash scripts/sync_guam_dashboard.sh` (빌드 + 데이터 커밋 + git_safe push — 앞선 기능 커밋도 같이 올라감). 그 뒤 `git log origin/main --oneline -8` 로 기능 커밋이 올라갔는지 확인, 안 올라갔으면 `git pull --no-rebase origin main && git push origin HEAD:main`.
- [ ] **Step 4:** `gh run list` 로 배포 run 찾아 `gh run watch <id> --exit-status`, 라이브 확인: `curl -s https://cksals00-ai.github.io/gs_daily_trend_news_public_temp/guam-golf-weekly.html | grep -c GM.model` ≥1, `…/data/guam/guam_golf_meeting.json` 의 `dates[-1]` = 오늘 자료일, `…/data/guam/guam_meeting_template.pptx` HTTP 200.
- [ ] **Step 5:** 기록 — 메모리 `guam-golf-dashboard-live.md` 에 탭·자료·규칙 요약 한 단락, 인수인계 `.claude/handoff/guam-golf-handoff.md` 에 같은 내용(파일·규칙·검증 숫자).
