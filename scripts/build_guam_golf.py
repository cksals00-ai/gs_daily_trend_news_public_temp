#!/usr/bin/env python3
"""괌 골프 On Book·FCST — 매일 화면 데이터와 엑셀 생성 (docs/guam-golf.html 용)

입력 (가장 최근 날짜 폴더 — 괌 예약 내보내기를 받아 만든 폴더):
  ~/Documents/SONO_GUAM_DB/05_analysis/daily_partner/YYYY-MM-DD/
     예약원본/bookings_*.xlsx   골프매니저 예약 내보내기(2개월 단위 3개, 개인정보 포함 → 집계만 사용)
     bookings.sqlite             예약 이력(2020-07~): 전년 마감·전년 같은 시점 온북·전일/전주 재구성
     2027_괌_사업계획_비공개.json 27년 월별 목표(USD 센트)
  data/guam/onbook_template.xlsx  DAILY ON BOOK STATUS 양식(개인정보 없는 경량판 — 목표·전년·전주 고정값 포함)

출력:
  docs/data/guam/괌_DAILY_ON_BOOK_STATUS.xlsx  매일 갱신 엑셀(양식 그대로, '집계' 시트만 그날 자료로 교체)
  docs/data/guam/guam_golf.json                 화면 데이터 — 엑셀과 같은 행·같은 수식으로 계산(숫자 일치)
  docs/data/guam/snapshots/YYYY-MM-DD.json      그날 온북 스냅샷(전일·전주 추이 누적)

규칙
  실적(온북)  = 취소 제외 예약(체크인 + 남은 예약), 골프장만 — 엑셀 '2026 Actual' 과 같음
  목표·전년    = 엑셀 양식 고정값(12~2월). 양식에 없는 3~12월은 목표=27년 사업계획, 전년=예약 이력 마감(취소·노쇼 제외)
  FCST 추천   = 실적(온북) × 전년 같은 시점 배수(전년 마감 ÷ 전년 같은 날 온북), 카테고리·골프장별 — 주간회의 방식
  전일·전주   = 예약 생성일·취소일로 하루 전·7일 전 온북을 재구성해 비교
"""
import argparse
import json
import re
import sqlite3
import sys
from collections import defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path

import openpyxl

sys.path.insert(0, str(Path(__file__).resolve().parent))
import build_guam_onbook_excel as B  # noqa: E402

REPO = Path(__file__).resolve().parents[1]
SRC_ROOT = Path.home() / 'Documents' / 'SONO_GUAM_DB' / '05_analysis' / 'daily_partner'
TEMPLATE = REPO / 'data' / 'guam' / 'onbook_template.xlsx'
OUT_DIR = REPO / 'docs' / 'data' / 'guam'
XLSX_NAME = '괌_DAILY_ON_BOOK_STATUS.xlsx'

COURSES = {'망길라오': 'Sono Felice Country Club Mangilao', '탈로포포': 'Sono Felice Country Club Talofofo'}
SHEETS = {'2026-09': 'Sep', '2026-10': 'Oct', '2026-11': 'Nov', '2026-12': 'Dec', '2027-01': 'Jan_2027', '2027-02': 'Feb_2027'}
VIEW_MONTHS = ['2026-12'] + [f'2027-{m:02d}' for m in range(1, 13)]
ROWS = range(11, 64)
# 망길라오 / 탈로포포 열: 목표 PAX·REV, 실적 PAX·REV, 전년 PAX·REV
COLS = {'망길라오': dict(bp='L', br='M', ap='N', ar='P', lp='AG', lr='AH'),
        '탈로포포': dict(bp='V', br='W', ap='X', ar='Z', lp='AK', lr='AL')}
# FCST 배수를 잡는 카테고리 행
CAT_ROWS = (16, 21, 22, 40, 47, 58, 61)
CAT_NAME = {16: '한국 회원', 21: '한국 개인', 22: '한국 여행사', 40: '일본 개인', 47: '일본 여행사', 58: '기타', 61: '현지'}
MIN_LY_OTB_PAX = 20


# ── 원본 읽기 ──────────────────────────────────────────────────────────────
def latest_dir(root: Path):
    days = sorted((p for p in root.glob('20??-??-??') if (p / '예약원본').is_dir()), key=lambda p: p.name, reverse=True)
    return days[0] if days else None


def _truth(x):
    return str(x).strip().lower() in ('1', 'true', 'yes', 'y')


def _dt(x):
    if isinstance(x, datetime):
        return x
    if isinstance(x, date):
        return datetime(x.year, x.month, x.day)
    s = str(x or '').strip().replace('T', ' ')
    if not s:
        return None
    for fmt in ('%Y-%m-%d %H:%M:%S', '%Y-%m-%d %H:%M', '%Y-%m-%d', '%Y/%m/%d %H:%M:%S'):
        try:
            return datetime.strptime(s[:19], fmt)
        except ValueError:
            pass
    return None


CLASSIFY_FIELDS = ('Nationality', 'typeName', "It's agency")


def export_rows(day_dir: Path, keep):
    """예약 내보내기 → 취소 제외 행 (엑셀 raw data 와 같은 대상). Channel 은 엑셀 규칙으로 채운다."""
    out = []
    for p in sorted((day_dir / '예약원본').glob('bookings_*.xlsx')):
        ws = openpyxl.load_workbook(p, read_only=True).worksheets[0]
        it = ws.iter_rows(values_only=True)
        hdr = [str(h).strip() if h is not None else '' for h in next(it)]
        ix = {h: i for i, h in enumerate(hdr) if h}
        for r in it:
            g = lambda k: r[ix[k]] if k in ix and ix[k] < len(r) else None
            if g('Id') in (None, '') or _truth(g('Cancelled')):
                continue
            row = {k: g(k) for k in ('Id', 'Start date', 'Total', *B.KEY_FIELDS, *CLASSIFY_FIELDS)}
            if not row.get('Channel'):
                row['Channel'] = B.classify_channel(row, keep)
            out.append(row)
    return out


def db_rows(db_path: Path, months, keep):
    """예약 이력에서 필요한 달의 골프장 예약 — 날짜·상태 포함."""
    db = sqlite3.connect(f'file:{db_path}?mode=ro', uri=True)
    heads = {m: json.loads(h) for m, h in db.execute('select month, headers_json from source_files')}
    try:
        heads.update({m: json.loads(h) for m, h in db.execute('select month, headers_json from refresh_sources')})
    except sqlite3.Error:
        pass
    q = 'select month, venue, cancelled, total, cells_json from bookings where month in (%s)' % ','.join('?' * len(months))
    out = []
    for mo, venue, cancelled, total, cells in db.execute(q, list(months)):
        if venue not in COURSES.values():
            continue
        hdr = heads.get(mo) or heads[max(heads)]
        r = dict(zip(hdr, json.loads(cells)))
        out.append({
            'ym': mo, 'Start date': _dt(r.get('Start date')), 'Total': total if total is not None else r.get('Total'),
            'resourceTypeName': venue, 'clientName': r.get('clientName'), 'Channel': r.get('Channel'),
            'clientGroupName': r.get('clientGroupName'), 'cancelled': bool(cancelled),
            'created': _dt(r.get('Creation date')), 'cancelled_at': _dt(r.get('Cancellation date')),
            'no_show': _truth(r.get('No show')), 'check_in': _truth(r.get('Check in')), 'Id': 1,
            **{k: r.get(k) for k in CLASSIFY_FIELDS},
        })
        if not out[-1]['Channel']:
            out[-1]['Channel'] = B.classify_channel(out[-1], keep)
    db.close()
    return out


def active_at(r, t: datetime):
    """t 시점에 살아 있던 예약인가 (생성됨 & 아직 취소 안 됨)."""
    if r['created'] is None or r['created'] > t:
        return False
    if r['cancelled']:
        return r['cancelled_at'] is not None and r['cancelled_at'] > t
    return True


# ── 엑셀 양식 계산기 (엑셀과 같은 결과) ──────────────────────────────────────
def _cells(arg):
    arg = arg.replace('$', '')
    if ':' in arg:
        a, b = arg.split(':')
        ca, ra = re.match(r'([A-Z]+)(\d+)', a).groups()
        cb, rb = re.match(r'([A-Z]+)(\d+)', b).groups()
        assert ca == cb, arg
        return [f'{ca}{i}' for i in range(int(ra), int(rb) + 1)]
    return [arg]


class SheetCalc:
    """한 달 시트의 행 값 계산. agg 를 바꿔 끼우면 다른 시점(전년·전일)도 같은 식으로 계산."""

    def __init__(self, ws, month_no, agg, statics=True):
        self.ws, self.month_no, self.agg, self.statics = ws, month_no, agg, statics
        self.memo = {}

    def __call__(self, coord):
        if coord in self.memo:
            return self.memo[coord]
        v = self.ws[coord].value
        if isinstance(v, str) and v.startswith('='):
            if 'SUMIFS' in v:
                B._CELLVAL.clear()
                B._CELLVAL.update({'A2': self.month_no, 'B2': COURSES['망길라오'], 'B3': COURSES['탈로포포']})
                out = B.sumifs_eval(v, self.agg)
            elif v.startswith('=SUM(') and v.endswith(')'):
                out = sum((self(c) or 0) for a in B._split_top(v[5:-1]) for c in _cells(a))
            elif re.fullmatch(r'=\$?[A-Z]+\$?\d+', v):
                out = self(v[1:].replace('$', ''))
            else:
                raise ValueError(f'지원하지 않는 수식 {self.ws.title}!{coord}: {v}')
        elif isinstance(v, (int, float)) and not isinstance(v, bool):
            out = float(v) if self.statics else None
        else:
            out = None
        self.memo[coord] = out
        return out


def row_meta(ws):
    """행 이름·단계·부모·원본 기준(엑셀 N열 수식에서)."""
    meta, parent = {}, {}
    for r in ROWS:
        f = ws[f'N{r}'].value
        if isinstance(f, str) and f.startswith('=SUM('):
            for a in B._split_top(f[5:-1]):
                for c in _cells(a):
                    parent.setdefault(int(re.sub(r'[A-Z]', '', c)), r)
    for r in ROWS:
        d, e = ws.cell(r, 4).value, ws.cell(r, 5).value
        label = str(d or e or '').strip()
        f = ws[f'N{r}'].value or ''
        crit = None
        m = re.search(r"'집계'!\$(C|D|E):\$\w,\"([^\"]+)\"", f) if isinstance(f, str) else None
        if m:
            crit = {'C': '거래처', 'D': '채널', 'E': '그룹'}[m.group(1)] + ' = ' + m.group(2)
        meta[r] = {'row': r, 'label': label, 'level': 1 if d else 2, 'parent': parent.get(r), 'criteria': crit}
    meta[14]['dup'] = True  # 엑셀의 두 번째 OUT BOUND(12행과 같은 값)
    return meta


def agg_of(rows, keep, pred=lambda r: True):
    sel = [r for r in rows if pred(r)]
    agg, _ = B.aggregate(sel, keep)
    return agg


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--src-root', type=Path, default=SRC_ROOT)
    ap.add_argument('--day', help='YYYY-MM-DD (기본: 가장 최근 폴더)')
    ap.add_argument('--template', type=Path, default=TEMPLATE)
    ap.add_argument('--out-dir', type=Path, default=OUT_DIR)
    a = ap.parse_args()

    day_dir = (a.src_root / a.day) if a.day else latest_dir(a.src_root)
    if not day_dir or not day_dir.is_dir():
        raise SystemExit(f'날짜 폴더 없음: {a.src_root}')
    as_of = date.fromisoformat(day_dir.name)
    srcs = sorted((day_dir / '예약원본').glob('bookings_*.xlsx'))
    extracted = max(datetime.fromtimestamp(p.stat().st_mtime) for p in srcs)
    print(f'[guam] 기준일 {as_of} · 내보내기 {len(srcs)}개 · 추출 {extracted:%Y-%m-%d %H:%M}')

    wbf = openpyxl.load_workbook(a.template)
    keep = B.referenced_clients(wbf)

    # 1) 엑셀 — 양식 그대로, 집계만 오늘 자료
    rows_x = export_rows(day_dir, keep)
    yms_x = {f"{r['Start date'].year}-{r['Start date'].month:02d}" for r in rows_x if isinstance(r['Start date'], datetime)}
    a.out_dir.mkdir(parents=True, exist_ok=True)
    agg_x = B.build(a.template, a.out_dir / XLSX_NAME, rows=rows_x, as_of=f'{as_of} (예약 추출 {extracted:%m/%d %H:%M})')

    # 2) 예약 이력: 전년 달 + 올해 달
    def ym_add(ym, k):
        y, m = map(int, ym.split('-'))
        t = y * 12 + (m - 1) + k
        return f'{t // 12}-{t % 12 + 1:02d}'
    ly_months = sorted({ym_add(m, -12) for m in VIEW_MONTHS})
    cur_months = sorted({r_ym for r_ym in VIEW_MONTHS})
    hist = db_rows(day_dir / 'bookings.sqlite', set(ly_months) | set(cur_months), keep)
    cut = lambda d: datetime(d.year, d.month, d.day, 23, 59, 59)
    t_ly = cut(as_of.replace(year=as_of.year - 1))
    t_d1, t_d7 = cut(as_of - timedelta(days=1)), cut(as_of - timedelta(days=7))
    t_now = cut(as_of)
    print(f'[guam] 예약 이력 {len(hist):,}행 · 전년 같은 시점 {t_ly:%Y-%m-%d} · 전일 {t_d1:%m/%d} · 전주 {t_d7:%m/%d}')

    by_ym = defaultdict(list)
    for r in hist:
        by_ym[r['ym']].append(r)

    # 3) 달별·골프장별 행 계산
    feb = wbf['Feb_2027']
    meta = row_meta(wbf['Dec'])
    plan_path = day_dir / '2027_괌_사업계획_비공개.json'
    plan = json.loads(plan_path.read_text(encoding='utf-8'))['monthly'] if plan_path.exists() else {}
    out_rows, mult_rows, status = [], [], {}

    for ym in VIEW_MONTHS:
        y, m = map(int, ym.split('-'))
        sheet = SHEETS.get(ym)
        ws = wbf[sheet] if sheet else feb
        ly_ym = ym_add(ym, -12)
        has_book = ym in yms_x
        status[ym] = '엑셀 양식' if sheet else ('예약 자료' if has_book else '예약 자료 없음')
        cur = SheetCalc(ws, m, agg_x if has_book else {}, statics=bool(sheet))
        ly_rows = by_ym.get(ly_ym, [])
        ly_final = SheetCalc(feb, m, agg_of(ly_rows, keep, lambda r: not r['cancelled'] and not r['no_show']), statics=False)
        ly_otb = SheetCalc(feb, m, agg_of(ly_rows, keep, lambda r: active_at(r, t_ly)), statics=False)
        hr = by_ym.get(ym, [])
        d1 = SheetCalc(feb, m, agg_of(hr, keep, lambda r: active_at(r, t_d1)), statics=False)
        d7 = SheetCalc(feb, m, agg_of(hr, keep, lambda r: active_at(r, t_d7)), statics=False)
        now = SheetCalc(feb, m, agg_of(hr, keep, lambda r: active_at(r, t_now)), statics=False)
        chk = SheetCalc(feb, m, agg_of(hr, keep, lambda r: not r['cancelled'] and r['check_in']), statics=False)
        # 누계(이번 달 1일~어제 이용분, 노쇼 제외) · 전년 같은 기간 — 주간회의 '당월 누계'
        is_cur = ym == f'{as_of.year}-{as_of.month:02d}'
        mtd_end, ly_mtd_end = t_d1, cut((as_of - timedelta(days=1)).replace(year=as_of.year - 1))
        mtd = SheetCalc(feb, m, agg_of(hr, keep, lambda r: not r['cancelled'] and not r['no_show'] and r['Start date'] and r['Start date'] <= mtd_end), statics=False) if is_cur else None
        ly_mtd = SheetCalc(feb, m, agg_of(ly_rows, keep, lambda r: not r['cancelled'] and not r['no_show'] and r['Start date'] and r['Start date'] <= ly_mtd_end), statics=False) if is_cur else None
        pc = plan.get(ym, {})

        for course, C in COLS.items():
            # 카테고리 배수
            mults = {}
            for cr in CAT_ROWS + (12,):
                lo_p, lo_r = ly_otb(f"{C['ap']}{cr}") or 0, ly_otb(f"{C['ar']}{cr}") or 0
                lf_p, lf_r = ly_final(f"{C['ap']}{cr}") or 0, ly_final(f"{C['ar']}{cr}") or 0
                ok = lo_p >= MIN_LY_OTB_PAX and lo_r > 0
                mults[cr] = {'pax': lf_p / lo_p if ok else None, 'rev': lf_r / lo_r if ok else None,
                             'lyOtbPax': lo_p, 'lyOtbRev': round(lo_r, 2), 'lyFinalPax': lf_p, 'lyFinalRev': round(lf_r, 2)}
            base = mults[12] if mults[12]['rev'] else {'pax': 1.0, 'rev': 1.0}
            for cr in CAT_ROWS:
                mm = mults[cr]
                used = mm if mm['rev'] else base
                mult_rows.append({'month': ym, 'course': course, 'row': cr, 'category': CAT_NAME[cr],
                                  'paxMult': round(used['pax'], 4), 'revMult': round(used['rev'], 4),
                                  'fallback': None if mm['rev'] else '전년 같은 시점 온북이 적어 아웃바운드 전체 배수 사용',
                                  **{k: mm[k] for k in ('lyOtbPax', 'lyOtbRev', 'lyFinalPax', 'lyFinalRev')}})
            mult_of = {}
            for r in ROWS:
                anc = r
                while anc and anc not in CAT_ROWS:
                    anc = meta[anc]['parent']
                mult_of[r] = anc

            for r in ROWS:
                mt = meta[r]
                act_p, act_r = cur(f"{C['ap']}{r}"), cur(f"{C['ar']}{r}")
                if sheet:
                    bud_p, bud_r = cur(f"{C['bp']}{r}"), cur(f"{C['br']}{r}")
                    ly_p, ly_r = cur(f"{C['lp']}{r}"), cur(f"{C['lr']}{r}")
                    ly_src = '엑셀 양식'
                else:
                    bud_p, bud_r = None, None
                    pk = {11: 'play', 12: 'outbound', 14: 'outbound', 16: 'member', 21: 'direct', 22: 'agency'}.get(r)
                    cp = pc.get(course, {})
                    if pk and pk in cp:
                        bud_r = cp[pk] / 100.0
                    elif r == 15 and all(k in cp for k in ('member', 'agency', 'direct')):
                        bud_r = (cp['member'] + cp['agency'] + cp['direct']) / 100.0
                    elif r in (13, 61) and 'play' in cp and 'outbound' in cp:
                        bud_r = (cp['play'] - cp['outbound']) / 100.0
                    ly_p, ly_r = ly_final(f"{C['ap']}{r}"), ly_final(f"{C['ar']}{r}")
                    ly_src = '예약 이력 마감'
                cat = mult_of[r]
                fc_p = fc_r = None
                if act_p is not None and cat:
                    mu = next(x for x in mult_rows if x['month'] == ym and x['course'] == course and x['row'] == cat)
                    fc_p, fc_r = act_p * mu['paxMult'], act_r * mu['revMult']
                out_rows.append({
                    'month': ym, 'course': course, 'row': r,
                    'budgetPax': bud_p, 'budgetRev': bud_r,
                    'actPax': act_p, 'actRev': act_r,
                    'checkinPax': chk(f"{C['ap']}{r}") if has_book else None, 'checkinRev': chk(f"{C['ar']}{r}") if has_book else None,
                    'lyPax': ly_p, 'lyRev': ly_r, 'lySource': ly_src,
                    'lyOtbPax': ly_otb(f"{C['ap']}{r}"), 'lyOtbRev': ly_otb(f"{C['ar']}{r}"),
                    'fcstPax': fc_p, 'fcstRev': fc_r, 'fcstCategory': CAT_NAME.get(cat),
                    'd1Pax': d1(f"{C['ap']}{r}") if has_book else None, 'd1Rev': d1(f"{C['ar']}{r}") if has_book else None,
                    'd7Pax': d7(f"{C['ap']}{r}") if has_book else None, 'd7Rev': d7(f"{C['ar']}{r}") if has_book else None,
                    'histNowPax': now(f"{C['ap']}{r}") if has_book else None, 'histNowRev': now(f"{C['ar']}{r}") if has_book else None,
                    'mtdPax': mtd(f"{C['ap']}{r}") if mtd else None, 'mtdRev': mtd(f"{C['ar']}{r}") if mtd else None,
                    'lyMtdPax': ly_mtd(f"{C['ap']}{r}") if ly_mtd else None, 'lyMtdRev': ly_mtd(f"{C['ar']}{r}") if ly_mtd else None,
                })

    # 합계 행(카테고리보다 위)은 FCST = 하위 FCST 합 — 엑셀 소계 식과 같은 구성
    idx = {(x['month'], x['course'], x['row']): x for x in out_rows}
    def add(*xs):
        return None if any(v is None for v in xs) else sum(xs)
    for ym in VIEW_MONTHS:
        for course in COLS:
            g = lambda r: idx[(ym, course, r)]
            for k in ('fcstPax', 'fcstRev'):
                g(15)[k] = add(g(16)[k], g(21)[k], g(22)[k])
                g(39)[k] = add(g(40)[k], g(47)[k])
                g(12)[k] = add(g(15)[k], g(39)[k], g(58)[k])
                g(14)[k] = g(12)[k]
                g(13)[k] = g(61)[k]
                g(11)[k] = add(g(12)[k], g(13)[k])

    for x in out_rows:
        for k, v in list(x.items()):
            if v is None:
                del x[k]
            elif isinstance(v, float):
                x[k] = round(v, 2)

    data = {
        'asOf': str(as_of), 'extractedAt': f'{extracted:%Y-%m-%d %H:%M}',
        'months': VIEW_MONTHS, 'monthStatus': status,
        'rowsMeta': [meta[r] for r in ROWS], 'rows': out_rows, 'multipliers': mult_rows,
        'rules': {
            'actual': '실적(온북) = 취소 제외 예약(체크인 + 남은 예약), 골프장만 — 엑셀 2026 Actual 과 같은 수식',
            'fcst': 'FCST 추천 = 실적(온북) × 전년 같은 시점 배수(전년 마감 ÷ 전년 같은 날 온북), 카테고리·골프장별',
            'ly': '전년 = 엑셀 양식 값(12~2월) · 3월 이후는 예약 이력의 전년 마감(취소·노쇼 제외)',
            'budget': '목표 = 엑셀 양식(12~2월) · 3월 이후는 27년 사업계획(매출만)',
            'dod': f'전일·전주 = 예약 생성·취소 시각으로 {t_d1:%m/%d}·{t_d7:%m/%d} 마감 온북을 다시 만든 값',
        },
        'excel': XLSX_NAME,
        'mtdThrough': str(as_of - timedelta(days=1)),
    }
    fill_last_week(a.out_dir / XLSX_NAME, idx, t_d7)
    (a.out_dir / 'guam_golf.json').write_text(json.dumps(data, ensure_ascii=False, separators=(',', ':')), encoding='utf-8')
    snap_dir = a.src_root.parent / 'gs_snapshots'
    snap_dir.mkdir(parents=True, exist_ok=True)
    snap = {'asOf': str(as_of), 'extractedAt': data['extractedAt'],
            'rows': [{k: x.get(k) for k in ('month', 'course', 'row', 'actPax', 'actRev')} for x in out_rows if x.get('actPax') is not None]}
    (snap_dir / f'{as_of}.json').write_text(json.dumps(snap, ensure_ascii=False, separators=(',', ':')), encoding='utf-8')
    print(f'[guam] 화면 데이터 {len(out_rows)}행 · 배수 {len(mult_rows)}개 · 스냅샷 {as_of}')
    return 0


def fill_last_week(xlsx, idx, t_d7):
    """엑셀 'Last Week' 칸(AY·BA 망길라오, BC·BE 탈로포포)과 비중 칸을 7일 전 온북으로 채운다.
    원래 사람이 일주일 전 숫자를 붙여 넣던 칸 — vs. Yesterday(T·U·AD·AE) 수식이 이 값을 뺀다."""
    wb = openpyxl.load_workbook(xlsx)
    for ym, sheet in SHEETS.items():
        if sheet not in wb.sheetnames or (ym, '망길라오', 11) not in idx:
            continue
        ws = wb[sheet]
        for course, (cp, cs, cr, crs) in {'망길라오': ('AY', 'AZ', 'BA', 'BB'), '탈로포포': ('BC', 'BD', 'BE', 'BF')}.items():
            base = idx.get((ym, course, 12), {})
            bp, br = base.get('d7Pax'), base.get('d7Rev')
            if bp is None:
                continue
            for r in ROWS:
                x = idx.get((ym, course, r), {})
                p, v = x.get('d7Pax'), x.get('d7Rev')
                if p is None or ws[f'{cp}{r}'].value is None and r == 59:
                    continue
                ws[f'{cp}{r}'] = round(p)
                ws[f'{cr}{r}'] = round(v, 2)
                ws[f'{cs}{r}'] = (p / bp) if bp else 0
                ws[f'{crs}{r}'] = (v / br) if br else 0
        ws['AY6'] = f'Last Week = {t_d7:%m/%d} 마감 온북 (예약 생성·취소 시각으로 재구성)'
    wb.calculation.fullCalcOnLoad = True
    wb.save(xlsx)


if __name__ == '__main__':
    sys.exit(main())
