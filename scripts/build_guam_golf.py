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
VIEW_MONTHS = [f'{y}-{m:02d}' for y in (2026, 2027) for m in range(1, 13)]
TREND_DAYS = 43          # 일별 추이: 오늘 포함 43일(하루 끝 온북) — 추이 화면은 최근 7·14일, 예약 비교 기준일은 6주 전까지 고를 수 있게 (2026-12-15)
DAILY_NAME = 'guam_golf_daily.json'
# 화면·엑셀 공통 한글 행 이름 (엑셀 양식 영문 → 한글)
ROW_KO = {
    'TOTAL': '합계', 'OUT BOUND': '아웃바운드', 'LOCAL': '현지', 'KR': '한국', 'SONO MEMBER': '소노 회원', 'Sono Member': '소노 회원 (개인)',
    'HANA TOUR': '하나투어', 'SONO STATION': '소노 스테이션', 'J&J MEMBER': 'J&J 회원', 'INDIVIDUAL': '개인', 'AGENCY': '여행사',
    'J&J': 'J&J (이전 거래처명)', 'JP': '일본', 'Website': '홈페이지', 'OTHERS': '기타', 'OTHERS INDIVIDUAL': '기타 개인',
    'OTHERS AGENCY': '기타 여행사', 'MILITARY': '군인', 'GROUP': '단체', 'GUAM MATE': '괌메이트', 'FIRST TOUR': 'FIRST TOUR (하나투어)',
    'GUAMJOA TOUR': '괌조아', 'DAEKUN TOUR': '대근투어', 'J&J HOMESHOPPING': 'J&J 홈쇼핑', 'TOURLINKS': '투어링스'}
# 64행~ = 양식에 덧붙인 한국 여행사(scripts/guam_template_add_agencies.py) — 화면·엑셀 순서는 한국 여행사 바로 뒤
EXTRA_AGENCY_ROWS = (64, 65, 66, 67)   # 64 괌조아 · 65 대근투어 · 66 J&J 홈쇼핑 · 67 투어링스
ROWS = [*range(11, 39), *EXTRA_AGENCY_ROWS, *range(39, 64)]
# 망길라오 / 탈로포포 열: 목표 PAX·REV, 실적 PAX·REV, 전년 PAX·REV
COLS = {'망길라오': dict(bp='L', br='M', ap='N', ar='P', lp='AG', lr='AH'),
        '탈로포포': dict(bp='V', br='W', ap='X', ar='Z', lp='AK', lr='AL')}
# FCST 배수를 잡는 카테고리 행
CAT_ROWS = (16, 21, 22, 40, 47, 58, 61)
CAT_NAME = {16: '한국 회원', 21: '한국 개인', 22: '한국 여행사', 40: '일본 개인', 47: '일본 여행사', 58: '기타', 61: '현지'}
MIN_LY_OTB_PAX = 20
# 거래처별 월별 표 — 실무에서 부르는 거래처 묶음(엑셀 양식 행 기준). 숫자로 확인한 묶음:
#   모두투어 = LT GUAM CORPORATION (E&F) · 퍼스트투어 = FIRST TOUR + LAND STAR TRAVEL · J&J = J&J Marketing(2026 B2B) + 이전 J&J
PARTNER_GROUPS = [
    ('한국 여행사', '퍼스트투어 (FIRST TOUR + LAND STAR)', (37, 36)),
    ('한국 여행사', 'J&J (2026 B2B + 이전 거래처명)', (31,)),
    ('한국 여행사', 'J&J 홈쇼핑', (66,)),
    ('한국 여행사', '모두투어 (E&F)', (24,)),
    ('한국 여행사', 'TOTO BOOKING', (33,)),
    ('한국 여행사', 'NEW TTS TOUR', (26,)),
    ('한국 여행사', 'LAND GOOD TOUR (LGT)', (32,)),
    ('한국 여행사', '괌메이트', (25,)),
    ('한국 여행사', 'LKD TOUR', (29,)),
    ('한국 여행사', '괌조아 (GUAMJOA TOUR)', (64,)),
    ('한국 여행사', '대근투어 (DAEKUN TOUR)', (65,)),
    ('한국 여행사', '투어링스 (TOURLINKS)', (67,)),
    ('한국 여행사', '그 밖의 한국 여행사', (27, 28, 30, 34, 35, 38)),
    ('한국 회원', 'J&J 회원', (20,)),
    ('한국 회원', '소노 회원 (개인)', (17, 18, 19)),
    ('한국 개인', '한국 개인', (21,)),
    ('일본 여행사', 'HIS', (48,)),
    ('일본 여행사', 'Lam Lam Tour', (51,)),
    ('일본 여행사', 'VELTRA', (55,)),
    ('일본 여행사', 'PIH', (54,)),
    ('일본 여행사', 'HTM', (49,)),
    ('일본 여행사', 'GUAM TOUR', (52,)),
    ('일본 여행사', 'Ken Travel', (50,)),
    ('일본 여행사', '그 밖의 일본 여행사', (53, 56, 57)),
    ('일본 개인', '일본 홈페이지', (41,)),
    ('일본 개인', 'GORA', (42,)),
    ('일본 개인', '그 밖의 일본 개인', (43, 44, 45, 46)),
    ('기타', '기타 여행사 (그린휴 등)', (60,)),
    ('기타', '기타 개인', (59,)),
    ('현지', '현지', (62,)),
    ('현지', '군인', (63,)),
]
PM_BACK, PM_AHEAD = 3, 2          # 거래처별 월별: 지난 3개월 + 이번 달 + 다음 2개월
MERGE_ROWS = {31: (23,)}           # J&J: 이전 거래처명(23행) → 2026 B2B(31행)에 합쳐 한 줄로 (사용자 지시 2026-12-09)
MERGED_KO = {31: 'J&J (2026 B2B + 이전 거래처명)'}
ALLOC_PARENTS = (22, 40, 47)       # 거래처 목표 배분: 엑셀 양식에 거래처 목표가 없는 구분(한국 여행사·일본 개인·일본 여행사)
SORT_PARENTS = (22, 47)            # 여행사 거래처는 실적(매출) 큰 순 (사용자 지시 2026-12-09)


PACE_NAME = 'guam_golf_pace.json'
PACE_BACK = 2             # 주별 예약 추이: 이용월 2달 전 1주부터 (예: 12월 이용 → 10월 1주 ~ 12월 4주) · 더 먼 달은 이번 달 1주부터
WEEK_ENDS = (7, 14, 21, None)   # 매월 1주=1~7일 · 2주=8~14일 · 3주=15~21일 · 4주=22일~말일 (None=말일)
LEAD_BUCKETS = [(0, 7, '7일 이내'), (8, 14, '8~14일'), (15, 30, '15~30일'), (31, 60, '31~60일'), (61, 90, '61~90일'), (91, None, '91일 이상')]


def ym_shift(ym, k):
    y, m = map(int, ym.split('-'))
    t = y * 12 + (m - 1) + k
    return f'{t // 12}-{t % 12 + 1:02d}'


def _ly_day(d):
    """작년 같은 날 (2/29 → 2/28)."""
    try:
        return d.replace(year=d.year - 1)
    except ValueError:
        return d.replace(year=d.year - 1, day=28)


def lead_days(r):
    """예약~이용 일수 (생성일 없으면 None, 음수는 0)."""
    if r.get('created') is None or r.get('Start date') is None:
        return None
    return max(0, (r['Start date'] - r['created']).days)


def build_pace(by_ym, keep, calc_ws, months, as_of, cm):
    """주별 예약 추이 + 리드타임 — 엑셀과 같은 수식(SheetCalc)으로 행별 계산.
    추이: 각 주 끝(23:59) 온북 — 예약 생성·취소 시각으로 재구성. 작년 = 같은 날짜의 작년 온북.
    리드타임: 예약~이용 일수 구간별 인원 · 평균 일수. 지난 달 = 최종 실적끼리, 이번 달부터 = 오늘 온북 vs 작년 같은 날 온북(+작년 마감)."""
    import calendar
    cut = lambda d: datetime(d.year, d.month, d.day, 23, 59, 59)
    t_now, t_ly = cut(as_of), cut(_ly_day(as_of))

    def calc(rows, m, pred):
        sc = SheetCalc(calc_ws, m, agg_of(rows, keep, pred), statics=False)
        out = {}
        for course, C in COLS.items():
            v = {r: [sc(f"{C['ap']}{r}") or 0.0, sc(f"{C['ar']}{r}") or 0.0] for r in ROWS}
            for dst, srcs in MERGE_ROWS.items():          # J&J 이전 거래처명 → 현재 행 (화면과 같게)
                for s_ in srcs:
                    v[dst] = [v[dst][0] + v[s_][0], v[dst][1] + v[s_][1]]
                    v[s_] = [0.0, 0.0]
            out[course] = v
        return out

    def leadcopy(rows):
        out = []
        for r in rows:
            ld = lead_days(r)
            if ld is not None:
                out.append({**r, 'Total': ld})
        return out

    points, recs = {}, {}
    for ym in months:
        m = int(ym[5:])
        ty_rows, ly_rows = by_ym.get(ym, []), by_ym.get(ym_shift(ym, -12), [])
        past = ym < cm
        pts = []
        gap = (int(ym[:4]) * 12 + int(ym[5:])) - (int(cm[:4]) * 12 + int(cm[5:]))
        back = max(PACE_BACK, gap)          # 먼 달(예: 3월)도 오늘이 든 이번 달부터 보이게
        for k in range(-back, 1):
            mm = ym_shift(ym, k)
            y_, m_ = map(int, mm.split('-'))
            last = calendar.monthrange(y_, m_)[1]
            for w, d_end in enumerate(WEEK_ENDS, 1):
                start, end = date(y_, m_, (1, 8, 15, 22)[w - 1]), date(y_, m_, d_end or last)
                if end < as_of:
                    state, t_ty, t_ly_ = 'past', cut(end), cut(_ly_day(end))
                elif start <= as_of:
                    state, t_ty, t_ly_ = 'now', t_now, t_ly
                else:
                    state, t_ty, t_ly_ = 'future', None, cut(_ly_day(end))
                pts.append({'label': f'{m_}월 {w}주', 'start': str(start), 'end': str(end), 'state': state,
                            'tyAt': f'{t_ty:%Y-%m-%d}' if t_ty else None, 'lyAt': f'{t_ly_:%Y-%m-%d}'})
                ty_v = calc(ty_rows, m, lambda r, t=t_ty: active_at(r, t)) if t_ty else None
                ly_v = calc(ly_rows, m, lambda r, t=t_ly_: active_at(r, t))
                for course in COLS:
                    for r in ROWS:
                        rec = recs.setdefault((ym, course, r), {'month': ym, 'course': course, 'row': r, 'ty': [], 'ly': []})
                        rec['ty'].append([round(ty_v[course][r][0]), round(ty_v[course][r][1])] if ty_v else None)
                        rec['ly'].append([round(ly_v[course][r][0]), round(ly_v[course][r][1])])
        points[ym] = pts
        # 최종(마감) — 올해는 지난 달만
        fin_ly = calc(ly_rows, m, lambda r: not r['cancelled'])
        fin_ty = calc(ty_rows, m, lambda r: not r['cancelled']) if past else None
        # 리드타임: 지난 달 = 최종끼리 / 이번 달부터 = 오늘 온북 vs 작년 같은 날 온북 (+작년 마감)
        sides = {'ty': (ty_rows, (lambda r: not r['cancelled']) if past else (lambda r: active_at(r, t_now))),
                 'ly': (ly_rows, (lambda r: not r['cancelled']) if past else (lambda r: active_at(r, t_ly)))}
        if not past:
            sides['lyf'] = (ly_rows, lambda r: not r['cancelled'])
        lead = {}
        for side, (rows, pred) in sides.items():
            buckets = []
            for lo, hi, _ in LEAD_BUCKETS:
                buckets.append(calc(rows, m, lambda r, lo=lo, hi=hi, p=pred: p(r) and (ld := lead_days(r)) is not None
                                    and ld >= lo and (hi is None or ld <= hi)))
            sums = calc(leadcopy(rows), m, pred)
            lead[side] = (buckets, sums)
        for course in COLS:
            for r in ROWS:
                rec = recs[(ym, course, r)]
                rec['lyFinal'] = [round(fin_ly[course][r][0]), round(fin_ly[course][r][1])]
                if fin_ty:
                    rec['tyFinal'] = [round(fin_ty[course][r][0]), round(fin_ty[course][r][1])]
                rec['lead'] = {side: {'pax': [round(b[course][r][0]) for b in bk], 'rev': [round(b[course][r][1]) for b in bk],
                                      'days': round(sm[course][r][1]), 'n': round(sm[course][r][0])}
                               for side, (bk, sm) in lead.items()}
    rows_out = [x for x in recs.values()
                if any(v and (v[0] or v[1]) for v in x['ty'] + x['ly']) or any(x.get('lyFinal') or [])]
    return {'months': list(months), 'points': points, 'buckets': [b[2] for b in LEAD_BUCKETS], 'rows': rows_out,
            'rules': {
                'pace': '주별 온북 = 그 주 마지막 날 하루 끝(23:59) 온북 — 예약 생성·취소 시각으로 다시 계산 · 1주=1~7일, 2주=8~14일, 3주=15~21일, 4주=22일~말일 · 이번 주는 오늘까지',
                'ly': '작년 = 같은 날짜의 작년 온북 (이번 주는 작년 같은 날) · 작년 마감 = 작년 같은 달 최종 실적(취소 제외)',
                'lead': '리드타임 = 예약한 날 → 이용일까지 일수 · 지난 달 = 최종 실적끼리, 이번 달부터 = 오늘 온북 vs 작년 같은 날 온북 (작년 마감은 참고)',
                'same': '숫자는 온북·FCST 화면과 같은 엑셀 수식 — 취소 제외, 국적 KR 개인 예약 = 한국 개인(채널 KR)',
            }}


MEETING_NAME = 'guam_golf_meeting.json'
MEETING_DAYS = 60
MEETING_LY_ROWS = (12, 16, 21, 22, 39, 40, 47)      # 작년 같은 날 온북·작년 마감 — 배수(구분 행·아웃바운드)·전년 동기간(회의 묶음)
MEETING_TY_ROWS = [r for r in ROWS if r == 12 or 15 <= r <= 57 or r in EXTRA_AGENCY_ROWS]   # 아웃바운드 한국·일본 갈래


def build_meeting(by_ym, keep, calc_ws, as_of):
    """주간회의자료 탭 — 최근 60일 날짜별 하루 끝 온북(행별) + 작년 같은 날 온북.
    build_pace 와 같은 계산(SheetCalc · active_at), 점만 날짜별. 날짜마다 그 달 −1 ~ +3 달만 계산
    (회의 표 = 전월~익익월 — 기준월을 익월로 바꿔도 다 있게)."""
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

    pr = lambda v: [round(v[0]), round(v[1], 2)]          # 인원 정수 · 매출 센트까지(guam_golf.json 과 같은 자리)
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
            if not (ym_shift(dym, -1) <= ym <= ym_shift(dym, 3)):
                continue
            ty_v = calc(ty_rows, m, lambda r, t=cut(d): active_at(r, t), MEETING_TY_ROWS)
            ly_v = calc(ly_rows, m, lambda r, t=cut(_ly_day(d)): active_at(r, t), MEETING_LY_ROWS)
            for course in COLS:
                for r in MEETING_TY_ROWS:
                    rec = recs.setdefault((ym, course, r), {'month': ym, 'course': course, 'row': r, 'ty': [None] * n})
                    rec['ty'][i] = pr(ty_v[course][r])
                    if r in MEETING_LY_ROWS:
                        rec.setdefault('ly', [None] * n)[i] = pr(ly_v[course][r])
        for course in COLS:
            for r in MEETING_LY_ROWS:
                if (ym, course, r) in recs:
                    recs[(ym, course, r)]['lyFinal'] = pr(fin_ly[course][r])
    rows_out = [x for x in recs.values()
                if any(v and (v[0] or v[1]) for v in x['ty'] + x.get('ly', [])) or any(x.get('lyFinal') or [])]
    return {'dates': [str(d) for d in dates], 'months': months, 'rows': rows_out,
            'rules': {'ty': '각 날짜 하루 끝(23:59) 온북 — 예약 생성·취소 시각으로 다시 계산(지금 자료 기준, 그 뒤 고쳐진 예약은 고쳐진 대로). 마지막 날 = 추출 시각까지',
                      'ly': '작년 같은 날 온북 · 작년 마감 = 작년 같은 달 최종(취소 제외)'}}


def order_metas(metas, idx, months):
    """SORT_PARENTS 의 바로 아래 거래처를 그 달(들) 실적 합 큰 순으로 — 나머지 순서는 엑셀 양식 그대로."""
    def tot(row):
        return sum((idx.get((ym, c, row), {}).get('actRev') or 0) for ym in months for c in COLS)
    out, done = [], set()
    for m in metas:
        pr = m.get('parent')
        if pr in SORT_PARENTS:
            if pr in done:
                continue
            sibs = [x for x in metas if x.get('parent') == pr]
            out.extend(sorted(sibs, key=lambda x: -tot(x['row'])))
            done.add(pr)
        else:
            out.append(m)
    return out
# 남은 성장 반영률: 기본 100%(작년 흐름 그대로). 추천 = 100%와 (올해 최근 4주 증가율 ÷ 작년 같은 4주 증가율)의 중간값
#   — 50~150%, 5% 단위, 근거가 얇으면 100%. 추천은 화면에서 '추천 적용'으로만 반영(자동 적용 안 함 — 4주 비교도 흔들림이 큼)
RATE_DAYS, RATE_MIN, RATE_MAX = 28, 0.5, 1.5


# ── 원본 읽기 ──────────────────────────────────────────────────────────────
def latest_dir(root: Path):
    days = sorted((p for p in root.glob('20??-??-??') if (p / '예약원본').is_dir()), key=lambda p: p.name, reverse=True)
    return days[0] if days else None


PLAN_NAME = '2027_괌_사업계획_비공개.json'


def find_plan(day_dir: Path):
    """27년 사업계획 파일. 하루치 폴더에는 12/8에만 들어 있어서(12/9~ 폴더엔 없음),
    그날 폴더에 없으면 그 날짜 이전 중 가장 최근 폴더 것을 쓴다(없으면 가장 최근 것)."""
    own = day_dir / PLAN_NAME
    if own.exists():
        return own
    cands = sorted(day_dir.parent.glob(f'20??-??-??/{PLAN_NAME}'), key=lambda q: q.parent.name, reverse=True)
    before = [q for q in cands if q.parent.name <= day_dir.name]
    return (before or cands or [None])[0]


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
            row = {k: g(k) for k in ('Id', 'Start date', 'Total', 'Notes', 'beneficiaryName', *B.KEY_FIELDS, *CLASSIFY_FIELDS)}
            B.tag_homeshopping(row)                         # J&J 홈쇼핑 → 'J&J HOMESHOPPING' (66행)
            B.tag_tourlinks(row)                            # 투어링스(수혜자 칸 포함) → 'TOURLINKS' (67행)
            row.pop('Notes', None)
            row.pop('beneficiaryName', None)                # 개인 이름이 들어 있는 칸 — 판별에만 쓰고 버림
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
        if str(out[-1].get('clientName') or '').strip().lower() in B.JJ_CLIENTS:       # J&J 홈쇼핑 → 66행
            t = B.tag_homeshopping({'clientName': out[-1]['clientName'], 'typeName': out[-1].get('typeName'), 'Notes': r.get('Notes')})
            out[-1]['clientName'] = t['clientName']
        # 투어링스 → 67행 (거래처 칸 또는, 거래처가 비었을 때 수혜자 칸의 이름으로 판별 — 수혜자 칸은 담지 않음)
        t = B.tag_tourlinks({'clientName': out[-1]['clientName'], 'clientGroupName': out[-1]['clientGroupName'],
                             'beneficiaryName': r.get('beneficiaryName')})
        out[-1]['clientName'], out[-1]['clientGroupName'] = t['clientName'], t['clientGroupName']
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
    cm = f'{as_of.year}-{as_of.month:02d}'          # 이번 달 — 이전 달은 '마감'
    trend_days = [as_of - timedelta(days=k) for k in range(TREND_DAYS - 1, -1, -1)]
    print(f'[guam] 예약 이력 {len(hist):,}행 · 전년 같은 시점 {t_ly:%Y-%m-%d} · 전일 {t_d1:%m/%d} · 전주 {t_d7:%m/%d}')

    by_ym = defaultdict(list)
    for r in hist:
        by_ym[r['ym']].append(r)

    # 3) 달별·골프장별 행 계산
    feb = wbf['Feb_2027']
    meta = row_meta(wbf['Dec'])
    plan_path = find_plan(day_dir)
    plan = json.loads(plan_path.read_text(encoding='utf-8'))['monthly'] if plan_path else {}
    print(f'[guam] 27년 사업계획: {plan_path.parent.name + "/" + plan_path.name if plan_path else "없음 — 27년 3월 이후 목표 빈칸"}')
    out_rows, mult_rows, status, daily_rows, rate_rows = [], [], {}, [], []
    t_ly14 = t_ly - timedelta(days=RATE_DAYS)

    for ym in VIEW_MONTHS:
        y, m = map(int, ym.split('-'))
        sheet = SHEETS.get(ym)
        ws = wbf[sheet] if sheet else feb
        ly_ym = ym_add(ym, -12)
        has_book = ym in yms_x
        past = ym < cm                       # 지난 달 = 마감(최종 실적)
        live = has_book and not past         # 지금 예약이 쌓이는 달 = 1주 증감·일별 추이 대상
        hr = by_ym.get(ym, [])
        if past:
            status[ym] = '마감'
            src = agg_x if has_book else agg_of(hr, keep, lambda r: not r['cancelled'])
        else:
            status[ym] = '엑셀 양식' if sheet else ('예약 자료' if has_book else '예약 자료 없음')
            src = agg_x if has_book else {}
        cur = SheetCalc(ws, m, src, statics=bool(sheet))
        ly_rows = by_ym.get(ly_ym, [])
        # 전년 실적 = 취소 제외(노쇼 포함) — 엑셀 Actual 과 같은 기준 (25년 11월 망길라오 1,947명·$257,017 정확히 일치)
        ly_final = SheetCalc(feb, m, agg_of(ly_rows, keep, lambda r: not r['cancelled']), statics=False)
        ly_otb = SheetCalc(feb, m, agg_of(ly_rows, keep, lambda r: active_at(r, t_ly)), statics=False)
        if live:
            d1 = SheetCalc(feb, m, agg_of(hr, keep, lambda r: active_at(r, t_d1)), statics=False)
            d7 = SheetCalc(feb, m, agg_of(hr, keep, lambda r: active_at(r, t_d7)), statics=False)
            now = SheetCalc(feb, m, agg_of(hr, keep, lambda r: active_at(r, t_now)), statics=False)
            chk = SheetCalc(feb, m, agg_of(hr, keep, lambda r: not r['cancelled'] and r['check_in']), statics=False)
            days = [SheetCalc(feb, m, agg_of(hr, keep, lambda r, t=cut(dd): active_at(r, t)), statics=False) for dd in trend_days]
        # 누계(이번 달 1일~어제 이용분, 노쇼 제외) · 전년 같은 기간 — 주간회의 '당월 누계'
        is_cur = ym == cm
        mtd_end, ly_mtd_end = t_d1, cut((as_of - timedelta(days=1)).replace(year=as_of.year - 1))
        mtd = SheetCalc(feb, m, agg_of(hr, keep, lambda r: not r['cancelled'] and not r['no_show'] and r['Start date'] and r['Start date'] <= mtd_end), statics=False) if is_cur else None
        ly_mtd = SheetCalc(feb, m, agg_of(ly_rows, keep, lambda r: not r['cancelled'] and not r['no_show'] and r['Start date'] and r['Start date'] <= ly_mtd_end), statics=False) if is_cur else None
        pc = plan.get(ym, {})
        rate_of = {}
        if live:
            ly14 = SheetCalc(feb, m, agg_of(ly_rows, keep, lambda r: active_at(r, t_ly14)), statics=False)
            ty14 = SheetCalc(feb, m, agg_of(hr, keep, lambda r: active_at(r, t_now - timedelta(days=RATE_DAYS))), statics=False)
            for cr in CAT_ROWS:
                lo = lo14 = to = to14 = lo14_p = to14_p = 0.0
                for C in COLS.values():
                    lo += ly_otb(f"{C['ar']}{cr}") or 0; lo14 += ly14(f"{C['ar']}{cr}") or 0
                    to += now(f"{C['ar']}{cr}") or 0; to14 += ty14(f"{C['ar']}{cr}") or 0
                    lo14_p += ly14(f"{C['ap']}{cr}") or 0; to14_p += ty14(f"{C['ap']}{cr}") or 0
                g_ly = lo / lo14 - 1 if lo14 > 0 else None
                g_ty = to / to14 - 1 if to14 > 0 else None
                why = None
                if g_ly is None or g_ty is None or lo14_p < MIN_LY_OTB_PAX or to14_p < MIN_LY_OTB_PAX:
                    why = '4주 전 예약이 적어 100%(작년 흐름 그대로)'
                elif g_ly < 0.02:
                    why = '작년 같은 4주에 거의 늘지 않아 100%(작년 흐름 그대로)'
                raw = None if why else g_ty / g_ly
                rec = 1.0 if why else min(RATE_MAX, max(RATE_MIN, round((1 + raw) / 2 * 20) / 20))
                rate_of[cr] = rec
                rate_rows.append({'month': ym, 'row': cr, 'category': CAT_NAME[cr], 'recRate': rec,
                                  'lyGrow14': None if g_ly is None else round(g_ly, 4), 'tyGrow14': None if g_ty is None else round(g_ty, 4),
                                  'lyOtb14Rev': round(lo14, 2), 'lyOtbRev': round(lo, 2), 'tyOtb14Rev': round(to14, 2), 'tyOtbRev': round(to, 2),
                                  'rawRatio': None if raw is None else round(raw, 3), 'note': why})

        for course, C in COLS.items():
            mult_of = {}
            if not past:
                # 카테고리 배수 (전년 마감 ÷ 전년 같은 날 온북)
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
                for r in ROWS:
                    anc = r
                    while anc and anc not in CAT_ROWS:
                        anc = meta[anc]['parent']
                    mult_of[r] = anc

            for r in ROWS:
                act_p, act_r = cur(f"{C['ap']}{r}"), cur(f"{C['ar']}{r}")
                if not past and not has_book:
                    act_p = act_r = None                            # 예약 내보내기 범위 밖 — 0이 아니라 '자료 없음'
                if sheet:
                    bud_p, bud_r = cur(f"{C['bp']}{r}"), cur(f"{C['br']}{r}")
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
                if sheet and not past:
                    ly_p, ly_r, ly_src = cur(f"{C['lp']}{r}"), cur(f"{C['lr']}{r}"), '엑셀 양식'
                else:
                    ly_p, ly_r, ly_src = ly_final(f"{C['ap']}{r}"), ly_final(f"{C['ar']}{r}"), '예약 이력 실적'
                fc_p = fc_r = None
                cat = mult_of.get(r)
                if past:
                    fc_p, fc_r = act_p, act_r                       # 마감된 달: FCST = 최종 실적
                elif act_p is not None and cat:
                    mu = next(x for x in mult_rows if x['month'] == ym and x['course'] == course and x['row'] == cat)
                    rt = 1.0                                        # 기본 반영률 100% (추천은 화면에서 적용)
                    fc_p, fc_r = act_p * (1 + (mu['paxMult'] - 1) * rt), act_r * (1 + (mu['revMult'] - 1) * rt)
                if live:
                    c_p, c_r = chk(f"{C['ap']}{r}"), chk(f"{C['ar']}{r}")
                    p1, r1 = d1(f"{C['ap']}{r}"), d1(f"{C['ar']}{r}")
                    p7, r7 = d7(f"{C['ap']}{r}"), d7(f"{C['ar']}{r}")
                    pn, rn = now(f"{C['ap']}{r}"), now(f"{C['ar']}{r}")
                else:
                    c_p = c_r = p1 = r1 = p7 = r7 = pn = rn = None
                out_rows.append({
                    'month': ym, 'course': course, 'row': r,
                    'budgetPax': bud_p, 'budgetRev': bud_r,
                    'actPax': act_p, 'actRev': act_r,
                    'checkinPax': c_p, 'checkinRev': c_r,
                    'lyPax': ly_p, 'lyRev': ly_r, 'lySource': ly_src,
                    'lyOtbPax': None if past else ly_otb(f"{C['ap']}{r}"), 'lyOtbRev': None if past else ly_otb(f"{C['ar']}{r}"),
                    'fcstPax': fc_p, 'fcstRev': fc_r, 'fcstCategory': CAT_NAME.get(cat),
                    'd1Pax': p1, 'd1Rev': r1, 'd7Pax': p7, 'd7Rev': r7, 'histNowPax': pn, 'histNowRev': rn,
                    'mtdPax': mtd(f"{C['ap']}{r}") if mtd else None, 'mtdRev': mtd(f"{C['ar']}{r}") if mtd else None,
                    'lyMtdPax': ly_mtd(f"{C['ap']}{r}") if ly_mtd else None, 'lyMtdRev': ly_mtd(f"{C['ar']}{r}") if ly_mtd else None,
                })
                if live and not meta[r].get('dup'):
                    ps = [dc(f"{C['ap']}{r}") for dc in days]
                    rs = [dc(f"{C['ar']}{r}") for dc in days]
                    if any(v for v in ps) or any(v for v in rs):
                        daily_rows.append({'month': ym, 'course': course, 'row': r,
                                           'pax': [round(v or 0) for v in ps], 'rev': [round(v or 0, 2) for v in rs]})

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

    # 31) J&J 합치기: 이전 거래처명 행 값을 현재 행에 더하고 이전 행은 비움
    NUM = ('budgetPax', 'budgetRev', 'actPax', 'actRev', 'checkinPax', 'checkinRev', 'lyPax', 'lyRev', 'lyOtbPax', 'lyOtbRev',
           'fcstPax', 'fcstRev', 'd1Pax', 'd1Rev', 'd7Pax', 'd7Rev', 'histNowPax', 'histNowRev', 'mtdPax', 'mtdRev', 'lyMtdPax', 'lyMtdRev')
    for ym in VIEW_MONTHS:
        for course in COLS:
            for dst, srcs in MERGE_ROWS.items():
                xd = idx[(ym, course, dst)]
                for sr in srcs:
                    xs = idx[(ym, course, sr)]
                    for k in NUM:
                        va, vb = xd.get(k), xs.get(k)
                        if vb is not None:
                            xd[k] = vb if va is None else va + vb
                        xs[k] = None
                    if xs.get('lySource') and not xd.get('lySource'):
                        xd['lySource'] = xs['lySource']
    for dst, srcs in MERGE_ROWS.items():
        for key_ in {(d['month'], d['course']) for d in daily_rows}:
            parts = [d for d in daily_rows if (d['month'], d['course']) == key_ and d['row'] in (dst, *srcs)]
            if len(parts) > 1 or (parts and parts[0]['row'] != dst):
                tgt = {'month': key_[0], 'course': key_[1], 'row': dst,
                       'pax': [sum(v) for v in zip(*[d['pax'] for d in parts])], 'rev': [round(sum(v), 2) for v in zip(*[d['rev'] for d in parts])]}
                daily_rows[:] = [d for d in daily_rows if d not in parts] + [tgt]

    # 30) 거래처 목표 = 구분 목표 × 비중(올해 온북 비중·전년 마감 비중의 평균) — 양식에 거래처 목표가 없는 구분만
    child = defaultdict(list)
    for r in ROWS:
        if meta[r]['parent']:
            child[meta[r]['parent']].append(r)
    merged_away = {s_ for v in MERGE_ROWS.values() for s_ in v}
    for ym in VIEW_MONTHS:
        for course in COLS:
            for pr in ALLOC_PARENTS:
                px = idx[(ym, course, pr)]
                kids_ = [c for c in child[pr] if c not in merged_away]
                if px.get('budgetRev') is None or any(idx[(ym, course, c)].get('budgetRev') is not None for c in kids_):
                    continue
                oa = {c: idx[(ym, course, c)].get('actRev') or 0 for c in kids_}
                ol = {c: idx[(ym, course, c)].get('lyRev') or 0 for c in kids_}
                sa, sl = sum(oa.values()), sum(ol.values())
                if sa <= 0 and sl <= 0:
                    continue
                for c in kids_:
                    shares = [v for v in ((oa[c] / sa) if sa > 0 else None, (ol[c] / sl) if sl > 0 else None) if v is not None]
                    w = sum(shares) / len(shares)
                    xc = idx[(ym, course, c)]
                    xc['budgetRev'] = round(px['budgetRev'] * w, 2)
                    if px.get('budgetPax') is not None:
                        xc['budgetPax'] = round(px['budgetPax'] * w, 1)
                    xc['budgetSource'] = '배분'
                    xc['budgetShare'] = round(w, 4)

    for x in out_rows:
        for k, v in list(x.items()):
            if v is None:
                del x[k]
            elif isinstance(v, float):
                x[k] = round(v, 2)

    # 행 이름(한글)·깊이 — 화면·엑셀 공통. 현지(13)는 엑셀에서 61행을 그대로 가져오므로 61의 부모로 둔다.
    kids = defaultdict(list)
    for r in ROWS:
        if meta[r]['parent']:
            kids[meta[r]['parent']].append(r)
    if 61 not in kids[13]:
        kids[13].append(61)
    par = {c: p for p, cs in kids.items() for c in cs}
    rows_meta = []
    for r in ROWS:
        d, q = 0, par.get(r)
        while q:
            d, q = d + 1, par.get(q)
        rows_meta.append({**meta[r], 'parent': par.get(r), 'ko': MERGED_KO.get(r, ROW_KO.get(meta[r]['label'], meta[r]['label'])), 'depth': d,
                          'leaf': not kids.get(r), **({'merged': True} if r in {s_ for v in MERGE_ROWS.values() for s_ in v} else {})})
    live_months = [ym for ym in VIEW_MONTHS if status[ym] != '마감' and (ym, '망길라오', 11) in idx and idx[(ym, '망길라오', 11)].get('d7Pax') is not None]

    built_at = f'{datetime.now():%Y-%m-%d %H:%M}'   # 사이트 반영 시각 (화면 위 '자료 기준 · 사이트 반영' 표시)
    data = {
        'asOf': str(as_of), 'extractedAt': f'{extracted:%Y-%m-%d %H:%M}', 'builtAt': built_at,
        'months': VIEW_MONTHS, 'monthStatus': status, 'liveMonths': live_months,
        'dates': {'d1': str(as_of - timedelta(days=1)), 'd7': str(as_of - timedelta(days=7))},
        'rowsMeta': rows_meta, 'rows': out_rows, 'multipliers': mult_rows,
        'rules': {
            'actual': '실적(온북) = 취소 제외 예약(체크인 + 남은 예약), 골프장만 — 엑셀 2026 Actual 과 같은 수식 · 지난 달은 최종 실적',
            'fcst': 'FCST 추천 = 실적(온북) × 전년 같은 시점 배수(전년 마감 ÷ 전년 같은 날 온북), 카테고리·골프장별 · 지난 달은 FCST = 실적',
            'ly': '전년 = 엑셀 양식 값(26년 12월~27년 2월) · 그 밖의 달은 예약 이력의 전년 실적(취소 제외)',
            'budget': '목표 = 엑셀 양식(26년 9월~27년 2월) · 27년 3월부터는 27년 사업계획(매출만) · 26년 1~8월은 목표 자료 없음',
            'dod': f'1주 증감 = 오늘 온북 − {t_d7:%m/%d} 하루 끝 온북 · 전일 = {t_d1:%m/%d} 하루 끝 (예약 생성·취소 시각으로 다시 계산)',
        },
        'excel': XLSX_NAME,
        'mtdThrough': str(as_of - timedelta(days=1)),
    }
    data['rates'] = rate_rows
    data['rateRule'] = f'추천 반영률 = 100%와 (올해 최근 {RATE_DAYS // 7}주 예약 증가율 ÷ 작년 같은 {RATE_DAYS // 7}주 증가율)의 중간값 ({int(RATE_MIN*100)}~{int(RATE_MAX*100)}%, 5% 단위)'
    data['partnerGroups'] = [{'category': c, 'name': n, 'rows': list(rs)} for c, n, rs in PARTNER_GROUPS]
    data['pmMonths'] = [ym_add(cm, k) for k in range(-PM_BACK, PM_AHEAD + 1) if ym_add(cm, k) in VIEW_MONTHS]
    # 주별 예약 추이 · 리드타임 (지난 2달 + 예약 중인 달)
    pace_months = [ym for ym in VIEW_MONTHS if ym_shift(cm, -PACE_BACK) <= ym <= (live_months[-1] if live_months else cm)]
    pace = build_pace(by_ym, keep, feb, pace_months, as_of, cm)
    pace.update({'asOf': str(as_of), 'extractedAt': f'{extracted:%Y-%m-%d %H:%M}', 'builtAt': built_at, 'liveMonths': live_months, 'curMonth': cm,
                 'rowsMeta': [{k: m[k] for k in ('row', 'ko', 'depth', 'parent', 'leaf', 'dup', 'merged') if k in m} for m in rows_meta]})
    (a.out_dir / PACE_NAME).write_text(json.dumps(pace, ensure_ascii=False, separators=(',', ':')), encoding='utf-8')
    # 주간회의자료 탭 — 최근 60일 날짜별 하루 끝 온북 (기준일 고르기·날짜별 OTB 표)
    meeting = build_meeting(by_ym, keep, feb, as_of)
    meeting.update({'asOf': str(as_of), 'extractedAt': f'{extracted:%Y-%m-%d %H:%M}', 'builtAt': built_at})
    (a.out_dir / MEETING_NAME).write_text(json.dumps(meeting, ensure_ascii=False, separators=(',', ':')), encoding='utf-8')
    data['excelMap'] = finish_excel(a.out_dir / XLSX_NAME, idx, rows_meta, live_months, as_of, extracted, t_d1, t_d7,
                                    data['pmMonths'], status, mult_rows, rate_rows, pace=pace)
    (a.out_dir / 'guam_golf.json').write_text(json.dumps(data, ensure_ascii=False, separators=(',', ':')), encoding='utf-8')
    daily = {'asOf': str(as_of), 'extractedAt': data['extractedAt'], 'builtAt': built_at, 'dates': [str(d) for d in trend_days],
             'note': '각 날짜 하루 끝(23:59) 온북 — 예약 생성·취소 시각으로 다시 계산. 마지막 날은 추출 시각까지.',
             'rows': daily_rows}
    (a.out_dir / DAILY_NAME).write_text(json.dumps(daily, ensure_ascii=False, separators=(',', ':')), encoding='utf-8')
    snap_dir = a.src_root.parent / 'gs_snapshots'
    snap_dir.mkdir(parents=True, exist_ok=True)
    snap = {'asOf': str(as_of), 'extractedAt': data['extractedAt'],
            'rows': [{k: x.get(k) for k in ('month', 'course', 'row', 'actPax', 'actRev')} for x in out_rows if x.get('actPax') is not None]}
    (snap_dir / f'{as_of}.json').write_text(json.dumps(snap, ensure_ascii=False, separators=(',', ':')), encoding='utf-8')
    print(f'[guam] 화면 데이터 {len(out_rows)}행 · 배수 {len(mult_rows)}개 · 일별 추이 {len(daily_rows)}행 · 스냅샷 {as_of}')
    return 0


USD_FMT = '#,##0;-#,##0;"-"'
PCT_FMT = '0%;-0%;"-"'
DELTA_FMT = '[Blue]"▲"#,##0;[Red]"▼"#,##0;0'
GROW_FMT = '[Blue]"▲"0%;[Red]"▼"0%;0%'


def finish_excel(xlsx, idx, rows_meta, live_months, as_of, extracted, t_d1, t_d7, pm_months=(), status=None, mult_rows=(), rate_rows=(), pace=None):
    """매일 엑셀 마무리: ① 'Last Week' 칸 자동 채움 ② FCST 시트 ③ 예약비교 시트 ④ 예약추이(주별·리드타임) 시트.
    화면이 FCST 저장값을 넣을 칸 위치를 돌려준다."""
    wb = openpyxl.load_workbook(xlsx)
    fill_last_week(wb, idx, t_d7)
    for name in ('FCST', '예약비교', '거래처별 월별', '예약추이'):
        if name in wb.sheetnames:
            del wb[name]
    emap = add_fcst_sheet(wb, idx, rows_meta, live_months, as_of, extracted, mult_rows)
    add_compare_sheet(wb, idx, rows_meta, live_months, as_of, extracted, t_d1, t_d7)
    if pace:
        add_pace_sheet(wb, pace, as_of, extracted)
    if pm_months:
        emap['pm'] = add_partner_month_sheet(wb, idx, pm_months, status or {}, mult_rows, as_of, extracted)
    wb.calculation.fullCalcOnLoad = True
    wb.save(xlsx)
    return emap


def fill_last_week(wb, idx, t_d7):
    """엑셀 'Last Week' 칸(AY·BA 망길라오, BC·BE 탈로포포)과 비중 칸을 7일 전 온북으로 채운다.
    원래 사람이 일주일 전 숫자를 붙여 넣던 칸 — vs. Yesterday(T·U·AD·AE) 수식이 이 값을 뺀다."""
    for ym, sheet in SHEETS.items():
        if sheet not in wb.sheetnames or (ym, '망길라오', 11) not in idx:
            continue
        ws = wb[sheet]
        filled = False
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
                filled = True
        if filled:
            ws['AY6'] = f'Last Week = {t_d7:%m/%d} 마감 온북 (예약 생성·취소 시각으로 재구성)'


def _styles():
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    thin = Side(style='thin', color='BFBFBF')
    return {
        'hdr_fill': PatternFill('solid', fgColor='595959'), 'hdr_font': Font(bold=True, color='FFFFFF'),
        'sub_fill': PatternFill('solid', fgColor='EDEDED'), 'top_fill': PatternFill('solid', fgColor='D9D9D9'),
        'in_fill': PatternFill('solid', fgColor='FFF2CC'), 'bold': Font(bold=True), 'title': Font(bold=True, size=13),
        'note': Font(color='595959', size=9), 'border': Border(left=thin, right=thin, top=thin, bottom=thin),
        'center': Alignment(horizontal='center', vertical='center', wrap_text=True), 'Alignment': Alignment,
    }


def _ym_ko(ym):
    return f'{ym[2:4]}년 {int(ym[5:])}월'


def add_fcst_sheet(wb, idx, rows_meta, live_months, as_of, extracted, mult_rows=(), rate_rows=()):
    """FCST 시트: 달별 블록 — 구분·거래처 × (망길라오 8칸 | 탈로포포 8칸 | 합계 6칸).
    거래처(맨 아래 단계) FCST 칸은 노란색 = 고쳐도 되는 칸, 사유 칸 = 저장한 사유(없으면 추천 근거)."""
    from openpyxl.utils import get_column_letter as L
    st = _styles()
    ws = wb.create_sheet('FCST')
    ws['A1'] = f'괌 골프 FCST · 매출(USD) · 기준일 {as_of} (예약 추출 {extracted:%m/%d %H:%M})'
    ws['A1'].font = st['title']
    ws['A2'] = ('FCST = 화면에서 저장한 값(FCST 기준 = 저장), 없으면 추천(지금 온북 × 작년 같은 날 → 마감 배수). '
                '노란 칸을 고치면 소계·목표비·전년비가 다시 계산됩니다.')
    ws['A2'].font = st['note']
    heads8 = ['목표', '실적(온북)', 'FCST', 'FCST 기준', '사유', '목표비', '전년 실적', '전년비']
    heads6 = ['목표', '실적(온북)', 'FCST', '목표비', '전년 실적', '전년비']
    groups = [('망길라오', 2, heads8), ('탈로포포', 10, heads8), ('합계 (망길라오+탈로포포)', 18, heads6)]
    last_c = 23
    ws.column_dimensions['A'].width = 30
    for c in range(2, last_c + 1):
        ws.column_dimensions[L(c)].width = 12
    ws.column_dimensions['F'].width = 34
    ws.column_dimensions['N'].width = 34
    emap = {'sheet': 'FCST', 'cols': {'망길라오': {'bud': 'B', 'fcst': 'D', 'src': 'E', 'note': 'F'}, '탈로포포': {'bud': 'J', 'fcst': 'L', 'src': 'M', 'note': 'N'}}, 'rows': {}}
    mult = {(m['month'], m['course'], m['category']): m for m in mult_rows}
    rate = {(x['month'], x['category']): x['recRate'] for x in rate_rows}
    metas = [m for m in rows_meta if not m.get('dup') and not m.get('merged')]
    kids = defaultdict(list)
    for m in metas:
        if m['parent']:
            kids[m['parent']].append(m['row'])
    r0 = 4
    for ym in live_months:
        ws.cell(r0, 1, _ym_ko(ym)).font = st['title']
        hr1, hr2 = r0 + 1, r0 + 2
        ws.cell(hr1, 1, '구분 · 거래처')
        ws.merge_cells(start_row=hr1, start_column=1, end_row=hr2, end_column=1)
        for name, c0, heads in groups:
            ws.cell(hr1, c0, name)
            ws.merge_cells(start_row=hr1, start_column=c0, end_row=hr1, end_column=c0 + len(heads) - 1)
            for i, h in enumerate(heads):
                ws.cell(hr2, c0 + i, h)
        for rr in (hr1, hr2):
            for c in range(1, last_c + 1):
                cell = ws.cell(rr, c)
                cell.fill, cell.font, cell.alignment, cell.border = st['hdr_fill'], st['hdr_font'], st['center'], st['border']
        at, r = {}, hr2 + 1
        ordered = order_metas(metas, idx, [ym])
        for m in ordered:
            at[m['row']] = r
            r += 1
        for m in ordered:
            rr, row = at[m['row']], m['row']
            ws.cell(rr, 1, m['ko']).alignment = st['Alignment'](indent=min(m['depth'], 4))
            leaf = not kids.get(row)
            for course, c0 in (('망길라오', 2), ('탈로포포', 10)):
                x = idx.get((ym, course, row), {})
                B_, C_, D_, E_, F_, G_, H_, I_ = (L(c0 + i) for i in range(8))
                ws[f'{B_}{rr}'] = x.get('budgetRev')
                ws[f'{C_}{rr}'] = x.get('actRev')
                if leaf:
                    v = x.get('fcstRev')
                    ws[f'{D_}{rr}'] = round(v, 2) if v is not None else None
                    ws[f'{D_}{rr}'].fill = st['in_fill']
                    ws[f'{E_}{rr}'] = '추천' if v is not None else None
                    mu = mult.get((ym, course, x.get('fcstCategory')))
                    if v is not None and mu:
                        rt = rate.get((ym, mu['category']), 1.0)
                        ws[f'{F_}{rr}'] = (f"추천 = 온북 × (1 + 작년 남은 성장 {(mu['revMult'] - 1) * 100:.0f}% × 반영률 {rt * 100:.0f}%)" +
                                           (' · 작년 이맘때 예약이 적어 아웃바운드 배수' if mu.get('fallback') else ''))
                    else:
                        ws[f'{F_}{rr}'] = None
                    ws[f'{F_}{rr}'].font = st['note']
                    emap['rows'][f'{ym}|{row}'] = rr
                else:
                    ws[f'{D_}{rr}'] = '=SUM(' + ','.join(f'{D_}{at[k]}' for k in kids[row]) + ')'
                ws[f'{G_}{rr}'] = f'=IF(N({B_}{rr})>0,{D_}{rr}/{B_}{rr},"")'
                ws[f'{H_}{rr}'] = x.get('lyRev')
                ws[f'{I_}{rr}'] = f'=IF(N({H_}{rr})>0,{D_}{rr}/{H_}{rr}-1,"")'
                for col in (B_, C_, D_, H_):
                    ws[f'{col}{rr}'].number_format = USD_FMT
                ws[f'{G_}{rr}'].number_format = PCT_FMT
                ws[f'{I_}{rr}'].number_format = GROW_FMT
            R_, S_, T_, U_, V_, W_ = (L(18 + i) for i in range(6))
            ws[f'{R_}{rr}'] = f'=SUM(B{rr},J{rr})'
            ws[f'{S_}{rr}'] = f'=SUM(C{rr},K{rr})'
            ws[f'{T_}{rr}'] = f'=SUM(D{rr},L{rr})'
            ws[f'{U_}{rr}'] = f'=IF({R_}{rr}>0,{T_}{rr}/{R_}{rr},"")'
            ws[f'{V_}{rr}'] = f'=SUM(H{rr},P{rr})'
            ws[f'{W_}{rr}'] = f'=IF({V_}{rr}>0,{T_}{rr}/{V_}{rr}-1,"")'
            for col in (R_, S_, T_, V_):
                ws[f'{col}{rr}'].number_format = USD_FMT
            ws[f'{U_}{rr}'].number_format = PCT_FMT
            ws[f'{W_}{rr}'].number_format = GROW_FMT
            fill = st['top_fill'] if m['depth'] == 0 else st['sub_fill'] if not leaf else None
            for c in range(1, last_c + 1):
                cell = ws.cell(rr, c)
                cell.border = st['border']
                if fill is not None:
                    cell.fill = fill
                if not leaf:
                    cell.font = st['bold']
        r0 = r + 1
    ws.freeze_panes = 'B4'
    return emap


def add_partner_month_sheet(wb, idx, pm_months, status, mult_rows, as_of, extracted, rate_rows=()):
    """거래처별 월별: 거래처 묶음 × (망길라오·탈로포포·합계) × 달. 지난 달 = 실적, 이번 달부터 = 온북 | FCST, 아래 줄 = 사유."""
    from openpyxl.utils import get_column_letter as L
    st = _styles()
    ws = wb.create_sheet('거래처별 월별')
    ws.sheet_state = 'hidden'   # 지표 반영 방식 정리 전까지 숨김 (2026-12-09 사용자 지시)
    ws['A1'] = f'괌 골프 거래처별 월별 실적·온북·FCST · 매출(USD) · 기준일 {as_of} (예약 추출 {extracted:%m/%d %H:%M})'
    ws['A1'].font = st['title']
    ws['A2'] = ('지난 달 = 최종 실적(취소 제외) · 이번 달부터 = 지금 온북과 FCST(화면에서 저장한 값, 없으면 추천 = 온북 × 작년 같은 날 → 마감 배수) · '
                '사유 = 저장한 FCST 사유(없으면 추천 근거)')
    ws['A2'].font = st['note']
    open_m = [ym for ym in pm_months if status.get(ym) != '마감']
    cols, c = {}, 3
    for ym in pm_months:
        if ym in open_m:
            cols[ym] = {'otb': L(c), 'fc': L(c + 1)}
            c += 2
        else:
            cols[ym] = {'act': L(c)}
            c += 1
    last_c = c - 1
    h1, h2 = 4, 5
    ws.cell(h1, 1, '거래처'); ws.cell(h1, 2, '골프장')
    ws.merge_cells(start_row=h1, start_column=1, end_row=h2, end_column=1)
    ws.merge_cells(start_row=h1, start_column=2, end_row=h2, end_column=2)
    for ym in pm_months:
        cc = cols[ym]
        first = cc.get('act') or cc['otb']
        ci = openpyxl.utils.column_index_from_string(first)
        ws.cell(h1, ci, _ym_ko(ym))
        if 'otb' in cc:
            ws.merge_cells(start_row=h1, start_column=ci, end_row=h1, end_column=ci + 1)
            ws.cell(h2, ci, '온북'); ws.cell(h2, ci + 1, 'FCST')
        else:
            ws.cell(h2, ci, '실적')
    for rr in (h1, h2):
        for cc in range(1, last_c + 1):
            cell = ws.cell(rr, cc)
            cell.fill, cell.font, cell.alignment, cell.border = st['hdr_fill'], st['hdr_font'], st['center'], st['border']
    ws.column_dimensions['A'].width = 34
    ws.column_dimensions['B'].width = 10
    for cc in range(3, last_c + 1):
        ws.column_dimensions[L(cc)].width = 11
    yellow = st['in_fill'].__class__('solid', fgColor='FFF200')
    mult = {(m['month'], m['course'], m['category']): m for m in mult_rows}
    rate = {(x['month'], x['category']): x['recRate'] for x in rate_rows}
    emap = {'sheet': '거래처별 월별', 'fc': {}, 'note': {}}
    r = h2 + 1
    cur_cat = None
    def gsum(rows):
        return sum((idx.get((ym, c, x), {}).get('actRev') or 0) for ym in pm_months for c in COLS for x in rows)
    ordered_groups = []
    for cat in dict.fromkeys(g[0] for g in PARTNER_GROUPS):
        gs = [g for g in PARTNER_GROUPS if g[0] == cat]
        if cat.endswith('여행사'):
            gs = sorted(gs, key=lambda g: (g[1].startswith('그 밖의'), -gsum(g[2])))
        ordered_groups.extend(gs)
    for cat, name, rows in ordered_groups:
        def tot(ym, course, f):
            vs = [idx.get((ym, course, x), {}).get(f) for x in rows]
            vs = [v for v in vs if v is not None]
            return round(sum(vs), 2) if vs else None
        has = any((tot(ym, co, 'actRev') or 0) or (tot(ym, co, 'fcstRev') or 0) for ym in pm_months for co in ('망길라오', '탈로포포'))
        if not has:
            continue
        if cat != cur_cat:
            ws.cell(r, 1, cat).font = st['bold']
            for cc in range(1, last_c + 1):
                ws.cell(r, cc).fill = st['top_fill']
            cur_cat = cat
            r += 1
        top = r
        for course in ('망길라오', '탈로포포'):
            ws.cell(r, 1, name if course == '망길라오' else None)
            ws.cell(r, 2, course)
            for ym in pm_months:
                cc = cols[ym]
                if 'act' in cc:
                    ws[f"{cc['act']}{r}"] = tot(ym, course, 'actRev')
                else:
                    ws[f"{cc['otb']}{r}"] = tot(ym, course, 'actRev')
                    ws[f"{cc['fc']}{r}"] = tot(ym, course, 'fcstRev')
                    ws[f"{cc['fc']}{r}"].fill = st['in_fill']
                    emap['fc'][f'{name}|{course}|{ym}'] = f"{cc['fc']}{r}"
            r += 1
        ws.cell(r, 2, '합계').font = st['bold']
        for cc in range(3, last_c + 1):
            col = L(cc)
            ws[f'{col}{r}'] = f'=IF(COUNT({col}{top}:{col}{top + 1})=0,"",SUM({col}{top}:{col}{top + 1}))'
            ws[f'{col}{r}'].fill = yellow
            ws[f'{col}{r}'].font = st['bold']
        r += 1
        ws.cell(r, 2, '사유')
        for ym in pm_months:
            cc = cols[ym]
            if 'otb' not in cc:
                continue
            ci = openpyxl.utils.column_index_from_string(cc['otb'])
            parts = []
            for course in ('망길라오', '탈로포포'):
                m = mult.get((ym, course, cat))
                if m and (tot(ym, course, 'actRev') or 0) > 0:
                    parts.append(f"{course} +{(m['revMult'] - 1) * 100:.0f}%")
            ws.cell(r, ci, (f'추천 = 온북 × (1 + 작년 남은 성장 × 반영률 {rate.get((ym, cat), 1.0) * 100:.0f}%) · 남은 성장 ' + ', '.join(parts)) if parts else None)
            ws.merge_cells(start_row=r, start_column=ci, end_row=r, end_column=ci + 1)
            ws.cell(r, ci).alignment = st['Alignment'](wrap_text=True, vertical='top')
            emap['note'][f'{name}|{ym}'] = f"{cc['otb']}{r}"
        ws.row_dimensions[r].height = 30
        for rr in range(top, r + 1):
            for cc in range(1, last_c + 1):
                cell = ws.cell(rr, cc)
                cell.border = st['border']
                if rr < r and cc >= 3:
                    cell.number_format = USD_FMT
            ws.cell(rr, 1).alignment = st['Alignment'](vertical='top', wrap_text=True)
        ws.cell(r, 2).font = st['note']
        r += 1
    ws.freeze_panes = 'C6'
    return emap


def add_compare_sheet(wb, idx, rows_meta, live_months, as_of, extracted, t_d1, t_d7):
    """예약비교 시트: 화면 '예약 비교'와 같은 숫자 — 달 × (망길라오 | 탈로포포 | 합계) 블록."""
    from openpyxl.utils import get_column_letter as L
    st = _styles()
    ws = wb.create_sheet('예약비교')
    t0, t1, t7 = f'{as_of:%m/%d}', f'{t_d1:%m/%d}', f'{t_d7:%m/%d}'
    ws['A1'] = f'괌 골프 예약 비교 · 기준일 {as_of} (예약 추출 {extracted:%m/%d %H:%M}) · 인원(PAX)·매출(USD)'
    ws['A1'].font = st['title']
    ws['A2'] = (f'1주 증감 = {t0} 온북 − {t7} 하루 끝 온북 · 전일 = {t1} 하루 끝 · 지난 온북은 예약 생성·취소 시각으로 다시 계산 · '
                f'작년 같은 날 = 작년 {t0} 온북 · 전년 실적 = 작년 같은 달 최종(엑셀 양식 값 또는 예약 이력)')
    ws['A2'].font = st['note']
    heads = [f'{t0} 온북 PAX', '1주 증감', f'{t7} PAX', '전일 증감', f'{t1} PAX',
             f'{t0} 온북 REV', '1주 증감', f'{t7} REV', '전일 증감', f'{t1} REV', '객단가',
             f'작년 {t0} PAX', '전년비', f'작년 {t0} REV', '전년비', '전년 실적 PAX', '전년 실적 REV', '체크인 PAX', '체크인 REV']
    ws.column_dimensions['A'].width = 30
    for c in range(2, 2 + len(heads)):
        ws.column_dimensions[L(c)].width = 11
    metas = [m for m in rows_meta if not m.get('dup') and not m.get('merged')]
    leafs = {m['row'] for m in metas if m.get('leaf', True)}

    def val(ym, course, row, k):
        cs = ('망길라오', '탈로포포') if course == '합계' else (course,)
        vs = [idx.get((ym, c, row), {}).get(k) for c in cs]
        vs = [v for v in vs if v is not None]
        return sum(vs) if vs else None

    r = 4
    for ym in live_months:
        for course in ('망길라오', '탈로포포', '합계'):
            ws.cell(r, 1, f'{_ym_ko(ym)} · {course if course != "합계" else "합계 (망길라오+탈로포포)"}').font = st['title']
            r += 1
            ws.cell(r, 1, '구분 · 거래처')
            for i, h in enumerate(heads):
                ws.cell(r, 2 + i, h)
            for c in range(1, 2 + len(heads)):
                cell = ws.cell(r, c)
                cell.fill, cell.font, cell.alignment, cell.border = st['hdr_fill'], st['hdr_font'], st['center'], st['border']
            r += 1
            for m in order_metas(metas, idx, [ym]):
                row = m['row']
                g = lambda k: val(ym, course, row, k)
                ws.cell(r, 1, m['ko']).alignment = st['Alignment'](indent=min(m['depth'], 4))
                vals = {2: g('actPax'), 4: g('d7Pax'), 6: g('d1Pax'), 7: g('actRev'), 9: g('d7Rev'), 11: g('d1Rev'),
                        13: g('lyOtbPax'), 15: g('lyOtbRev'), 17: g('lyPax'), 18: g('lyRev'), 19: g('checkinPax'), 20: g('checkinRev')}
                for c, v in vals.items():
                    ws.cell(r, c, round(v, 2) if isinstance(v, float) else v)
                ws.cell(r, 3, f'=IF(COUNT(B{r},D{r})=2,B{r}-D{r},"")')
                ws.cell(r, 5, f'=IF(COUNT(B{r},F{r})=2,B{r}-F{r},"")')
                ws.cell(r, 8, f'=IF(COUNT(G{r},I{r})=2,G{r}-I{r},"")')
                ws.cell(r, 10, f'=IF(COUNT(G{r},K{r})=2,G{r}-K{r},"")')
                ws.cell(r, 12, f'=IF(N(B{r})>0,G{r}/B{r},"")')
                ws.cell(r, 14, f'=IF(N(M{r})>0,B{r}/M{r}-1,"")')
                ws.cell(r, 16, f'=IF(N(O{r})>0,G{r}/O{r}-1,"")')
                for c in (2, 4, 6, 13, 17, 19):
                    ws.cell(r, c).number_format = '#,##0;-#,##0;0'
                for c in (7, 9, 11, 12, 15, 18, 20):
                    ws.cell(r, c).number_format = USD_FMT
                for c in (3, 5, 8, 10):
                    ws.cell(r, c).number_format = DELTA_FMT
                for c in (14, 16):
                    ws.cell(r, c).number_format = GROW_FMT
                fill = st['top_fill'] if m['depth'] == 0 else (st['sub_fill'] if row not in leafs else None)
                for c in range(1, 2 + len(heads)):
                    cell = ws.cell(r, c)
                    cell.border = st['border']
                    if fill is not None:
                        cell.fill = fill
                    if row not in leafs:
                        cell.font = st['bold']
                r += 1
            r += 1
    ws.freeze_panes = 'B4'


def add_pace_sheet(wb, pace, as_of, extracted):
    """예약추이 시트: 이용월마다 ① 주별 온북 누적 표(올해·작년 같은 날·전년비·주간 순증·작년 마감 대비 확보율, 한국·일본·현지)
    ② 꺾은선 그래프(합계 인원 올해 vs 작년) ③ 리드타임(예약~이용 일수) 구간별 인원·비중·평균. 망길라오+탈로포포 합계."""
    from openpyxl.chart import LineChart, Reference
    from openpyxl.utils import get_column_letter as L
    st = _styles()
    ws = wb.create_sheet('예약추이')
    ws['A1'] = f'괌 골프 주별 예약 추이 · 리드타임 · 망길라오+탈로포포 · 기준일 {as_of} (예약 추출 {extracted:%m/%d %H:%M})'
    ws['A1'].font = st['title']
    ws['A2'] = pace['rules']['pace'] + ' · ' + pace['rules']['ly']
    ws['A2'].font = st['note']
    ws['A3'] = pace['rules']['lead'] + ' · ' + pace['rules']['same']
    ws['A3'].font = st['note']
    ws.column_dimensions['A'].width = 30
    idx = {(x['month'], x['course'], x['row']): x for x in pace['rows']}

    def both(ym, row, side, i, k):
        s, any_ = 0, False
        for c in ('망길라오', '탈로포포'):
            x = idx.get((ym, c, row))
            v = x and x[side][i]
            if v:
                s += v[k]; any_ = True
            elif x and v is None:
                return None
        return s if any_ else 0

    def fin(ym, row, key, k):
        vs = [idx.get((ym, c, row), {}).get(key) for c in ('망길라오', '탈로포포')]
        vs = [v[k] for v in vs if v]
        return sum(vs) if vs else None

    def hdr(r, c1, c2):
        for c in range(c1, c2 + 1):
            cell = ws.cell(r, c)
            cell.fill, cell.font, cell.alignment, cell.border = st['hdr_fill'], st['hdr_font'], st['center'], st['border']

    r = 5
    for ym in pace['months']:
        pts = pace['points'][ym]
        n = len(pts)
        past = ym < pace['curMonth']
        last_c = 2 + n                                       # 마지막 열 = 작년 마감
        ws.cell(r, 1, f'{_ym_ko(ym)} 이용 · 주별 온북 누적' + (' (마감)' if past else ' (예약 중)')).font = st['title']
        r += 1
        hr = r
        ws.cell(hr, 1, '구분')
        for i, p in enumerate(pts):
            lab = p['label'] + (f"\n({as_of:%m/%d})" if p['state'] == 'now' else '')
            ws.cell(hr, 2 + i, lab)
            ws.column_dimensions[L(2 + i)].width = max(ws.column_dimensions[L(2 + i)].width or 0, 10)
        ws.cell(hr, last_c, '작년 마감')
        ws.column_dimensions[L(last_c)].width = max(ws.column_dimensions[L(last_c)].width or 0, 11)
        hdr(hr, 1, last_c)
        lines = [('합계 인원 · 올해', 11, 'ty', 0), ('합계 인원 · 작년 같은 날', 11, 'ly', 0)]
        r += 1
        r_ty, r_ly = r, r + 1
        for lab, row, side, k in lines:
            ws.cell(r, 1, lab)
            for i in range(n):
                ws.cell(r, 2 + i, both(ym, row, side, i, k))
            if side == 'ly':
                ws.cell(r, last_c, fin(ym, 11, 'lyFinal', 0))
            r += 1
        r_yoy, r_dty, r_dly, r_sty, r_sly = r, r + 1, r + 2, r + 3, r + 4
        ws.cell(r_yoy, 1, '합계 인원 · 전년비')
        ws.cell(r_dty, 1, '합계 인원 · 올해 주간 순증')
        ws.cell(r_dly, 1, '합계 인원 · 작년 주간 순증')
        ws.cell(r_sty, 1, '올해 확보율 (작년 마감 대비)')
        ws.cell(r_sly, 1, '작년 확보율 (작년 마감 대비)')
        lf = f'${L(last_c)}${r_ly}'
        for i in range(n):
            c = L(2 + i)
            ws.cell(r_yoy, 2 + i, f'=IF(AND(ISNUMBER({c}{r_ty}),N({c}{r_ly})>0),{c}{r_ty}/{c}{r_ly}-1,"")')
            if i:
                p_ = L(1 + i)
                ws.cell(r_dty, 2 + i, f'=IF(AND(ISNUMBER({c}{r_ty}),ISNUMBER({p_}{r_ty})),{c}{r_ty}-{p_}{r_ty},"")')
                ws.cell(r_dly, 2 + i, f'=IF(AND(ISNUMBER({c}{r_ly}),ISNUMBER({p_}{r_ly})),{c}{r_ly}-{p_}{r_ly},"")')
            ws.cell(r_sty, 2 + i, f'=IF(AND(ISNUMBER({c}{r_ty}),N({lf})>0),{c}{r_ty}/{lf},"")')
            ws.cell(r_sly, 2 + i, f'=IF(N({lf})>0,{c}{r_ly}/{lf},"")')
            ws.cell(r_yoy, 2 + i).number_format = GROW_FMT
            ws.cell(r_dty, 2 + i).number_format = DELTA_FMT
            ws.cell(r_dly, 2 + i).number_format = DELTA_FMT
            ws.cell(r_sty, 2 + i).number_format = PCT_FMT
            ws.cell(r_sly, 2 + i).number_format = PCT_FMT
        r = r_sly + 1
        for lab, row, k in (('한국 인원', 15, 0), ('일본 인원', 39, 0), ('현지 인원', 61, 0), ('합계 매출 (USD)', 11, 1)):
            for side, tag in (('ty', '올해'), ('ly', '작년 같은 날')):
                ws.cell(r, 1, f'{lab} · {tag}')
                for i in range(n):
                    ws.cell(r, 2 + i, both(ym, row, side, i, k))
                if side == 'ly':
                    ws.cell(r, last_c, fin(ym, row, 'lyFinal', k))
                for c in range(2, last_c + 1):
                    ws.cell(r, c).number_format = USD_FMT if k else '#,##0;-#,##0;0'
                r += 1
        for rr in range(hr + 1, r):
            for c in range(1, last_c + 1):
                ws.cell(rr, c).border = st['border']
            if rr in (r_ty, r_ly):
                for c in range(1, last_c + 1):
                    ws.cell(rr, c).font = st['bold']
                    if c > 1:
                        ws.cell(rr, c).number_format = '#,##0;-#,##0;0'
        # 그래프 — 합계 인원 올해 vs 작년 같은 날
        ch = LineChart()
        ch.title = f'{_ym_ko(ym)} 이용 · 주별 온북 누적 (인원)'
        ch.height, ch.width = 7.5, 17
        ch.y_axis.title = '인원'
        ch.y_axis.majorGridlines = None
        data_ref = Reference(ws, min_col=1, max_col=1 + n, min_row=r_ty, max_row=r_ly)
        ch.add_data(data_ref, from_rows=True, titles_from_data=True)
        ch.set_categories(Reference(ws, min_col=2, max_col=1 + n, min_row=hr, max_row=hr))
        ch.series[0].graphicalProperties.line.solidFill = 'C00000'
        ch.series[0].graphicalProperties.line.width = 28000
        ch.series[1].graphicalProperties.line.solidFill = 'A6A6A6'
        ch.series[1].graphicalProperties.line.dashStyle = 'dash'
        ch.legend.position = 'b'
        ch.roundedCorners = False
        ch.x_axis.delete = False
        ch.y_axis.delete = False
        ch.legend.overlay = False
        ws.add_chart(ch, f'{L(last_c + 2)}{hr}')
        # 리드타임 표 — 합계
        r += 1
        ws.cell(r, 1, f'{_ym_ko(ym)} 이용 · 리드타임 (예약~이용 일수) · 합계 인원').font = st['bold']
        r += 1
        lead_hr = r
        sides = [('ty', '올해 (최종)' if past else f'올해 ({as_of:%m/%d} 온북)'), ('ly', '작년 (최종)' if past else f'작년 같은 날')]
        if not past:
            sides.append(('lyf', '작년 마감'))
        ws.cell(lead_hr, 1, '예약~이용 일수')
        for j, (_, tag) in enumerate(sides):
            ws.cell(lead_hr, 2 + 2 * j, f'{tag} 인원')
            ws.cell(lead_hr, 3 + 2 * j, '비중')
        hdr(lead_hr, 1, 1 + 2 * len(sides))
        r += 1
        first = r
        for bi, bname in enumerate(pace['buckets']):
            ws.cell(r, 1, f'이용 {bname} 전 예약' if bname != '7일 이내' else '이용 7일 이내 예약')
            for j, (side, _) in enumerate(sides):
                v = sum((idx.get((ym, c, 11)) or {}).get('lead', {}).get(side, {}).get('pax', [0] * 6)[bi] for c in ('망길라오', '탈로포포'))
                ws.cell(r, 2 + 2 * j, v).number_format = '#,##0;-#,##0;0'
                col = L(2 + 2 * j)
                ws.cell(r, 3 + 2 * j, f'=IF(SUM({col}${first}:{col}${first + len(pace["buckets"]) - 1})>0,{col}{r}/SUM({col}${first}:{col}${first + len(pace["buckets"]) - 1}),"")').number_format = PCT_FMT
            r += 1
        ws.cell(r, 1, '평균 일수').font = st['bold']
        for j, (side, _) in enumerate(sides):
            d_ = sum((idx.get((ym, c, 11)) or {}).get('lead', {}).get(side, {}).get('days', 0) for c in ('망길라오', '탈로포포'))
            n_ = sum((idx.get((ym, c, 11)) or {}).get('lead', {}).get(side, {}).get('n', 0) for c in ('망길라오', '탈로포포'))
            ws.cell(r, 2 + 2 * j, round(d_ / n_, 1) if n_ else None).number_format = '0.0"일"'
        for rr in range(lead_hr + 1, r + 1):
            for c in range(1, 2 + 2 * len(sides)):
                ws.cell(rr, c).border = st['border']
        r = max(r + 3, hr + 18)
    ws.freeze_panes = 'B5'


if __name__ == '__main__':
    sys.exit(main())
