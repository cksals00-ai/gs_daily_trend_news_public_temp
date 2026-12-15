#!/usr/bin/env python3
"""괌 골프 · J&J 구조 변경 성과 — docs/guam-golf-jj.html 용 데이터 (매일 build_guam_golf.py 다음에 실행)

구조 변경 (예약 이력으로 확인):
  ~2026-03  한국 여행사 물량이 거의 J&J 한 곳 (J&J Marketing)
  2026-04~  J&J 가 빠지고 퍼스트투어(FIRST TOUR·LAND STAR)·모두투어(E&F)로 나뉘어 들어옴
  2026-11~  J&J 가 새 이름(J&J Marketing (2026 B2B))으로 다시 들어옴 → J&J · 퍼스트투어 · 모두투어 3곳
비교: 올해 2026-04 ~ 2027-03 의 각 달 ↔ 작년 같은 달(2025-04 ~ 2026-03, J&J 단독 시절)
  지난 달(마감)      = 올해 실적 vs 작년 실적 (취소 제외·노쇼 포함 — 엑셀 Actual 과 같은 기준)
  이번 달부터(온북)  = 오늘 하루 끝 온북 vs 작년 같은 날 하루 끝 온북 (예약 생성·취소 시각으로 재구성) + 작년 마감(참고)
  비교군            = 한국 전체에서 J&J 묶음·J&J 회원을 뺀 나머지 손님 (시장 흐름)
숫자는 온북·FCST 화면과 같은 엑셀 수식('집계' SUMIFS)으로 계산 → 거래처 행 값이 그 화면과 같다.
예약 습관(취소 비중·미리 잡힌 비중·예약~이용 일수)은 마감한 달만 — 결과가 다 나온 달끼리 비교.
출력은 거래처 묶음별 합계뿐이다(이름·연락처 등 개인 정보 없음).
"""
import argparse
import json
import sys
from collections import defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path

import openpyxl

sys.path.insert(0, str(Path(__file__).resolve().parent))
import build_guam_golf as G            # noqa: E402  같은 원천·같은 수식 재사용
import build_guam_onbook_excel as B    # noqa: E402

OUT_NAME = 'guam_jj_split.json'
SPLIT_START = '2026-04'   # J&J 2026-03 248명 → 4월 49명, 같은 달 LAND STAR·FIRST TOUR 시작
N_MONTHS = 12             # 2026-04 ~ 2027-03 (그 뒤 달은 작년도 이미 3곳 구조라 비교가 안 됨)
GROUPS = [
    {'key': 'JJ', 'name': 'J&J', 'full': 'J&J (2026 B2B + 이전 거래처명 + 홈쇼핑)', 'rows': [23, 31, 66]},
    {'key': 'FT', 'name': '퍼스트투어', 'full': '퍼스트투어 (FIRST TOUR + LAND STAR)', 'rows': [37, 36]},
    {'key': 'EF', 'name': '모두투어', 'full': '모두투어 (E&F)', 'rows': [24]},
]
OTHERS = [
    {'key': 'G3', 'name': '3곳 합계'},
    {'key': 'JJM', 'name': 'J&J 회원 (참고·묶음 밖)', 'rows': [20]},
    {'key': 'OKA', 'name': '다른 한국 여행사', 'note': '한국 여행사 − 3곳'},
    {'key': 'OKR', 'name': '나머지 한국 손님', 'note': '한국 전체 − 3곳 − J&J 회원 (비교군)'},
    {'key': 'KR', 'name': '한국 전체', 'rows': [15]},
    {'key': 'KIM', 'name': '한국 개인·회원', 'note': '나머지 한국 손님 − 다른 한국 여행사 (J&J 손님이 옮겨 갔을 수 있는 여행사를 뺀 비교군)'},
]
NEED_ROWS = (15, 20, 22, 23, 24, 31, 36, 37, 66)   # 66 = J&J 홈쇼핑(2026-12-11 별도 줄) — 구조 분석에선 J&J 로 합침


def ym_add(ym, k):
    y, m = map(int, ym.split('-'))
    t = y * 12 + (m - 1) + k
    return f'{t // 12}-{t % 12 + 1:02d}'


def pack(calc):
    """엑셀 수식 행 값 → 묶음별 (인원, 합) — 합은 보통 매출(USD), 습관 계산에선 예약~이용 일수."""
    g = lambda rows: (sum(calc[r][0] for r in rows), sum(calc[r][1] for r in rows))
    out = {x['key']: g(x['rows']) for x in GROUPS}
    g3 = tuple(sum(out[k][i] for k in ('JJ', 'FT', 'EF')) for i in (0, 1))
    out['G3'] = g3
    out['JJM'] = calc[20]
    out['OKA'] = (calc[22][0] - g3[0], calc[22][1] - g3[1])
    out['OKR'] = (calc[15][0] - g3[0] - calc[20][0], calc[15][1] - g3[1] - calc[20][1])
    out['KR'] = calc[15]
    out['KIM'] = (out['OKR'][0] - out['OKA'][0], out['OKR'][1] - out['OKA'][1])   # 여행사를 뺀 한국 개인·회원
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--src-root', type=Path, default=G.SRC_ROOT)
    ap.add_argument('--day', help='YYYY-MM-DD (기본: 가장 최근 폴더)')
    ap.add_argument('--template', type=Path, default=G.TEMPLATE)
    ap.add_argument('--out-dir', type=Path, default=G.OUT_DIR)
    a = ap.parse_args()

    day_dir = (a.src_root / a.day) if a.day else G.latest_dir(a.src_root)
    if not day_dir or not day_dir.is_dir():
        raise SystemExit(f'날짜 폴더 없음: {a.src_root}')
    as_of = date.fromisoformat(day_dir.name)
    srcs = sorted((day_dir / '예약원본').glob('bookings_*.xlsx'))
    extracted = max(datetime.fromtimestamp(p.stat().st_mtime) for p in srcs) if srcs else None
    cut = lambda d: datetime(d.year, d.month, d.day, 23, 59, 59)
    t_now, t_ly = cut(as_of), cut(as_of.replace(year=as_of.year - 1))
    cm = f'{as_of.year}-{as_of.month:02d}'

    wbf = openpyxl.load_workbook(a.template)
    keep = B.referenced_clients(wbf)
    feb = wbf['Feb_2027']                    # 화면과 같은 계산 시트(월 번호만 바꿔 씀)
    ty_months = [ym_add(SPLIT_START, k) for k in range(N_MONTHS)]
    ly_of = {m: ym_add(m, -12) for m in ty_months}
    hist = G.db_rows(day_dir / 'bookings.sqlite', set(ty_months) | set(ly_of.values()), keep)
    by_ym = defaultdict(list)
    for r in hist:
        by_ym[r['ym']].append(r)

    def calc(rows, month_no, pred):
        """골프장별 {행: (인원, 합)} — 엑셀 수식 그대로."""
        sc = G.SheetCalc(feb, month_no, G.agg_of(rows, keep, pred), statics=False)
        return {course: {r: (sc(f"{C['ap']}{r}") or 0.0, sc(f"{C['ar']}{r}") or 0.0) for r in NEED_ROWS}
                for course, C in G.COLS.items()}

    def lead_rows(rows):
        """예약~이용 일수를 '매출' 자리에 넣은 사본 — 같은 수식으로 묶음별 일수 합을 얻는다."""
        out = []
        for r in rows:
            if r['created'] is None or r['Start date'] is None:
                continue
            out.append({**r, 'Total': max(0, (r['Start date'] - r['created']).days)})
        return out

    cells, habits = [], []
    rnd = lambda v: round(v, 2)
    for ym in ty_months:
        ly = ly_of[ym]
        m = int(ym[5:])
        past = ym < cm
        ty_rows, ly_rows = by_ym.get(ym, []), by_ym.get(ly, [])
        if past:
            ty = calc(ty_rows, m, lambda r: not r['cancelled'])
            lyv = calc(ly_rows, m, lambda r: not r['cancelled'])
            lyf = None
        else:
            ty = calc(ty_rows, m, lambda r: G.active_at(r, t_now))
            lyv = calc(ly_rows, m, lambda r: G.active_at(r, t_ly))
            lyf = calc(ly_rows, m, lambda r: not r['cancelled'])
        for course in G.COLS:
            pt, pl = pack(ty[course]), pack(lyv[course])
            pf = pack(lyf[course]) if lyf else None
            for k in pt:
                cells.append({'ym': ym, 'lyYm': ly, 'basis': '마감' if past else '온북', 'course': course, 'key': k,
                              'ty': [rnd(pt[k][0]), rnd(pt[k][1])], 'ly': [rnd(pl[k][0]), rnd(pl[k][1])],
                              'lyFinal': [rnd(pf[k][0]), rnd(pf[k][1])] if pf else None})
        # 예약 습관 — 마감한 달만 (결과가 다 나온 달끼리)
        if past:
            for side, rows, yy in (('ty', ty_rows, ym), ('ly', ly_rows, ly)):
                ms = datetime(int(yy[:4]), int(yy[5:]), 1)
                kept = calc(rows, m, lambda r: not r['cancelled'])
                canc = calc(rows, m, lambda r: r['cancelled'])
                by30 = calc(rows, m, lambda r, t=ms - timedelta(days=30): not r['cancelled'] and r['created'] is not None and r['created'] <= t)
                by60 = calc(rows, m, lambda r, t=ms - timedelta(days=60): not r['cancelled'] and r['created'] is not None and r['created'] <= t)
                lead = calc(lead_rows(rows), m, lambda r: not r['cancelled'])
                for course in G.COLS:
                    pk, pc, p3, p6, pl = (pack(x[course]) for x in (kept, canc, by30, by60, lead))
                    for k in pk:
                        habits.append({'side': side, 'ym': ym, 'course': course, 'key': k,
                                       'kept': rnd(pk[k][0]), 'canc': rnd(pc[k][0]), 'by30': rnd(p3[k][0]), 'by60': rnd(p6[k][0]),
                                       'leadSum': rnd(pl[k][1]), 'leadN': rnd(pl[k][0])})

    out = {
        'asOf': str(as_of), 'extractedAt': f'{extracted:%Y-%m-%d %H:%M}' if extracted else None, 'builtAt': f'{datetime.now():%Y-%m-%d %H:%M}',
        'lyAsOf': str(t_ly.date()), 'curMonth': cm, 'splitStart': SPLIT_START, 'months': ty_months,
        'groups': GROUPS, 'others': OTHERS, 'cells': cells, 'habits': habits,
        'rules': {
            'closed': '지난 달 = 올해 실적 vs 작년 같은 달 실적 (취소 제외·노쇼 포함, 온북·FCST 화면과 같은 수식)',
            'open': f'이번 달부터 = {as_of:%m/%d} 하루 끝 온북 vs 작년 {t_ly:%m/%d} 하루 끝 온북 (예약 생성·취소 시각으로 다시 계산)',
            'price': '객단가 변화 = 같은 달끼리 비교 (올해 인원에 작년 그달 객단가를 곱한 값 대비) — 달 구성 차이 제거',
            'split': '매출 차이 = 단가 효과(올해 인원 × 객단가 차이) + 인원 효과(인원 차이 × 작년 객단가)',
            'control': '나머지 한국 손님 = 한국 전체 − 3곳 − J&J 회원 (같은 기간 시장 흐름 비교용)',
        },
    }
    a.out_dir.mkdir(parents=True, exist_ok=True)
    (a.out_dir / OUT_NAME).write_text(json.dumps(out, ensure_ascii=False, separators=(',', ':')), encoding='utf-8')
    g3 = defaultdict(lambda: [0.0, 0.0, 0.0, 0.0])
    for c in cells:
        if c['key'] == 'G3':
            x = g3[c['basis']]
            x[0] += c['ty'][0]; x[1] += c['ly'][0]; x[2] += c['ty'][1]; x[3] += c['ly'][1]
    print(f"[guam-jj] 기준일 {as_of} · {ty_months[0]}~{ty_months[-1]} · " +
          ' · '.join(f"{b} 3곳 {v[0]:,.0f}명/작년 {v[1]:,.0f}명 ${v[2]:,.0f}/${v[3]:,.0f}" for b, v in g3.items()) +
          f' → {a.out_dir / OUT_NAME}')


if __name__ == '__main__':
    main()
