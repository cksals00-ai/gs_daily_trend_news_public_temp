#!/usr/bin/env python3
"""괌 온북 엑셀 양식(data/guam/onbook_template.xlsx)에 한국 여행사 거래처 행을 덧붙인다.

사용자 지시 2026-12-10: 여행사에 괌조아(GUAMJOA TOUR)·대근투어(DAEKUN TOUR BOOKING KOREA) 추가.
2026-12-11: J&J 홈쇼핑(66행, 'J&J HOMESHOPPING' — build_guam_onbook_excel.tag_homeshopping 이 붙이는 이름) 추가.
  - 기존 행 번호(11~63)는 그대로 두고 64행부터 붙인다 → 서버에 저장된 FCST 키(월|골프장|행)가 바뀌지 않는다.
  - 수식 시트(Dec·Jan_2027·Feb_2027): 33행(TOTO BOOKING) 수식·서식을 옮겨 쓰고 거래처명만 바꾼다.
    22행(한국 여행사) 합계 범위에 새 행을 넣는다 → 양식이 이름을 찾으므로 이 거래처는 '기타 여행사(Other)'에서 빠지고
    한국 여행사로 들어간다(합계·아웃바운드는 그대로).
  - Total 시트: 33행 수식(월 시트 같은 행 합)을 옮겨 쓴다.
  - 고정값 시트(Sep·Oct·Nov): 손대지 않는다 — 그때 엑셀 값 그대로(이 거래처들은 '기타 여행사'에 들어 있음).
여러 번 돌려도 같다(멱등). 거래처를 더 넣으려면 EXTRA 에 (행, 표시 이름, 예약 자료 거래처명)을 이어 붙인다.
"""
import re
import sys
from copy import copy
from pathlib import Path

import openpyxl
from openpyxl.formula.translate import Translator

TEMPLATE = Path(__file__).resolve().parent.parent / 'data' / 'guam' / 'onbook_template.xlsx'
REF_ROW, REF_CLIENT = 33, 'TOTOBOOKING GUAM'
EXTRA = [
    (64, 'GUAMJOA TOUR', 'GUAMJOA TOUR'),
    (65, 'DAEKUN TOUR', 'DAEKUN TOUR BOOKING KOREA'),
    (66, 'J&J HOMESHOPPING', 'J&J HOMESHOPPING'),   # 2026-12-11 J&J 홈쇼핑 별도 줄 — 빌더가 홈쇼핑 예약 거래처명을 이 이름으로 바꿈
    (67, 'TOURLINKS', 'TOURLINKS'),                 # 2026-12-18 투어링스 — 수혜자 칸에만 이름이 적힌 예약도 빌더가 이 이름으로 묶음
]


def is_formula_month(ws):
    v = ws[f'N{REF_ROW}'].value
    return isinstance(v, str) and v.startswith('=SUMIFS(')


def main(path=TEMPLATE):
    wb = openpyxl.load_workbook(path)
    first, last = EXTRA[0][0], EXTRA[-1][0]
    changed = []
    for ws in wb.worksheets:
        month = is_formula_month(ws)
        total = ws.title == 'Total'
        if not (month or total):
            continue
        for row, label, client in EXTRA:
            ws.row_dimensions[row].height = ws.row_dimensions[REF_ROW].height
            for cell in ws[REF_ROW]:
                col = cell.column_letter
                tgt = ws[f'{col}{row}']
                v = cell.value
                if col == 'E':
                    tgt.value = label
                elif isinstance(v, str) and v.startswith('='):
                    f = Translator(v, origin=f'{col}{REF_ROW}').translate_formula(f'{col}{row}')
                    if month:
                        f = f.replace(f'"{REF_CLIENT}"', f'"{client}"')
                    tgt.value = f
                else:
                    tgt.value = None          # 지난주 칸(AY~BF) 등 고정값은 매일 빌더가 채움
                if cell.has_style:
                    tgt._style = copy(cell._style)
        if month:
            # 22행(한국 여행사) =SUM(X23:X38) → =SUM(X23:X38,X64:X65)
            for cell in ws[22]:
                v = cell.value
                m = re.fullmatch(r'=SUM\(([A-Z]+)23:\1(\d+)\)', v) if isinstance(v, str) else None
                if m:
                    c = m.group(1)
                    cell.value = f'=SUM({c}23:{c}{m.group(2)},{c}{first}:{c}{last})'
                elif isinstance(v, str) and re.fullmatch(r'=SUM\(([A-Z]+)23:\1\d+,\1\d+:\1\d+\)', v):
                    c = re.match(r'=SUM\(([A-Z]+)', v).group(1)
                    cell.value = f'=SUM({c}23:{c}38,{c}{first}:{c}{last})'
        changed.append(ws.title)
    wb.save(path)
    print(f'[guam-template] {path.name}: {", ".join(changed)} — 행 {first}~{last} ' + ', '.join(f'{r}={lab}' for r, lab, _ in EXTRA))


if __name__ == '__main__':
    sys.exit(main(Path(sys.argv[1]) if len(sys.argv) > 1 else TEMPLATE))
