#!/usr/bin/env python3
"""괌 주간회의 양식 자산 만들기 (1회용 — 회의 양식이 바뀌면 다시 돌림).
  python3.12 -I scripts/guam_meeting_assets.py <회의 PPT.pptx> <수치정리 엑셀.xlsx>
1) 회의 PPT 의 「3. 해외 실적 현황」 슬라이드만 남기고 표의 숫자 칸을 비운다(서식 유지) → docs/data/guam/guam_meeting_template.pptx
2) 수치정리 엑셀 갑지(보고용) 'N월 누계 예상 실적' 목표(26년 1~12월)·전년(25년 1~12월 실적) → docs/data/guam/guam_meeting_targets.json
   (25년 실적은 묶음 나누는 기준이 대시보드 예약 이력 재분류와 달라 — 예: 홈페이지 — 26년 12월 누계 전년은 이 값을 쓴다)
"""
import copy, json, sys
from pathlib import Path
import openpyxl
from pptx import Presentation

REPO = Path(__file__).resolve().parent.parent
OUT = REPO / 'docs' / 'data' / 'guam'
A = '{http://schemas.openxmlformats.org/drawingml/2006/main}'


def blank_cell(tc):
    """칸 글자만 지움 — 첫 글자 서식(rPr)을 문단 끝 서식(endParaRPr)으로 남겨 나중에 채울 때 같은 글꼴·크기·색이 되게."""
    for p in list(tc.iter(f'{A}p')):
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
    ly_col = next((c for c in range(col, col + 8) if str(ws.cell(35, c).value or '').strip() == '전년'), None)   # 같은 블록의 '전년' 열
    assert ly_col, '누계 예상 실적 전년 열을 못 찾음'
    rows = {'망길라오': (43, 44, 45, 46), '탈로포포': (48, 49, 50, 51)}
    out = {'unit': 'KRW',
           'note': '2026 = 26년 1~12월 연간 목표(원) · ly2026 = 25년 1~12월 실적(원, 26년 12월 누계의 전년) — 골프장 × 묶음(16 회원·21 홈페이지·22 여행사·39 일본). 27년부터는 월 목표·월 전년 합',
           '2026': {}, 'ly2026': {}}
    for key, cc in (('2026', col), ('ly2026', ly_col)):
        raw = 0.0
        for course, rr in rows.items():
            vals = [ws.cell(r, cc).value or 0 for r in rr]
            out[key][course] = {str(k): round(float(v)) for k, v in zip((16, 21, 22, 39), vals)}
            assert abs(sum(vals) - (ws.cell(rr[0] - 1, cc).value or 0)) < 1, f'{key} {course} 묶음 합 ≠ 골프장 합'
            raw += sum(vals)
        assert abs(raw - (ws.cell(37, cc).value or 0)) < 1, f'{key} 골프장 합 ≠ 괌'
    tot = sum(sum(v.values()) for v in out['2026'].values())
    p = OUT / 'guam_meeting_targets.json'
    p.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding='utf-8')
    return p, tot


if __name__ == '__main__':
    deck, book = Path(sys.argv[1]), Path(sys.argv[2])
    print('양식:', make_template(deck))
    p, tot = make_targets(book)
    ly = sum(sum(v.values()) for v in json.loads(p.read_text(encoding='utf-8'))['ly2026'].values())
    print('목표:', p, f'괌 합 {tot / 1e6:,.0f}백만원 · 전년(25년) 괌 합 {ly / 1e6:,.0f}백만원')
