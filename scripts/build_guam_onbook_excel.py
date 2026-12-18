#!/usr/bin/env python3
"""괌 DAILY ON BOOK STATUS(사업장 원본 양식) 정식 엑셀 생성 — 개인정보 없는 경량판.

원본 양식: (MMDD)DAILY ON BOOK STATUS_SonoFeliceCC GUAM.xlsx
  - 월 시트(Sep~Feb_2027) 450개 SUMIFS 가 'raw data'(Golfmanager 예약 내보내기 1만 행, 이름·이메일·여권번호 포함)를
    전체 열로 계산한다.
이 스크립트는
  1. 'raw data' 를 지운다(개인정보 제거) → 같은 5개 기준열(이용월·골프장·거래처·채널·그룹)로 묶은 '집계' 시트로 바꾼다.
     PAX = 예약 행 수(원본 quantity=IF(Id<>"",1,"")), REV = Total 합, 이용월 = MONTH(Start date).
  2. 수식은 그대로 두고 참조만 'raw data'!열 → '집계'!열 로 바꾼다 — SUMIFS 는 더하기라 결과가 원본과 같다.
  3. 거래처명(clientName)은 양식 수식이 실제로 찾는 이름만 남기고 나머지는 '(기타)' 로 묶는다
     (개인 예약의 고객 이름이 들어가지 않게). 결과는 변하지 않는다.
  4. 원본 양식의 목표·전년 실적·전주(Last Week) 칸은 손대지 않는다.

사용:
  템플릿 자체 raw data 로:   build_guam_onbook_excel.py --template 원본.xlsx --out 결과.xlsx
  매일 예약 내보내기로:      build_guam_onbook_excel.py --template 템플릿.xlsx --exports a.xlsx b.xlsx --as-of 2026-12-09 --out 결과.xlsx
  검증(원본 캐시값과 대조): --verify
"""
import argparse
import re
import sys
from collections import defaultdict
from datetime import datetime, date
from pathlib import Path

import openpyxl

RAW = 'raw data'
AGG = '집계'
# 원본 raw data 열 → 집계 열
COLMAP = {'B': 'A', 'V': 'B', 'I': 'C', 'G': 'D', 'L': 'E', 'A': 'F', 'AW': 'G'}
AGG_HEADER = ['Month', 'resourceTypeName', 'clientName', 'Channel', 'clientGroupName', 'quantity', 'Total']
KEY_FIELDS = ('resourceTypeName', 'clientName', 'Channel', 'clientGroupName')
REF_RE = re.compile(r"'(raw data|집계)'!\$([A-Z]+):\$([A-Z]+)")
ETC = '(기타)'


def sanitize(wb):
    """공개 전 정리: 수식이 쓰지 않는 외부 파일 연결(사내 경로·개인 폴더명 포함), 깨진 이름표, 작성자 정보 삭제."""
    for ws in wb.worksheets:
        for row in ws.iter_rows():
            for c in row:
                if isinstance(c.value, str) and c.value.startswith('=') and '[' in c.value:
                    raise ValueError(f'외부 파일을 참조하는 수식이 있어 연결을 지울 수 없음: {ws.title}!{c.coordinate}')
    wb._external_links = []
    for n in list(wb.defined_names):
        t = wb.defined_names[n].attr_text or ''
        if '#REF' in t or '[' in t or not t:
            del wb.defined_names[n]
    for ws in wb.worksheets:
        for n in list(ws.defined_names):
            t = ws.defined_names[n].attr_text or ''
            if '#REF' in t or '[' in t or not t:
                del ws.defined_names[n]
    wb.properties.creator = 'GS'
    wb.properties.lastModifiedBy = 'GS'
    wb.properties.title = 'DAILY ON BOOK STATUS · Sono Felice CC Guam'


def formula_cells(wb):
    for ws in wb.worksheets:
        if ws.title in (RAW, AGG):
            continue
        for row in ws.iter_rows():
            for c in row:
                if isinstance(c.value, str) and c.value.startswith('=') and ('raw data' in c.value or AGG in c.value):
                    yield ws, c


def referenced_clients(wb):
    """수식이 거래처(clientName) 기준으로 찾는 이름 목록."""
    names = set()
    pat = re.compile(r"'(?:raw data|집계)'!\$(I|C):\$(?:I|C),\"([^\"]*)\"")
    for ws, c in formula_cells(wb):
        for col, name in pat.findall(c.value):
            if (col == 'I' and RAW in c.value) or (col == 'C' and AGG in c.value):
                names.add(name.lower())
    return names


def _month(v):
    if isinstance(v, (datetime, date)):
        return v.month
    return None


def rows_from_sheet(ws):
    """Golfmanager 내보내기(또는 원본 raw data) → 필요한 열만 dict 로."""
    it = ws.iter_rows(values_only=True)
    hdr = [str(h).strip() if h is not None else '' for h in next(it)]
    idx = {h: i for i, h in enumerate(hdr) if h}
    need = ['Id', 'Start date', 'Total', *KEY_FIELDS]
    miss = [k for k in need if k not in idx]
    if miss:
        raise ValueError(f'열 없음: {miss} (시트 {ws.title})')
    blank_run = 0
    for r in it:
        if r is None:
            continue
        get = lambda k: r[idx[k]] if idx[k] < len(r) else None
        rid = get('Id')
        if rid is None or str(rid).strip() == '':
            blank_run += 1
            if blank_run >= 2000:   # 서식만 있는 빈 행(최대 104만 행)까지 읽지 않는다
                break
            continue
        blank_run = 0
        yield {k: get(k) for k in need}


def aggregate(rows, keep_clients):
    agg = defaultdict(lambda: [0, 0.0])
    n = 0
    for r in rows:
        m = _month(r['Start date'])
        if m is None:
            m = 1  # 원본 수식 MONTH("") = 1 과 같게
        client = r['clientName']
        client = '' if client is None else str(client)
        if client.lower() not in keep_clients:   # 엑셀 SUMIFS 처럼 대소문자만 무시(공백은 그대로)
            client = ETC
        key = (m, r['resourceTypeName'], client, r['Channel'], r['clientGroupName'])
        agg[key][0] += 1
        tot = r['Total']
        if isinstance(tot, (int, float)) and not isinstance(tot, bool):
            agg[key][1] += tot
        n += 1
    return agg, n


def _norm(v):
    return '' if v is None else str(v).lower()


def _split_top(s, sep=','):
    """따옴표·괄호 밖의 sep 로 자른다."""
    out, depth, q, cur = [], 0, False, ''
    for ch in s:
        if ch == '"':
            q = not q
        elif not q and ch == '(':
            depth += 1
        elif not q and ch == ')':
            depth -= 1
        if ch == sep and not q and depth == 0:
            out.append(cur); cur = ''
        else:
            cur += ch
    out.append(cur)
    return [p.strip() for p in out]


def _sumifs_terms(body):
    """'±SUMIFS(...)±SUMIFS(...)' → [(부호, 인수문자열)], 다른 형태면 None."""
    terms, i, n = [], 0, len(body)
    while i < n:
        sign = '+'
        while i < n and body[i] in ' +-':
            if body[i] == '-':
                sign = '-' if sign == '+' else '+'
            i += 1
        if not body.startswith('SUMIFS(', i):
            return None
        i += len('SUMIFS(')
        depth, q, start = 1, False, i
        while i < n and depth:
            ch = body[i]
            if ch == '"':
                q = not q
            elif not q and ch == '(':
                depth += 1
            elif not q and ch == ')':
                depth -= 1
            i += 1
        if depth:
            return None
        terms.append((sign, body[start:i - 1]))
        while i < n and body[i] == ' ':
            i += 1
    return terms or None


def sumifs_eval(formula, agg):
    """집계 기준으로 수식의 SUMIFS 항들을 계산(검증용). SUMIFS ± SUMIFS 형태만."""
    terms = _sumifs_terms(formula[1:])
    if not terms:
        return None
    total = 0.0
    for sign, args in terms:
        parts = _split_top(args)
        sum_col = REF_RE.match(parts[0]).group(2)
        crits = [(REF_RE.match(parts[i]).group(2), parts[i + 1]) for i in range(1, len(parts), 2)]
        total += (-1 if sign == '-' else 1) * _sum(agg, sum_col, crits)
    return total


_CELLVAL = {}


def _sum(agg, sum_col, crits):
    pos = {'A': 0, 'B': 1, 'C': 2, 'D': 3, 'E': 4}
    out = 0.0
    for key, (pax, rev) in agg.items():
        ok = True
        for col, crit in crits:
            want = crit.strip('"') if crit.startswith('"') else _CELLVAL.get(crit.replace('$', ''))
            have = key[pos[col]]
            if col == 'A':
                ok = str(have) == str(want)
            else:
                ok = _norm(have) == _norm(want)
            if not ok:
                break
        if ok:
            out += pax if sum_col == 'F' else rev
    return out


def build(template, out, rows=None, as_of=None, verify=False):
    wb = openpyxl.load_workbook(template)
    sanitize(wb)
    keep = referenced_clients(wb)
    if rows is None:
        if RAW not in wb.sheetnames:
            raise SystemExit('예약 내보내기(--exports)가 없고 템플릿에도 raw data 가 없음')
        ro = openpyxl.load_workbook(template, read_only=True)
        rows = list(rows_from_sheet(ro[RAW]))
    agg, n = aggregate(rows, keep)

    # 수식 참조 교체: 'raw data'!$X:$X → '집계'!$Y:$Y
    changed = 0
    for ws, c in list(formula_cells(wb)):
        def repl(m):
            if m.group(1) == AGG:
                return m.group(0)
            a, b = COLMAP[m.group(2)], COLMAP[m.group(3)]
            return f"'{AGG}'!${a}:${b}"
        nv = REF_RE.sub(repl, c.value)
        if nv != c.value:
            c.value = nv
            changed += 1

    if RAW in wb.sheetnames:
        del wb[RAW]
    if AGG in wb.sheetnames:
        del wb[AGG]
    ws = wb.create_sheet(AGG)
    ws.append(AGG_HEADER)
    for (m, course, client, ch, grp), (pax, rev) in sorted(agg.items(), key=lambda kv: (kv[0][0], str(kv[0][1]), str(kv[0][2]), str(kv[0][3]), str(kv[0][4]))):
        ws.append([m, course, client, ch, grp, pax, round(rev, 2)])
    note = f'예약 {n:,}행을 이용월·골프장·거래처·채널·그룹으로 묶은 표(개인정보 없음). 양식 거래처 외 이름은 {ETC}.'
    ws['I1'] = f'기준: {as_of}' if as_of else '기준: 원본 raw data'
    ws['I2'] = note
    ws.sheet_state = 'visible'
    wb.calculation.fullCalcOnLoad = True
    wb.save(out)
    print(f'saved {out}: 예약 {n:,}행 → 집계 {len(agg):,}행, 수식 참조 교체 {changed}개, 남긴 거래처명 {len(keep)}개')
    return agg


def verify_against_cache(template, agg):
    """원본 엑셀이 저장해 둔 계산값과, 집계 기준 SUMIFS 재계산값을 비교."""
    wf = openpyxl.load_workbook(template)
    wv = openpyxl.load_workbook(template, data_only=True)
    bad = checked = 0
    for ws in wf.worksheets:
        if ws.title in (RAW, AGG):
            continue
        _CELLVAL.clear()
        for ref in ('A2', 'B2', 'B3'):
            _CELLVAL[ref] = wv[ws.title][ref].value
        for row in ws.iter_rows():
            for c in row:
                v = c.value
                if not (isinstance(v, str) and v.startswith('=') and 'SUMIFS' in v):
                    continue
                f = REF_RE.sub(lambda m: f"'{AGG}'!${COLMAP.get(m.group(2), m.group(2))}:${COLMAP.get(m.group(3), m.group(3))}", v)
                got = sumifs_eval(f, agg)
                if got is None:
                    continue
                cached = wv[ws.title][c.coordinate].value
                cached = cached if isinstance(cached, (int, float)) else 0
                checked += 1
                if abs(got - cached) > 0.01:
                    bad += 1
                    if bad <= 10:
                        print(f'  불일치 {ws.title}!{c.coordinate}: 집계 {got} vs 원본 {cached}')
    print(f'검증: SUMIFS 셀 {checked}개 중 불일치 {bad}개')
    return bad == 0 and checked > 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--template', required=True, type=Path)
    ap.add_argument('--out', required=True, type=Path)
    ap.add_argument('--exports', nargs='*', type=Path)
    ap.add_argument('--as-of')
    ap.add_argument('--verify', action='store_true')
    a = ap.parse_args()
    rows = None
    if a.exports:
        rows = []
        for p in a.exports:
            wb = openpyxl.load_workbook(p, read_only=True)
            rows.extend(rows_from_sheet(wb.worksheets[0]))
    agg = build(a.template, a.out, rows=rows, as_of=a.as_of)
    if a.verify:
        ok = verify_against_cache(a.template, agg)
        return 0 if ok else 2
    return 0


if __name__ == '__main__':
    sys.exit(main())


# ── 채널 분류 (엑셀 raw data 의 Channel 칸 재현) ─────────────────────────────
# 골프매니저 내보내기는 Channel 이 비어 있고, 온북 엑셀에서 사람이 채운다.
# 1) 같은 예약번호가 엑셀에 있으면 그 값(보완표) 2) 없으면 아래 규칙.
LOCAL_GROUP_KEYS = ('local clubs', 'local mem', 'dh')
LOCAL_PRODUCT_KEYS = ('GUAM RESIDENT', 'RESIDENT TWILIGHT', 'GF RESIDENT', 'LOCAL GROUP', 'LOCAL GRP', 'LOCAL MEMBERSHIP',
                      'RES PROMO', 'US CITIZEN', 'H/U', 'PLATFORM GUEST', '9-H GUAM')


JJ_CLIENTS = ('j&j marketing', 'j&j marketing (2026 b2b)')
JJ_HS_NAME = 'J&J HOMESHOPPING'
_HS_PROD = re.compile(r'HOME\s*SHOP|HOMESHOP', re.I)
_HS_NOTE = re.compile(r'홈\s*쇼핑|롯데\s*홈|LOTTE\s*HOME|HOME\s*SHOP|HOMESHOP', re.I)


def tag_homeshopping(r):
    """J&J 홈쇼핑 물량을 거래처명 'J&J HOMESHOPPING'으로 따로 묶는다 (사용자 지시 2026-12-11: 메인 표 별도 줄).
    J&J(이전 거래처명·2026 B2B) 예약 중 상품명에 Homeshopping(예: Green Fee KT Homeshopping)이 있거나
    메모에 홈쇼핑·롯데홈쇼핑이 적힌 것 — 양식 66행이 이 이름을 찾는다. 메모는 판별에만 쓰고 내보내지 않는다."""
    name = str(r.get('clientName') or '').strip().lower()
    if name in JJ_CLIENTS and (_HS_PROD.search(str(r.get('typeName') or '')) or _HS_NOTE.search(str(r.get('Notes') or ''))):
        r['clientName'] = JJ_HS_NAME
    return r


TL_NAME = 'TOURLINKS'


def tag_tourlinks(r):
    """투어링스(TOURLINKS)를 한국 여행사 거래처로 묶는다 (사용자 지시 2026-12-18, 양식 67행).
    12/12 망길라오 단체처럼 거래처 칸이 비고 '수혜자(beneficiaryName)' 칸에만 이름이 적힌 예약이 대부분이라
    거래처 칸에 이름이 있거나, 거래처 칸이 비고 수혜자 칸에 이름이 있으면 거래처명을 'TOURLINKS'로 둔다.
    그룹이 비어 있으면 'Tour Agent'로 채워 채널을 공란(거래처명 집계)으로 만든다 → 한국 개인(채널 KR)과 이중 집계 없음.
    수혜자 칸은 판별에만 쓰고 내보내지 않는다(개인 이름이 들어 있는 칸)."""
    name = str(r.get('clientName') or '')
    hit = 'TOURLINK' in name.upper().replace(' ', '')
    if not hit and not name.strip():
        hit = 'TOURLINK' in str(r.get('beneficiaryName') or '').upper().replace(' ', '')
    if hit:
        r['clientName'] = TL_NAME
        if not str(r.get('clientGroupName') or '').strip():
            r['clientGroupName'] = 'Tour Agent'
    return r


def classify_channel(r, listed_clients):
    """엑셀 Channel 규칙: 거래처·그룹 행은 공란(거래처명으로 집계), 나머지는 국적·상품으로."""
    grp = str(r.get('clientGroupName') or '').strip()
    name = str(r.get('clientName') or '')
    nat = str(r.get('Nationality') or '').strip().upper()
    prod = str(r.get('typeName') or '').upper()
    agency = str(r.get("It's agency") or '').strip() in ('1', 'True', 'true')
    gl = grp.lower()
    if any(k in gl for k in LOCAL_GROUP_KEYS):
        return 'LOCAL'
    if 'SPONICHI' in name.upper():
        return 'JP GROUP'
    if gl in ('sono member', 'member'):
        return None
    # 동료 엑셀 수기 패턴(9/11·12/08본 Channel 칸 대조): 상품명에 RESIDENT·LOCAL(괌 거주자 요금 등)이면
    # 국적·목록 밖 여행사·군인보다 먼저 현지 — 그룹 LOCAL·SPONICHI·소노 회원·목록 거래처는 위에서 이미 정해짐
    local_prod = 'RESIDENT' in prod or 'LOCAL' in prod
    if gl in ('tour agent', 'b2b agent') or agency:
        if name.lower() in listed_clients:
            return None
        return 'LOCAL' if local_prod else 'Other'
    if local_prod:
        return 'LOCAL'
    if 'MILITARY' in prod:
        return 'MILITARY'
    if nat == 'KR':   # 엑셀: 국적 KR/JP 는 상품명(US Citizen·Platform Guest 등)보다 우선
        return 'KR'
    if nat == 'JP':
        return 'JP'
    return 'LOCAL'    # 국적 GU·UU·US 등 + 거주자·로컬 상품
