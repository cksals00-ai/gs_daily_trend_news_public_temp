#!/usr/bin/env python3
"""하나은행 USD 매매기준율 → docs/data/guam/fx.json (괌 대시보드 원화 표시용).

하나은행 외환 고시 환율표(공식 페이지가 내부에서 부르는 주소)를 날짜로 조회해 '미국 USD' 줄의 매매기준율을 읽는다.
주말·휴일이라 고시가 없으면 최대 7일 전까지 거슬러 올라간다. 실패하면 기존 fx.json 을 그대로 둔다(종료코드 1).
요청에는 날짜만 들어간다(사용자 정보 없음).
"""
import json
import re
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

URL = 'https://www.kebhana.com/cms/rate/wpfxd651_01i_01.do'
REFERER = 'https://www.kebhana.com/cms/rate/index.do?contentUrl=/cms/rate/wpfxd651_01i.do'
OUT = Path(__file__).resolve().parents[1] / 'docs' / 'data' / 'guam' / 'fx.json'
KST = timezone(timedelta(hours=9))


def fetch(day):
    d = day.strftime('%Y%m%d')
    body = urllib.parse.urlencode({
        'ajax': 'true', 'curCd': '', 'tmpInqStrDt': day.strftime('%Y-%m-%d'), 'pbldDvCd': '3', 'pbldSqn': '',
        'hid_key_data': '', 'inqStrDt': d, 'inqKindCd': '1', 'hid_enc_data': '', 'requestTarget': 'searchContentDiv',
    }).encode()
    req = urllib.request.Request(URL, data=body, headers={'User-Agent': 'Mozilla/5.0', 'Referer': REFERER})
    with urllib.request.urlopen(req, timeout=20) as r:
        raw = r.read()
    for enc in ('utf-8', 'cp949', 'euc-kr'):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            pass
    return raw.decode('utf-8', 'replace')


def parse(html):
    row = None
    for tr in re.findall(r'<tr[^>]*>(.*?)</tr>', html, re.S):
        if re.search(r'미국\s*USD', re.sub(r'<[^>]+>', ' ', tr)):
            row = tr
            break
    if not row:
        return None
    nums = [re.sub(r'<[^>]+>|\s|,', '', td) for td in re.findall(r'<td[^>]*>(.*?)</td>', row, re.S)]
    nums = [x for x in nums if re.fullmatch(r'\d+(\.\d+)?', x)]
    if len(nums) < 3:
        return None
    rate = float(nums[-3])          # … 매매기준율 · 환가료율 · 미화환산율(USD=1.0000)
    if not (500 < rate < 3000) or abs(float(nums[-1]) - 1.0) > 1e-6:
        return None
    text = re.sub(r'\s+', ' ', re.sub(r'<[^>]+>', ' ', html))
    m = re.search(r'고시일시\s*[:：]?\s*([\d.\-/: ]{10,19})', text)
    r = re.search(r'(\d+)\s*회차', text)
    return {'rate': rate, 'noticed': m.group(1).strip() if m else None, 'round': int(r.group(1)) if r else None}


def main():
    today = datetime.now(KST).date()
    for back in range(0, 8):
        day = today - timedelta(days=back)
        try:
            got = parse(fetch(day))
        except Exception as e:  # 네트워크 오류 — 다음 날짜로 넘기지 않고 중단
            print(f'[fx] 조회 실패: {e}')
            return 1
        if got:
            out = {'rate': got['rate'], 'date': str(day), 'noticed': got['noticed'], 'round': got['round'],
                   'source': '하나은행 매매기준율', 'fetchedAt': datetime.now(KST).strftime('%Y-%m-%d %H:%M')}
            OUT.parent.mkdir(parents=True, exist_ok=True)
            OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding='utf-8')
            print(f"[fx] 1 USD = {got['rate']:,.2f}원 ({day} 고시{(' ' + got['noticed']) if got['noticed'] else ''})")
            return 0
    print('[fx] 최근 7일 고시 없음 — 기존 값 유지')
    return 1


if __name__ == '__main__':
    sys.exit(main())
