#!/usr/bin/env python3
"""guam_golf_meeting.json ↔ guam_golf.json 대조 — 마지막 날 = 지금 온북, 7일 전 = 1주 전 온북, 작년 같은 날 = 동기간.
  python3.12 scripts/check_guam_meeting.py [자료 폴더(기본 docs/data/guam)]"""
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
            ly = w.get('ly')
            for got, want, lab in ((w['ty'][last][1], x.get('actRev'), '지금'),
                                   (w['ty'][last - 7][1] if w['ty'][last - 7] else None, x.get('d7Rev'), '1주 전'),
                                   (ly[last][1] if ly and ly[last] else None, x.get('lyOtbRev'), '작년 같은 날')):
                n += 1
                if want is not None and got is not None and abs(got - want) > 1:
                    bad.append((ym, c, r, lab, got, round(want)))
print(f'대조 {n}칸 · 다름 {len(bad)}', bad[:10])
sys.exit(1 if bad else 0)
