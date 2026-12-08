#!/usr/bin/env python3
"""괌 골프 On Book·FCST 대시보드 → GS 사이트(docs/guam-golf.html) 동기화.

원본: ~/Documents/SONO_GUAM_DB/05_analysis/daily_partner/YYYY-MM-DD/대시보드/GS_괌_실적_FCST_미리보기.html
      (괌 예약 원본으로 매일 오전 10시 갱신되는 자체 완결 HTML — 데이터는 <script id="data"> 에 내장)

하는 일
  1. 가장 최근 날짜 폴더의 대시보드를 찾는다.
  2. 데이터 기준일(asOf)이 사이트에 올라간 것보다 오래됐으면 손대지 않는다
     — 갱신이 실패한 날 옛 자료를 새 자료처럼 올리지 않는다. 같은 날이면 내용이 바뀐 경우만 덮어쓴다.
  3. executive 로그인 가드를 넣고, 다운로드(.xlsx/.pptx)는 docs/data/guam/ 로 복사해 링크를 바꾼다(?v=기준일).
  4. 개인정보 가드: 이메일·휴대폰 번호 패턴, 예약자·고객 이름 필드, 예약 원본(sqlite/csv) 링크가 있으면 중단.

종료코드: 0 = 갱신함 · 3 = 새 자료 없음(정상) · 1 = 오류/중단
사용: python3 scripts/sync_guam_dashboard.py [--src-root 경로] [--dry-run]
"""
import argparse
import json
import re
import shutil
import sys
from pathlib import Path
from urllib.parse import quote, unquote

REPO = Path(__file__).resolve().parents[1]
DOCS = REPO / "docs"
DST_PAGE = DOCS / "guam-golf.html"
DST_FILES = DOCS / "data" / "guam"
SRC_ROOT = Path.home() / "Documents" / "SONO_GUAM_DB" / "05_analysis" / "daily_partner"
SRC_NAME = "GS_괌_실적_FCST_미리보기.html"
GUARD = '<meta name="auth-required" content="executive"><script src="./js/auth.js"></script>'

DATA_RE = re.compile(r'<script id="data" type="application/json">(.*?)</script>', re.S)
LINK_RE = re.compile(r'href="\./([^"?#]+\.(?:xlsx|pptx))"')
PII_PATTERNS = [
    (re.compile(r"[\w.+-]+@[\w-]+\.[\w.]+"), "이메일"),
    (re.compile(r"\b01[016789]-?\d{3,4}-?\d{4}\b"), "휴대폰 번호"),
    (re.compile(r'"(?:guest|guestName|customer|customerName|name|이름|예약자|고객명|이용자명)"\s*:', re.I), "이름 필드"),
    (re.compile(r'href="[^"]+\.(?:sqlite|db|csv)"', re.I), "예약 원본 링크"),
]


def log(msg):
    print(f"[guam-sync] {msg}", flush=True)


def latest_source(root: Path):
    days = sorted((p for p in root.glob("20??-??-??") if (p / "대시보드" / SRC_NAME).is_file()),
                  key=lambda p: p.name, reverse=True)
    return (days[0] / "대시보드") if days else None


def as_of(html: str):
    m = DATA_RE.search(html)
    if not m:
        return None
    try:
        return json.loads(m.group(1)).get("asOf")
    except ValueError:
        return None


def transform(html: str, asof: str):
    """로그인 가드 삽입 + 다운로드 링크 교체. 반환 (새 html, 복사할 파일명 목록)."""
    if 'name="auth-required"' not in html:
        m = re.search(r"<html[^>]*>", html, re.I)
        if not m:
            raise ValueError("<html> 태그 없음 — 가드를 넣을 위치를 못 찾음")
        html = html[:m.end()] + GUARD + html[m.end():]
    names = []
    ver = asof.replace("-", "")

    def repl(m):
        name = unquote(m.group(1))
        if "/" in name or name.startswith("."):
            raise ValueError(f"하위 경로 링크는 지원하지 않음: {name}")
        names.append(name)
        return f'href="data/guam/{quote(name)}?v={ver}"'

    html = LINK_RE.sub(repl, html)
    return html, names


def pii_issues(html: str):
    return [label for rx, label in PII_PATTERNS if rx.search(html)]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--src-root", type=Path, default=SRC_ROOT)
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()

    src_dir = latest_source(a.src_root)
    if not src_dir:
        log(f"원본 대시보드 없음: {a.src_root}/YYYY-MM-DD/대시보드/{SRC_NAME}")
        return 1
    src_html = (src_dir / SRC_NAME).read_text(encoding="utf-8")
    src_asof = as_of(src_html)
    if not src_asof:
        log(f"기준일(asOf)을 못 읽음 → 중단: {src_dir}")
        return 1

    cur_asof = as_of(DST_PAGE.read_text(encoding="utf-8")) if DST_PAGE.exists() else None
    if cur_asof and src_asof < cur_asof:
        log(f"원본 기준일 {src_asof} < 사이트 {cur_asof} → 그대로 둠")
        return 3

    issues = pii_issues(src_html)
    if issues:
        log(f"개인정보 의심({', '.join(issues)}) → 올리지 않음: {src_dir / SRC_NAME}")
        return 1

    new_html, names = transform(src_html, src_asof)
    missing = [n for n in names if not (src_dir / n).is_file()]
    if missing:
        log(f"다운로드 파일 없음 → 중단: {missing}")
        return 1

    same_page = DST_PAGE.exists() and DST_PAGE.read_text(encoding="utf-8") == new_html
    same_files = all((DST_FILES / n).is_file() and (DST_FILES / n).read_bytes() == (src_dir / n).read_bytes()
                     for n in names)
    if same_page and same_files:
        log(f"변경 없음 (기준일 {src_asof})")
        return 3

    log(f"갱신: {src_dir} (기준일 {cur_asof or '-'} → {src_asof}), 다운로드 {names}")
    if a.dry_run:
        return 0
    DST_FILES.mkdir(parents=True, exist_ok=True)
    for n in names:
        shutil.copyfile(src_dir / n, DST_FILES / n)
    DST_PAGE.write_text(new_html, encoding="utf-8")
    print(f"ASOF={src_asof}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
