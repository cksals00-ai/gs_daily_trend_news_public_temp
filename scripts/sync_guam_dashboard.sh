#!/bin/bash
# 괌 골프 온북·FCST — 매일 데이터·엑셀 갱신 + 배포 (launchd com.sono.guam-dashboard-sync, 10:40·13:10 재시도)
#   원천: ~/Documents/SONO_GUAM_DB/05_analysis/daily_partner/<가장 최근 날짜>/ (예약 내보내기 3개 + 예약 이력 DB)
#   산출: docs/data/guam/guam_golf.json · guam_golf_daily.json(일별 추이) · guam_golf_pace.json(주별 예약 추이·리드타임) · guam_jj_split.json(J&J 구조 변경 성과) · 괌_DAILY_ON_BOOK_STATUS.xlsx (화면 = 엑셀 같은 수식)
#   환율은 1,480원 고정(화면·PPT 동일) — 하나은행 환율 자동 반영은 2026-12-09 사용자 요청으로 뺐다.
#   바뀐 게 있을 때만 그 두 파일을 커밋·푸시한다. [skip ci] 를 붙이지 않는다 → 푸시 즉시 배포.
set -u
PROJECT_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$PROJECT_ROOT" || exit 1
mkdir -p logs
LOG_FILE="$PROJECT_ROOT/logs/guam_sync.log"
log() { echo "$(date '+%Y-%m-%d %H:%M:%S') $*" >> "$LOG_FILE"; }
PY="${GUAM_SYNC_PYTHON:-/Library/Frameworks/Python.framework/Versions/3.12/bin/python3.12}"
[ -x "$PY" ] || PY="$(command -v python3.12 || command -v python3)"
FILES=(docs/data/guam/guam_golf.json docs/data/guam/guam_golf_daily.json docs/data/guam/guam_golf_pace.json docs/data/guam/guam_jj_split.json "docs/data/guam/괌_DAILY_ON_BOOK_STATUS.xlsx")

log "=== 괌 온북 갱신 시작 ==="
SRC_DIR="$HOME/Documents/SONO_GUAM_DB/05_analysis/daily_partner"
# 원천 SONO_GUAM_DB 는 외장하드(맥북프로26)로 가는 바로가기 — 연결이 안 돼 있으면 먼저 알린다
LINK_TO="$(readlink "$HOME/Documents/SONO_GUAM_DB" 2>/dev/null)"
if [ -n "$LINK_TO" ] && [ ! -d "$LINK_TO" ]; then
  log "❌ 외장하드 연결 안 됨 — 원천 폴더 $LINK_TO 가 보이지 않음 (외장하드를 연결하면 다음 자동 반영 때 따라잡음, 사이트는 이전 자료 유지)"
  exit 1
fi
if ! "$PY" scripts/build_guam_golf.py >> "$LOG_FILE" 2>&1; then
  log "❌ 데이터 생성 실패 — 사이트는 이전 자료 유지 (보이는 날짜 폴더 $(ls -d "$SRC_DIR"/20??-??-?? 2>/dev/null | wc -l | tr -d ' ')개 · 문서 폴더 접근 권한/폴더 확인)"
  exit 1
fi
# J&J 구조 변경 성과(guam-golf-jj.html) — 실패해도 온북·FCST 배포는 계속
"$PY" scripts/build_guam_jj_split.py >> "$LOG_FILE" 2>&1 || log "⚠️ J&J 구조 변경 성과 데이터 생성 실패 — 그 화면만 이전 자료"
ASOF="$("$PY" -c "import json;print(json.load(open('docs/data/guam/guam_golf.json'))['asOf'])" 2>/dev/null)"
TODAY="$(date +%F)"
if [ -n "${ASOF:-}" ] && [ "$ASOF" != "$TODAY" ]; then
  log "⚠️ 오늘($TODAY) 자료 폴더가 아직 없음 — 최신 기준일 $ASOF 로 다시 만듦 (골프매니저 내보내기·정리 폴더 확인)"
fi

GSN_GIT_OUT="$LOG_FILE"
# shellcheck source=git_safe.sh
source "$PROJECT_ROOT/scripts/git_safe.sh"
gsn_log() { log "$*"; }
gsn_git_heal_state
if ! gsn_git_ensure_main; then log "❌ main 브랜치 확보 실패 — 커밋 안 함"; exit 1; fi
EXIST=(); for f in "${FILES[@]}"; do [ -e "$f" ] && EXIST+=("$f"); done
git add -- "${EXIST[@]}" >> "$LOG_FILE" 2>&1
if git diff --cached --quiet -- "${EXIST[@]}"; then log "바뀐 자료 없음 (기준일 ${ASOF:-?})"; exit 0; fi
git commit -m "chore(guam): 괌 온북·FCST 데이터 갱신 (기준일 ${ASOF:-?})" -- "${EXIST[@]}" >> "$LOG_FILE" 2>&1 || { log "❌ 커밋 실패"; exit 1; }
if gsn_git_sync_push; then log "✅ 배포 푸시 완료 (기준일 ${ASOF:-?})"; else prc=$?; log "❌ 푸시 실패 rc=$prc"; exit $prc; fi
