#!/bin/bash
# 괌 골프 대시보드 → GS 사이트 동기화 + 배포
#   launchd com.sono.guam-dashboard-sync (매일 10:40, 13:10 재시도) 또는 수동 실행.
#   새 자료가 있을 때만 docs/guam-golf.html · docs/data/guam/ 을 커밋·푸시한다(다른 파일은 건드리지 않음).
#   [skip ci] 를 붙이지 않는다 → 푸시 즉시 Pages 배포.
set -u
PROJECT_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$PROJECT_ROOT" || exit 1
mkdir -p logs
LOG_FILE="$PROJECT_ROOT/logs/guam_sync.log"
log() { echo "$(date '+%Y-%m-%d %H:%M:%S') $*" >> "$LOG_FILE"; }

PY="${GUAM_SYNC_PYTHON:-/Library/Frameworks/Python.framework/Versions/3.12/bin/python3.12}"
[ -x "$PY" ] || PY="$(command -v python3.12 || command -v python3)"

log "=== 괌 대시보드 동기화 시작 ==="
OUT="$("$PY" scripts/sync_guam_dashboard.py 2>&1)"; RC=$?
echo "$OUT" >> "$LOG_FILE"
if [ $RC -eq 3 ]; then log "새 자료 없음 — 종료"; exit 0; fi
if [ $RC -ne 0 ]; then log "❌ 동기화 실패 rc=$RC (사이트는 이전 자료 유지)"; exit $RC; fi
ASOF="$(echo "$OUT" | sed -n 's/^ASOF=//p' | tail -1)"

GSN_GIT_OUT="$LOG_FILE"
# shellcheck source=git_safe.sh
source "$PROJECT_ROOT/scripts/git_safe.sh"
gsn_log() { log "$*"; }
gsn_git_heal_state
if ! gsn_git_ensure_main; then log "❌ main 브랜치 확보 실패 — 커밋 안 함(파일은 워킹트리에 남음)"; exit 1; fi

git add -- docs/guam-golf.html docs/data/guam >> "$LOG_FILE" 2>&1
if git diff --cached --quiet -- docs/guam-golf.html docs/data/guam; then log "커밋할 변경 없음"; exit 0; fi
git commit -m "chore(guam): 괌 대시보드 동기화 (기준일 ${ASOF:-?})" -- docs/guam-golf.html docs/data/guam >> "$LOG_FILE" 2>&1 \
  || { log "❌ 커밋 실패"; exit 1; }
if gsn_git_sync_push; then log "✅ 배포 푸시 완료 (기준일 ${ASOF:-?})"; else prc=$?; log "❌ 푸시 실패 rc=$prc"; exit $prc; fi
