/* 괌 골프 화면 공통 — 맨 위 '자료 기준 · 사이트 반영' 날짜·시간 표시 (동료 요청 2026-12-15)
 *   guamStamp(el, extractedAt, builtAt)  예: 자료 기준 12/12(토) 10:37 예약 추출 · 사이트 반영 12/15(화) 08:12
 *   오늘(한국 시각) 자료가 아니면 '⚠️ 오늘 자료 아님 (N일 전)'을 붙인다 — 8시 전이면 반영 예정도 알려 준다.
 *   (2026-12-18~ 매일 07:30 골프매니저 받기 → 07:35~07:55 5분마다 반영, 예비 10:40·13:10) */
(function () {
  'use strict';
  var WD = ['일', '월', '화', '수', '목', '금', '토'];
  var st = document.createElement('style');
  st.textContent = '.stamp-strong{color:var(--fg,#f3f4f6)!important;font-size:13px!important}' +
    '.stamp-strong b{color:var(--gold,#e6b970)}.stamp-strong .stale{color:#ffb74d;font-weight:700}';
  document.head.appendChild(st);

  function parts(s) {                       // 'YYYY-MM-DD HH:MM' → {d, t, wd}
    if (!s) return null;
    var d = String(s).slice(0, 10), t = String(s).slice(11, 16);
    var y = +d.slice(0, 4), m = +d.slice(5, 7), dd = +d.slice(8, 10);
    return { d: d, t: t, label: m + '/' + dd + '(' + WD[new Date(Date.UTC(y, m - 1, dd)).getUTCDay()] + ')' + (t ? ' ' + t : '') };
  }
  window.guamDateLabel = function (s) { var p = parts(s); return p ? p.label : ''; };
  window.guamStamp = function (el, extractedAt, builtAt) {
    if (!el) return;
    var x = parts(extractedAt), b = parts(builtAt);
    if (!x) { el.textContent = ''; return; }
    var kst = new Date(Date.now() + 9 * 3600e3), today = kst.toISOString().slice(0, 10);
    var days = Math.round((Date.parse(today) - Date.parse(x.d)) / 864e5);
    var hm = kst.getUTCHours() * 60 + kst.getUTCMinutes();
    var html = '자료 기준 <b>' + x.label + '</b> 예약 추출' + (b ? ' · 사이트 반영 ' + b.label : '');
    if (days >= 1) html += ' · <span class="stale">⚠️ 오늘 자료 아님 (' + days + '일 전)' + (hm < 480 ? ' — 오늘 자료는 8시 전에 반영돼요' : ' — 새 예약 내보내기가 없어요') + '</span>';
    el.innerHTML = html;
    el.classList.add('stamp-strong');
  };
})();
