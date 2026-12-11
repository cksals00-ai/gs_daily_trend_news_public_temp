/* 괌 골프 화면 공통 — 표 고정(틀 고정): 머리글 줄 + 첫 열(구분·거래처)이 스크롤해도 보이게.
 * 표를 감싼 .tw 상자를 화면 높이 안에서 스크롤되게 하고, 머리글이 여러 줄이면 줄마다 위치를 계산해 겹치지 않게 붙인다.
 * 화면이 표를 다시 그릴 때(innerHTML 교체)마다 자동으로 다시 맞춘다. */
(function () {
  'use strict';
  var css =
    '.tw{overflow:auto;max-height:calc(100vh - 96px);position:relative;overscroll-behavior:contain}' +
    '.tw table{border-collapse:separate;border-spacing:0}' +
    '.tw thead th{position:sticky;top:0;z-index:3;background-clip:padding-box}' +
    '.tw tbody>tr>:first-child{position:sticky;left:0;z-index:2}' +
    '.tw thead tr>th.freeze-left{position:sticky;left:0;z-index:4}' +
    ':where(.tw tbody>tr>:first-child){background:var(--panel,#1f232b)}' +
    '.tw tbody>tr>:first-child{box-shadow:inset -1px 0 0 var(--line,#363d4a)}';
  var st = document.createElement('style');
  st.textContent = css;
  document.head.appendChild(st);

  function fix(table) {
    var head = table.tHead;
    if (!head) return;
    var rows = head.rows, tops = [], y = 0, i, j;
    for (i = 0; i < rows.length; i++) { tops.push(y); y += rows[i].getBoundingClientRect().height; }
    // 줄마다 위쪽 위치 (첫 줄 0, 둘째 줄 = 첫 줄 높이 …) — rowspan 칸은 시작 줄 위치
    for (i = 0; i < rows.length; i++) {
      for (j = 0; j < rows[i].cells.length; j++) {
        var c = rows[i].cells[j];
        c.style.top = tops[i] + 'px';
        c.classList.toggle('freeze-left', i === 0 && j === 0);
      }
    }
  }
  var busy = false;
  function fixAll() {
    if (busy) return;
    busy = true;
    requestAnimationFrame(function () {
      var ts = document.querySelectorAll('.tw table');
      for (var k = 0; k < ts.length; k++) fix(ts[k]);
      busy = false;
    });
  }
  new MutationObserver(function (ms) {
    for (var k = 0; k < ms.length; k++) {
      var t = ms[k].target;
      if (t && t.closest && t.closest('.tw')) { fixAll(); return; }
    }
  }).observe(document.documentElement, { childList: true, subtree: true });
  window.addEventListener('resize', fixAll);
  document.addEventListener('DOMContentLoaded', fixAll);
  window.guamFreezeTables = fixAll;
})();
