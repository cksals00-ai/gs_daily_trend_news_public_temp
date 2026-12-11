/**
 * 인증/회원관리용 Google Apps Script 웹앱
 * ============================================
 *
 * 설치 방법:
 *   1) 구글시트 새로 만들기 (예: "GSN 회원 DB")
 *   2) 확장 프로그램 > Apps Script
 *   3) 본 파일 전체를 Code.gs에 붙여넣기
 *   4) (필수) AUTH_SECRET 값을 강력한 임의 문자열로 교체  ← 노출되지 않게!
 *   5) (선택) GOOGLE_CLIENT_ID 설정 (구글 OAuth 사용 시)
 *   6) 배포 > 새 배포 > 웹 앱
 *      - 실행 사용자: 나 (Me)
 *      - 액세스 권한: 모든 사용자
 *   7) 배포 URL 복사 → docs/js/auth.js 의 AUTH_API_URL 에 붙여넣기
 *
 * 시트 구조 (USERS, 자동 생성):
 *   email | name | role | password_hash | status | created_at | last_login
 *
 *   - role:   admin / sales / executive / external
 *   - status: active / inactive
 *   - password_hash: SHA-256(password + email)
 *     · 구글 로그인 전용 사용자는 빈칸으로 두면 됨
 *
 * 라우팅(쿼리 파라미터 `action`):
 *   GET  ?action=me         & token=...                   → 내 정보 + 권한
 *   GET  ?action=users      & token=...                   → 회원 목록 (admin)
 *   GET  ?action=load_admin & token=...                   → 데일리 키인(admin_input) 최신 로드
 *   POST ?action=login      body: {email, password|google_id_token}
 *   POST ?action=users      & token=... body: {email, name, role, status, password?}
 *   POST ?action=delete     & token=... body: {email}     → soft delete (status=inactive)
 *   POST ?action=save_admin body: {token, data}           → 데일리 키인(admin_input) 저장 (admin)
 *   POST ?action=log_visit  body: {page, token?, ref?}     → 방문 로그 append (VISIT_LOG, 무권한)
 *   GET  ?action=export_visits & key=SYNC_KEY              → 방문 로그 전량 export (집계용)
 *
 *  ※ Apps Script 는 응답 헤더(CORS) 제어가 제한적이라 token 은 query 또는 body 로 받음.
 */

// ============================================================================
// 설정
// ============================================================================
const AUTH_SECRET       = 'CHANGE-ME-TO-A-LONG-RANDOM-STRING';     // ⚠️ 반드시 변경
const GOOGLE_CLIENT_ID  = '';                                       // 선택. 빈 값이면 검증 시 audience 확인 생략
const TOKEN_TTL_HOURS   = 24;                                       // 토큰 유효시간

const SHEET_NAME = 'USERS';
const HEADERS = ['email', 'name', 'role', 'password_hash', 'status', 'created_at', 'last_login'];
const VALID_ROLES = ['admin', 'sales', 'executive', 'external'];

// 초기 관리자 시드 (시트가 비어있을 때만 자동 등록)
const SEED_ADMINS = [
  { email: 'cksals00@gmail.com', name: '관리자', role: 'admin' }
];

// ============================================================================
// 시트 헬퍼
// ============================================================================
function getSheet_() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  let sh = ss.getSheetByName(SHEET_NAME);
  if (!sh) {
    sh = ss.insertSheet(SHEET_NAME);
    sh.getRange(1, 1, 1, HEADERS.length).setValues([HEADERS]);
    sh.getRange(1, 1, 1, HEADERS.length).setFontWeight('bold');
    sh.setFrozenRows(1);
  } else if (sh.getLastRow() < 1) {
    sh.getRange(1, 1, 1, HEADERS.length).setValues([HEADERS]);
    sh.getRange(1, 1, 1, HEADERS.length).setFontWeight('bold');
    sh.setFrozenRows(1);
  }
  seedAdmins_(sh);
  return sh;
}

function seedAdmins_(sh) {
  if (sh.getLastRow() > 1) return; // 이미 사용자 존재 → 시드 안함
  const now = new Date().toISOString();
  const rows = SEED_ADMINS.map(function (a) {
    return [a.email, a.name, a.role, '', 'active', now, ''];
  });
  if (rows.length) {
    sh.getRange(2, 1, rows.length, HEADERS.length).setValues(rows);
  }
}

function readAll_(sh) {
  const lastRow = sh.getLastRow();
  if (lastRow < 2) return [];
  const data = sh.getRange(2, 1, lastRow - 1, HEADERS.length).getValues();
  return data.map(function (r, i) {
    return {
      _row: i + 2,
      email: String(r[0] || '').trim().toLowerCase(),
      name: String(r[1] || ''),
      role: String(r[2] || '').trim(),
      password_hash: String(r[3] || ''),
      status: String(r[4] || 'active').trim(),
      created_at: String(r[5] || ''),
      last_login: String(r[6] || '')
    };
  });
}

function findUser_(sh, email) {
  const target = String(email || '').trim().toLowerCase();
  if (!target) return null;
  const all = readAll_(sh);
  for (let i = 0; i < all.length; i++) {
    if (all[i].email === target) return all[i];
  }
  return null;
}

function updateLastLogin_(sh, rowNum) {
  sh.getRange(rowNum, 7).setValue(new Date().toISOString());
}

function upsertUser_(sh, user) {
  const existing = findUser_(sh, user.email);
  const now = new Date().toISOString();
  if (existing) {
    const row = existing._row;
    const newRow = [
      existing.email,
      user.name !== undefined ? user.name : existing.name,
      user.role !== undefined ? user.role : existing.role,
      user.password_hash !== undefined ? user.password_hash : existing.password_hash,
      user.status !== undefined ? user.status : existing.status,
      existing.created_at || now,
      existing.last_login || ''
    ];
    sh.getRange(row, 1, 1, HEADERS.length).setValues([newRow]);
    return { updated: true, email: existing.email };
  } else {
    const newRow = [
      String(user.email || '').trim().toLowerCase(),
      user.name || '',
      user.role || 'executive',
      user.password_hash || '',
      user.status || 'active',
      now,
      ''
    ];
    sh.appendRow(newRow);
    return { inserted: true, email: newRow[0] };
  }
}

// ============================================================================
// 토큰 / 해시
// ============================================================================
function sha256_(str) {
  const raw = Utilities.computeDigest(Utilities.DigestAlgorithm.SHA_256, str, Utilities.Charset.UTF_8);
  let hex = '';
  for (let i = 0; i < raw.length; i++) {
    const b = (raw[i] + 256) & 0xff;
    hex += (b < 16 ? '0' : '') + b.toString(16);
  }
  return hex;
}

function hashPassword_(password, email) {
  return sha256_(String(password) + '|' + String(email).toLowerCase());
}

function base64UrlEncode_(str) {
  return Utilities.base64EncodeWebSafe(str).replace(/=+$/, '');
}

function base64UrlDecode_(str) {
  let s = str.replace(/-/g, '+').replace(/_/g, '/');
  while (s.length % 4) s += '=';
  return Utilities.newBlob(Utilities.base64Decode(s)).getDataAsString('UTF-8');
}

function signToken_(payload) {
  const body = base64UrlEncode_(JSON.stringify(payload));
  const sig = sha256_(body + '|' + AUTH_SECRET).substring(0, 32);
  return body + '.' + sig;
}

function verifyToken_(token) {
  if (!token || typeof token !== 'string') return null;
  const parts = token.split('.');
  if (parts.length !== 2) return null;
  const expectSig = sha256_(parts[0] + '|' + AUTH_SECRET).substring(0, 32);
  if (expectSig !== parts[1]) return null;
  let payload;
  try {
    payload = JSON.parse(base64UrlDecode_(parts[0]));
  } catch (e) { return null; }
  if (!payload || !payload.exp || payload.exp < Date.now()) return null;
  return payload;
}

function authedUser_(sh, token) {
  const payload = verifyToken_(token);
  if (!payload) return null;
  const user = findUser_(sh, payload.email);
  if (!user || user.status !== 'active') return null;
  return user;
}

// ============================================================================
// 구글 OAuth 검증
// ============================================================================
function verifyGoogleIdToken_(idToken) {
  try {
    const res = UrlFetchApp.fetch(
      'https://oauth2.googleapis.com/tokeninfo?id_token=' + encodeURIComponent(idToken),
      { muteHttpExceptions: true }
    );
    if (res.getResponseCode() !== 200) return null;
    const info = JSON.parse(res.getContentText());
    if (info.error) return null;
    if (GOOGLE_CLIENT_ID && info.aud !== GOOGLE_CLIENT_ID) return null;
    const now = Math.floor(Date.now() / 1000);
    if (info.exp && Number(info.exp) < now) return null;
    return { email: String(info.email || '').toLowerCase(), name: info.name || '', email_verified: info.email_verified === 'true' || info.email_verified === true };
  } catch (e) {
    return null;
  }
}

// ============================================================================
// 응답 헬퍼
// ============================================================================
function jsonOut_(obj) {
  return ContentService
    .createTextOutput(JSON.stringify(obj))
    .setMimeType(ContentService.MimeType.JSON);
}

function ok_(extra) {
  const out = { status: 'ok' };
  if (extra) Object.keys(extra).forEach(function (k) { out[k] = extra[k]; });
  return jsonOut_(out);
}
function err_(message, code) {
  return jsonOut_({ status: 'error', message: message || 'error', code: code || 'error' });
}

function userPublic_(u) {
  if (!u) return null;
  return { email: u.email, name: u.name, role: u.role, status: u.status, created_at: u.created_at, last_login: u.last_login };
}

// ============================================================================
// 액션 핸들러
// ============================================================================
function handleLogin_(body) {
  const sh = getSheet_();
  const email = String(body.email || '').trim().toLowerCase();
  let user = null;

  if (body.google_id_token) {
    const info = verifyGoogleIdToken_(body.google_id_token);
    if (!info || !info.email) return err_('구글 토큰 검증 실패', 'invalid_google_token');
    user = findUser_(sh, info.email);
    if (!user) return err_('등록되지 않은 사용자입니다. 관리자에게 문의하세요.', 'not_registered');
    if (user.status !== 'active') return err_('비활성화된 계정입니다.', 'inactive');
  } else if (email && body.password) {
    user = findUser_(sh, email);
    if (!user) return err_('이메일 또는 비밀번호가 올바르지 않습니다.', 'invalid_credentials');
    if (user.status !== 'active') return err_('비활성화된 계정입니다.', 'inactive');
    if (!user.password_hash) return err_('비밀번호가 설정되어 있지 않습니다. 구글 로그인 또는 관리자 문의.', 'no_password');
    const want = hashPassword_(body.password, user.email);
    if (want !== user.password_hash) return err_('이메일 또는 비밀번호가 올바르지 않습니다.', 'invalid_credentials');
  } else {
    return err_('email/password 또는 google_id_token 이 필요합니다.', 'bad_request');
  }

  // 최근 로그인 시각 기록은 부가 정보 — 시트 쓰기가 막혀도(저장공간 초과·권한 변경) 로그인은 통과시킨다.
  // 시트 쓰기는 실행이 끝날 때 몰아서 반영되므로 flush()로 여기서 실패를 잡아야 응답이 깨지지 않는다(2026-11-27 로그인 장애).
  try { updateLastLogin_(sh, user._row); SpreadsheetApp.flush(); } catch (e) { /* 기록 생략 */ }

  const payload = {
    email: user.email,
    role: user.role,
    name: user.name,
    iat: Date.now(),
    exp: Date.now() + TOKEN_TTL_HOURS * 3600 * 1000
  };
  const token = signToken_(payload);

  return ok_({ token: token, exp: payload.exp, user: userPublic_(user) });
}

function handleMe_(params) {
  const sh = getSheet_();
  const u = authedUser_(sh, params.token);
  if (!u) return err_('인증 실패 또는 만료된 토큰', 'unauthorized');
  return ok_({ user: userPublic_(u) });
}

function handleListUsers_(params) {
  const sh = getSheet_();
  const me = authedUser_(sh, params.token);
  if (!me) return err_('인증 실패', 'unauthorized');
  if (me.role !== 'admin') return err_('권한 없음', 'forbidden');
  const all = readAll_(sh).map(userPublic_);
  return ok_({ users: all, count: all.length });
}

function handleUpsertUser_(body, params) {
  const sh = getSheet_();
  const me = authedUser_(sh, params.token || body.token);
  if (!me) return err_('인증 실패', 'unauthorized');
  if (me.role !== 'admin') return err_('권한 없음', 'forbidden');

  const email = String(body.email || '').trim().toLowerCase();
  if (!email) return err_('email 필수', 'bad_request');
  if (body.role && VALID_ROLES.indexOf(body.role) < 0) return err_('잘못된 role', 'bad_request');
  if (body.status && ['active', 'inactive'].indexOf(body.status) < 0) return err_('잘못된 status', 'bad_request');

  const patch = { email: email };
  if (body.name !== undefined) patch.name = body.name;
  if (body.role !== undefined) patch.role = body.role;
  if (body.status !== undefined) patch.status = body.status;
  if (body.password) patch.password_hash = hashPassword_(body.password, email);
  else if (body.clear_password) patch.password_hash = '';

  const r = upsertUser_(sh, patch);
  return ok_(r);
}

function handleDeleteUser_(body, params) {
  const sh = getSheet_();
  const me = authedUser_(sh, params.token || body.token);
  if (!me) return err_('인증 실패', 'unauthorized');
  if (me.role !== 'admin') return err_('권한 없음', 'forbidden');
  const email = String(body.email || '').trim().toLowerCase();
  if (!email) return err_('email 필수', 'bad_request');
  if (email === me.email) return err_('본인 계정은 비활성화할 수 없습니다.', 'self_delete');
  const u = findUser_(sh, email);
  if (!u) return err_('대상 사용자를 찾을 수 없음', 'not_found');
  sh.getRange(u._row, 5).setValue('inactive');
  return ok_({ email: email, status: 'inactive' });
}

// ============================================================================
// 데일리 키인(admin_input) 저장소  — docs/admin.html 「⬆ 반영」 대상
// 단일 문서(최신 상태)를 ADMIN_INPUT 시트 2행(json 셀)에 덮어쓰기 저장.
// ============================================================================
const ADMIN_INPUT_SHEET   = 'ADMIN_INPUT';
const ADMIN_INPUT_HEADERS = ['updated_at', 'updated_by', 'json'];
const ADMIN_INPUT_MAX_LEN = 45000; // 시트 셀 한도(약 5만자) 여유

function getAdminInputSheet_() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  let sh = ss.getSheetByName(ADMIN_INPUT_SHEET);
  if (!sh) {
    sh = ss.insertSheet(ADMIN_INPUT_SHEET);
    sh.getRange(1, 1, 1, ADMIN_INPUT_HEADERS.length).setValues([ADMIN_INPUT_HEADERS]);
    sh.getRange(1, 1, 1, ADMIN_INPUT_HEADERS.length).setFontWeight('bold');
    sh.setFrozenRows(1);
  }
  return sh;
}

function handleSaveAdmin_(body) {
  const sh   = getSheet_();
  const user = authedUser_(sh, body.token);
  if (!user) return err_('인증이 만료되었습니다. 다시 로그인해주세요.', 'unauthorized');
  if (user.role !== 'admin') return err_('권한이 없습니다(admin 전용).', 'forbidden');

  const data = body.data;
  if (data === undefined || data === null) return err_('data 가 비어 있습니다.', 'bad_request');

  let json;
  try { json = JSON.stringify(data); } catch (e) { return err_('data 직렬화 실패', 'bad_request'); }
  if (json.length > ADMIN_INPUT_MAX_LEN) return err_('데이터가 너무 큽니다(> 45KB).', 'too_large');

  const now = new Date().toISOString();
  const ash = getAdminInputSheet_();
  ash.getRange(2, 1, 1, ADMIN_INPUT_HEADERS.length).setValues([[now, user.email, json]]);
  return ok_({ updated_at: now, updated_by: user.email });
}

function handleLoadAdmin_(params) {
  const sh   = getSheet_();
  const user = authedUser_(sh, params.token);
  if (!user) return err_('인증이 만료되었습니다. 다시 로그인해주세요.', 'unauthorized');

  const ash = getAdminInputSheet_();
  if (ash.getLastRow() < 2) return ok_({ data: null });
  const row = ash.getRange(2, 1, 1, ADMIN_INPUT_HEADERS.length).getValues()[0];
  let data = null;
  try { data = row[2] ? JSON.parse(row[2]) : null; } catch (e) { data = null; }
  return ok_({ data: data, updated_at: row[0], updated_by: row[1] });
}

// 빌드 파이프라인용 읽기 전용 export (마스터 토큰 없이, 스크립트 속성 SYNC_KEY 로 게이트).
// scripts/sync_admin_from_server.py 가 호출.
function handleExportAdmin_(params) {
  const key = String(params.key || '');
  const expected = PropertiesService.getScriptProperties().getProperty('SYNC_KEY') || '';
  if (!expected || key !== expected) return err_('unauthorized', 'unauthorized');
  const ash = getAdminInputSheet_();
  if (ash.getLastRow() < 2) return ok_({ data: null });
  const row = ash.getRange(2, 1, 1, ADMIN_INPUT_HEADERS.length).getValues()[0];
  let data = null;
  try { data = row[2] ? JSON.parse(row[2]) : null; } catch (e) { data = null; }
  return ok_({ data: data, updated_at: row[0], updated_by: row[1] });
}

// ============================================================================
// 방문 로그(VISIT_LOG) — 1개월 사용도 트라이얼. docs/js/visit-log.js 가 append.
//   행: [ts_kst, date, page, uid(해시), role, referrer]
//   · 신원은 토큰을 서버에서 검증해 도출(위조 방지).
//   · 이메일 원문은 저장하지 않고 salt 해시(uid, 16자)만 남긴다. 비로그인=anon.
//   · salt 는 스크립트 속성 VISIT_SALT, 없으면 AUTH_SECRET 사용(무설정 동작).
// ============================================================================
const VISIT_LOG_SHEET   = 'VISIT_LOG';
const VISIT_LOG_HEADERS = ['ts_kst', 'date', 'page', 'uid', 'role', 'referrer'];

function getVisitLogSheet_() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  let sh = ss.getSheetByName(VISIT_LOG_SHEET);
  if (!sh) {
    sh = ss.insertSheet(VISIT_LOG_SHEET);
    sh.getRange(1, 1, 1, VISIT_LOG_HEADERS.length).setValues([VISIT_LOG_HEADERS]);
    sh.getRange(1, 1, 1, VISIT_LOG_HEADERS.length).setFontWeight('bold');
    sh.setFrozenRows(1);
  }
  return sh;
}

function visitSalt_() {
  return PropertiesService.getScriptProperties().getProperty('VISIT_SALT') || AUTH_SECRET;
}

function sanitizePage_(s) {
  s = String(s || '').split('?')[0].split('#')[0];
  s = s.replace(/^.*\//, '');               // basename
  s = s.replace(/[^A-Za-z0-9._-]/g, '');    // 화이트리스트
  return s.substring(0, 60);
}

function handleLogVisit_(body) {
  const page = sanitizePage_(body.page);
  if (!page) return ok_({ logged: false });   // page 없으면 무시(에러로 취급 안 함)
  let uid = '', role = 'anon';
  const payload = verifyToken_(body.token);    // 서명 검증된 토큰만 신뢰
  if (payload && payload.email) {
    uid = sha256_(String(payload.email).toLowerCase() + '|' + visitSalt_()).substring(0, 16);
    role = String(payload.role || 'unknown');
  }
  const ref = sanitizePage_(body.ref);
  const now = new Date();
  const tz = 'Asia/Seoul';
  const ts = Utilities.formatDate(now, tz, 'yyyy-MM-dd HH:mm:ss');
  const date = Utilities.formatDate(now, tz, 'yyyy-MM-dd');
  try { getVisitLogSheet_().appendRow([ts, date, page, uid, role, ref]); SpreadsheetApp.flush(); }
  catch (e) { return ok_({ logged: false }); }   // 기록 실패는 무시(페이지 동작과 무관)
  return ok_({ logged: true });
}

// 실시간 뷰어용 집계 (admin 토큰 게이트). docs/visit-stats.html 가 호출.
//   페이지별 방문수·순사용자·역할분포·최근방문 + 전체 순사용자. __selftest__ 행 제외.
function handleVisitStats_(params) {
  const sh = getSheet_();
  const me = authedUser_(sh, params.token);
  if (!me) return err_('인증 실패', 'unauthorized');
  if (me.role !== 'admin') return err_('권한 없음(admin 전용)', 'forbidden');
  const tz = 'Asia/Seoul';
  const gen = Utilities.formatDate(new Date(), tz, 'yyyy-MM-dd HH:mm');
  const vs = getVisitLogSheet_();
  const last = vs.getLastRow();
  if (last < 2) return ok_({ pages: [], total: 0, users: 0, period: {}, generated: gen });
  const vals = vs.getRange(2, 1, last - 1, VISIT_LOG_HEADERS.length).getValues();
  const per = {}, allUids = {};
  let total = 0, minD = null, maxD = null;
  for (let i = 0; i < vals.length; i++) {
    const page = String(vals[i][2] || '');
    if (!page || page.indexOf('__selftest__') === 0) continue;
    const date = String(vals[i][1] || '');
    const uid = String(vals[i][3] || '');
    const role = String(vals[i][4] || 'anon');
    total++;
    if (uid) allUids[uid] = 1;
    if (date) { if (!minD || date < minD) minD = date; if (!maxD || date > maxD) maxD = date; }
    const p = per[page] || (per[page] = { page: page, visits: 0, uids: {}, roles: {}, last: null });
    p.visits++;
    if (uid) p.uids[uid] = 1;
    p.roles[role] = (p.roles[role] || 0) + 1;
    if (date && (!p.last || date > p.last)) p.last = date;
  }
  const pages = Object.keys(per).map(function (k) {
    const p = per[k];
    return { page: p.page, visits: p.visits, unique: Object.keys(p.uids).length, roles: p.roles, last: p.last };
  });
  pages.sort(function (a, b) { return b.visits - a.visits; });
  return ok_({ pages: pages, total: total, users: Object.keys(allUids).length,
               period: { from: minD, to: maxD }, generated: gen });
}

// 집계 파이프라인용 읽기 전용 export (스크립트 속성 SYNC_KEY 게이트).
// scripts/build_visit_stats.py 가 호출.
function handleExportVisits_(params) {
  const key = String(params.key || '');
  const expected = PropertiesService.getScriptProperties().getProperty('SYNC_KEY') || '';
  if (!expected || key !== expected) return err_('unauthorized', 'unauthorized');
  const sh = getVisitLogSheet_();
  const last = sh.getLastRow();
  if (last < 2) return ok_({ rows: [], count: 0 });
  const vals = sh.getRange(2, 1, last - 1, VISIT_LOG_HEADERS.length).getValues();
  const rows = vals.map(function (r) {
    return {
      ts: String(r[0]), date: String(r[1]), page: String(r[2]),
      uid: String(r[3]), role: String(r[4]), referrer: String(r[5])
    };
  });
  return ok_({ rows: rows, count: rows.length });
}

// ============================================================================
// 괌 골프 FCST 저장소 — docs/guam-golf.html 「FCST 저장」 (Apps Script 프로젝트에서는 GuamFcst.gs 파일)
// 키 = 이용월|골프장|엑셀행 (예: 2026-12|망길라오|23), 값 = 매출 FCST(USD), note = 사유. 키마다 최신값 1줄(덮어쓰기).
// value 가 null/'' 이면 그 키를 지운다(추천값으로 되돌림).
// v10 (2026-12-11): 저장할 때마다 GUAM_FCST_LOG 시트에 변경 기록(시각·저장한 사람·키·이전값→새값·사유) — 화면 「FCST 변경 추이」.
//   처음 쓰일 때 지금 저장값을 시작점으로 기록한다(그 전 변경 이력은 남아 있지 않음). 불러오기 = load_guam_fcst_log.
// ============================================================================
const GUAM_FCST_SHEET = 'GUAM_FCST';
const GUAM_FCST_HEADERS = ['key', 'value_usd', 'updated_at', 'updated_by', 'note'];
const GUAM_FCST_MAX = 500;
const GUAM_FCST_ROLES = ['admin', 'executive', 'sales'];
const GUAM_FCST_LOG_SHEET = 'GUAM_FCST_LOG';
const GUAM_FCST_LOG_HEADERS = ['at', 'by', 'key', 'old_usd', 'new_usd', 'note'];
const GUAM_FCST_LOG_MAX = 5000;

function getGuamFcstSheet_() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  let sh = ss.getSheetByName(GUAM_FCST_SHEET);
  if (!sh) {
    sh = ss.insertSheet(GUAM_FCST_SHEET);
    sh.setFrozenRows(1);
  }
  const n = GUAM_FCST_HEADERS.length;
  if (String(sh.getRange(1, n).getValue()) !== GUAM_FCST_HEADERS[n - 1]) {
    sh.getRange(1, 1, 1, n).setValues([GUAM_FCST_HEADERS]);
    sh.getRange(1, 1, 1, n).setFontWeight('bold');
  }
  return sh;
}

function getGuamFcstLogSheet_() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  let sh = ss.getSheetByName(GUAM_FCST_LOG_SHEET);
  if (!sh) {
    sh = ss.insertSheet(GUAM_FCST_LOG_SHEET);
    sh.setFrozenRows(1);
  }
  const n = GUAM_FCST_LOG_HEADERS.length;
  if (String(sh.getRange(1, n).getValue()) !== GUAM_FCST_LOG_HEADERS[n - 1]) {
    sh.getRange(1, 1, 1, n).setValues([GUAM_FCST_LOG_HEADERS]);
    sh.getRange(1, 1, 1, n).setFontWeight('bold');
  }
  if (sh.getLastRow() < 2) {
    // 처음: 지금 저장값을 시작점으로 (이전값 칸은 비움 — 그 전 이력은 없음)
    const src = getGuamFcstSheet_();
    const last = src.getLastRow();
    if (last >= 2) {
      const seed = src.getRange(2, 1, last - 1, GUAM_FCST_HEADERS.length).getValues()
        .filter(function (r) { return r[0]; })
        .map(function (r) { return [r[2] || new Date().toISOString(), r[3] || '', String(r[0]), '', Number(r[1]), String(r[4] || '')]; });
      if (seed.length) sh.getRange(2, 1, seed.length, n).setValues(seed);
    }
  }
  return sh;
}

function handleSaveGuamFcst_(body) {
  const user = authedUser_(getSheet_(), body.token);
  if (!user) return err_('인증이 만료되었습니다. 다시 로그인해주세요.', 'unauthorized');
  if (GUAM_FCST_ROLES.indexOf(user.role) < 0) return err_('권한이 없습니다.', 'forbidden');
  const entries = Array.isArray(body.entries) ? body.entries : [];
  if (!entries.length) return err_('저장할 값이 없습니다.', 'bad_request');
  if (entries.length > GUAM_FCST_MAX) return err_('한 번에 저장할 수 있는 개수를 넘었습니다.', 'too_large');
  const keyRe = /^\d{4}-\d{2}\|(망길라오|탈로포포)\|\d{1,3}$/;
  const sh = getGuamFcstSheet_();
  const log = getGuamFcstLogSheet_();   // 처음이면 바꾸기 전 저장값을 시작점으로 기록
  const last = sh.getLastRow();
  const cur = last >= 2 ? sh.getRange(2, 1, last - 1, GUAM_FCST_HEADERS.length).getValues() : [];
  const keys = cur.map(function (r) { return String(r[0]); });
  const now = new Date().toISOString();
  const dels = [];
  const logs = [];
  let n = 0;
  entries.forEach(function (x) {
    const k = String((x && x.key) || '');
    if (!keyRe.test(k)) return;
    const i = keys.indexOf(k);
    if (x.value === null || x.value === '') {
      if (i >= 0 && dels.indexOf(i) < 0) {
        dels.push(i);
        logs.push([now, user.email, k, Number(cur[i][1]), '', '추천값으로 되돌림']);
      }
      return;
    }
    const v = Number(x.value);
    if (!isFinite(v) || v < 0 || v > 1e8) return;
    const note = String((x && x.note) || '').slice(0, 300);
    const row = [k, Math.round(v * 100) / 100, now, user.email, note];
    const old = i >= 0 ? Number(cur[i][1]) : '';
    const oldNote = i >= 0 ? String(cur[i][4] || '') : '';
    if (i >= 0) { sh.getRange(i + 2, 1, 1, row.length).setValues([row]); cur[i] = row; }
    else { sh.appendRow(row); keys.push(k); cur.push(row); }
    if (old === '' || Math.abs(old - row[1]) >= 0.005 || oldNote !== note) logs.push([now, user.email, k, old, row[1], note]);
    n++;
  });
  dels.sort(function (a, b) { return b - a; }).forEach(function (i) { sh.deleteRow(i + 2); });
  if (logs.length) log.getRange(log.getLastRow() + 1, 1, logs.length, GUAM_FCST_LOG_HEADERS.length).setValues(logs);
  return ok_({ saved: n, removed: dels.length, logged: logs.length, updated_at: now, updated_by: user.email });
}

function handleLoadGuamFcst_(params) {
  const user = authedUser_(getSheet_(), params.token);
  if (!user) return err_('인증이 만료되었습니다. 다시 로그인해주세요.', 'unauthorized');
  const sh = getGuamFcstSheet_();
  const last = sh.getLastRow();
  const data = {};
  if (last >= 2) {
    sh.getRange(2, 1, last - 1, GUAM_FCST_HEADERS.length).getValues().forEach(function (r) {
      if (r[0]) data[String(r[0])] = { value: Number(r[1]), updated_at: r[2], updated_by: r[3], note: String(r[4] || '') };
    });
  }
  return ok_({ data: data });
}

function handleLoadGuamFcstLog_(params) {
  const user = authedUser_(getSheet_(), params.token);
  if (!user) return err_('인증이 만료되었습니다. 다시 로그인해주세요.', 'unauthorized');
  const sh = getGuamFcstLogSheet_();
  const last = sh.getLastRow();
  const out = [];
  if (last >= 2) {
    const start = Math.max(2, last - GUAM_FCST_LOG_MAX + 1);
    sh.getRange(start, 1, last - start + 1, GUAM_FCST_LOG_HEADERS.length).getValues().forEach(function (r) {
      if (!r[2]) return;
      out.push({ at: r[0] instanceof Date ? r[0].toISOString() : String(r[0]), by: String(r[1] || ''), key: String(r[2]),
                 old: (r[3] === '' || r[3] === null) ? null : Number(r[3]), value: (r[4] === '' || r[4] === null) ? null : Number(r[4]),
                 note: String(r[5] || '') });
    });
  }
  return ok_({ log: out });
}

// ============================================================================
// 엔트리포인트
// ============================================================================
function doGet(e) {
  try {
    const p = (e && e.parameter) || {};
    const action = String(p.action || 'me');
    if (action === 'me')         return handleMe_(p);
    if (action === 'users')      return handleListUsers_(p);
    if (action === 'load_admin') return handleLoadAdmin_(p);
    if (action === 'export_admin') return handleExportAdmin_(p);
    if (action === 'export_visits') return handleExportVisits_(p);
    if (action === 'visit_stats') return handleVisitStats_(p);
    if (action === 'load_guam_fcst') return handleLoadGuamFcst_(p);
    if (action === 'load_guam_fcst_log') return handleLoadGuamFcstLog_(p);
    if (action === 'ping')       return ok_({ pong: true });
    return err_('알 수 없는 action: ' + action, 'bad_request');
  } catch (e) {
    return err_(e.toString(), 'internal');
  }
}

function doPost(e) {
  const lock = LockService.getScriptLock();
  try { lock.waitLock(15000); } catch (_) { /* best effort */ }
  try {
    const p = (e && e.parameter) || {};
    let body = {};
    try {
      if (e && e.postData && e.postData.contents) body = JSON.parse(e.postData.contents) || {};
    } catch (_) { body = {}; }
    const action = String(p.action || body.action || 'login');
    if (action === 'login')      return handleLogin_(body);
    if (action === 'users')      return handleUpsertUser_(body, p);
    if (action === 'delete')     return handleDeleteUser_(body, p);
    if (action === 'save_admin') return handleSaveAdmin_(body);
    if (action === 'log_visit')  return handleLogVisit_(body);
    if (action === 'save_guam_fcst') return handleSaveGuamFcst_(body);
    return err_('알 수 없는 action: ' + action, 'bad_request');
  } catch (e) {
    return err_(e.toString(), 'internal');
  } finally {
    try { lock.releaseLock(); } catch (_) { /* noop */ }
  }
}
