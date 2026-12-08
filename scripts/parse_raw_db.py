#!/usr/bin/env python3
"""
parse_raw_db.py — 온북 원시 DB txt 파일 파싱 → JSON 집계
- 27번: FIT(OTA/GOTA) 예약
- 28번: FIT 취소
- 43번: Inbound 예약
- 44번: Inbound 취소
CP949 인코딩, 세미콜론(;) 구분
"""
import os, sys, json, re, logging, glob, unicodedata, pickle
import fs_utils  # macOS NFD→NFC 유니코드 정규화
from pathlib import Path
from collections import defaultdict, Counter
from datetime import datetime, timedelta

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

# ─── 경로 ───
SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_DIR = SCRIPT_DIR.parent
RAW_DB_DIR = PROJECT_DIR / "data" / "raw_db"
OUTPUT_DIR = PROJECT_DIR / "data"

# ─── OTA 채널 매핑 (AGENT명 키워드 → 채널명) ───
OTA_CHANNEL_MAP = {
    "야놀자": "야놀자", "놀유니버스": "야놀자",
    "아고다": "아고다",
    "여기어때": "여기어때", "여기어때컴퍼니": "여기어때",
    "트립닷컴": "트립닷컴",
    "트립비토즈": "트립비토즈",
    "네이버": "네이버",
    "익스피디아": "익스피디아",
    "부킹닷컴": "부킹닷컴", "부킹": "부킹닷컴",
    "쿠팡": "쿠팡",
    "호텔스닷컴": "호텔스닷컴",
    "프리즘": "프리즘",
    "종이비행기": "종이비행기",
    "스마트인피니": "스마트인피니",
    "인터파크": "인터파크",
    "티몬": "티몬",
    "위메프": "위메프",
    "타이드스퀘어": "타이드스퀘어",
    "웹투어": "웹투어",
    "올마이투어": "올마이투어",
    "코이스토리": "코이스토리",
    "마이리얼트립": "마이리얼트립",
    "온라인콘도": "온라인콘도",
    "맥스모바일": "맥스모바일",
    "트립토파즈": "트립토파즈",
    "가자고투어": "가자고투어",
    "플러스앤": "플러스앤",
    "이참조은레저": "이참조은레저",
    "아이러브레저": "아이러브레저",
    "스테이원": "스테이원",
    "새서울여행사": "새서울여행사",
    "샬레코리아": "샬레코리아",
    "웅진컴퍼스": "웅진컴퍼스",
    "기븐존여행클럽": "기븐존여행클럽",
    "레저프라자": "레저프라자",
    "대원관광": "대원관광",
    "다보": "다보",
    "디다트래블": "디다트래블",
    "가고파여행": "가고파여행",
    "호텔패스": "호텔패스",
    "호텔패키지": "호텔패키지",
    "위더스컴즈": "위더스컴즈",
    "콘도닷컴": "콘도닷컴",
    "보군여행사": "보군여행사",
    "이제너두": "이제너두",
    "노랑풍선": "노랑풍선",
    "제주닷컴": "제주닷컴",
    "디어먼데이": "디어먼데이",
    "탐나오": "탐나오",
    "참좋은여행": "참좋은여행",
    "하이월드투어": "하이월드투어",
}

# ─── 세그먼트 분류 ───
def classify_segment(code_num, code_name, agent_name, file_type):
    """변경예약집계코드(숫자/알파) 기준 세그먼트 결정

    - A4, A5 → G-OTA
    - 53, 72  → OTA
    - 58      → Inbound
    - 나머지  → 코드명 그대로 (회원PKG, D멤버스, 일반단체 등)
    """
    num = (code_num or "").strip()
    name = (code_name or "").strip()

    if num in ("A4", "A5"):
        return "G-OTA"
    if num in ("53", "72"):
        return "OTA"
    if num == "58":
        return "Inbound"
    return name if name else "기타"


# ─── 상품카테고리 분류 ───
# 회원번호 86 → 패키지 행. 회원명을 정규화 후 9개 카테고리로 분류.
# 정규화/분류 로직은 scripts/parse_package_trend.py의 canonical 구현을 그대로 사용.
try:
    # 같은 디렉토리이므로 sys.path가 이미 잡혀 있음 (run_*.py에서 진입할 때).
    from parse_package_trend import (normalize_series as _normalize_series,
                                     classify_v4 as _classify_v4,
                                     classify_v4_ctx as _classify_v4_ctx,
                                     ota_chain_nights as _ota_chain_nights)
except ImportError:
    # 직접 실행되는 경로(scripts/ 외부)에서는 명시적으로 추가
    _scripts_dir = os.path.dirname(os.path.abspath(__file__))
    if _scripts_dir not in sys.path:
        sys.path.insert(0, _scripts_dir)
    from parse_package_trend import (normalize_series as _normalize_series,
                                     classify_v4 as _classify_v4,
                                     classify_v4_ctx as _classify_v4_ctx,
                                     ota_chain_nights as _ota_chain_nights)


def classify_product_category(member_num, member_name, nights=0, pkg_class_name='', is_ota_chain=False):
    """회원번호=86 패키지 행 → 9개 카테고리 (룸온니/프로모션, 연박/투나잇, …).
    회원번호 86으로 시작하지 않으면 None (=집계 제외).

    nights(박수)/pkg_class_name(패키지분류코드명)/is_ota_chain(연속 OTA) 문맥으로
    다박 예약을 '연박/투나잇'으로 보강한다(누수버킷 한정).
    """
    num = (member_num or "").strip()
    if not num.startswith("86"):
        return None
    return _classify_v4_ctx(_normalize_series((member_name or "").strip()),
                            nights, pkg_class_name, is_ota_chain)


def extract_channel(agent_name, segment_code=""):
    """AGENT명에서 OTA 채널 추출

    - OTA_CHANNEL_MAP 매핑 있으면 해당 채널명 사용
    - 매핑 없으면 AGENT명 클린업 후 사용하되,
      segment_code(변경예약집계코드)로 세그먼트 귀속 보장:
        A4/A5 → G-OTA 계열, 53/72 → OTA 계열, 58 → Inbound
        그 외 → "미분류"
    """
    if not agent_name:
        # agent_name 없을 때도 segment_code로 분류 시도
        code = (segment_code or "").strip()
        if code in ("A4", "A5"):
            return "기타G-OTA"
        if code in ("53", "72"):
            return "기타OTA"
        if code == "58":
            return "Inbound"
        return "미분류"

    for keyword, channel in OTA_CHANNEL_MAP.items():
        if keyword in agent_name:
            return channel

    # 매핑 안 된 AGENT명 클린업
    cleaned = agent_name
    if cleaned.startswith('OTA_'):
        cleaned = cleaned[4:]
    # 괄호 이후 제거 (예: "스마트인피니(독점)" → "스마트인피니")
    paren_idx = cleaned.find('(')
    if paren_idx > 0:
        cleaned = cleaned[:paren_idx].strip()
    if not cleaned:
        cleaned = None

    # segment_code 기반으로 세그먼트 귀속 보장
    code = (segment_code or "").strip()
    if code in ("A4", "A5"):
        return cleaned if cleaned else "기타G-OTA"
    if code in ("53", "72"):
        return cleaned if cleaned else "기타OTA"
    if code == "58":
        return cleaned if cleaned else "Inbound"
    return "미분류"


# ─── 리드타임 구간 분류 ───
LEAD_TIME_BUCKETS = ['same_day', '1_3d', '4_7d', '1_2w', '2_4w', '1_2m', '2m_plus']

def _lead_time_bucket(days):
    if days <= 0:  return 'same_day'
    if days <= 3:  return '1_3d'
    if days <= 7:  return '4_7d'
    if days <= 14: return '1_2w'
    if days <= 28: return '2_4w'
    if days <= 60: return '1_2m'
    return '2m_plus'

def _parse_ymd(s):
    try:
        return datetime.strptime(s[:8], '%Y%m%d')
    except (ValueError, TypeError):
        return None


# ─── 사업장 → 권역 매핑 (BI REGION_MAP 기준) ───
PROPERTY_REGION = {
    # Vivaldi (비발디파크 권역)
    "비발디": "vivaldi", "소노펠리체": "vivaldi", "소노펫": "vivaldi",
    "펠리체": "vivaldi", "오션월드": "vivaldi",
    # Central (중부 권역)
    "델피노": "central", "양평": "central", "양양": "central",
    "삼척": "central", "단양": "central", "청송": "south",
    "천안": "central", "변산": "central", "오크밸리": "central",
    "르네블루": "central",
    # South (남부 권역)
    "여수": "south", "거제": "south", "남해": "south",
    "진도": "south", "경주": "south", "해운대": "south",
    # APAC (아시아퍼시픽 권역)
    "제주": "apac", "고양": "apac",
    "하이퐁": "apac", "괌": "apac", "하와이": "apac",
}

def get_region(prop_name):
    """사업장명 → 권역 (BI REGION_MAP 기준)"""
    if not prop_name:
        return "unknown"
    for key, region in PROPERTY_REGION.items():
        if key in prop_name:
            return region
    return "unknown"


def normalize_property(prop_name):
    """사업장명 정규화 (변경사업장명 우선)"""
    if not prop_name:
        return "미분류"
    # "02. 소노벨 비발디파크" → "소노벨 비발디파크"
    cleaned = re.sub(r'^\d+\.\s*', '', prop_name).strip()
    # " B · C" 같은 동 정보 제거 → 사업장 단위 집계
    # 하지만 변경사업장명은 이미 정리된 형태
    return cleaned if cleaned else "미분류"


def detect_file_type(filename):
    """파일명에서 데이터 타입 감지: 27, 28, 43, 44"""
    basename = os.path.basename(filename)
    if basename.startswith("27"):
        return "27"
    elif basename.startswith("28"):
        return "28"
    elif basename.startswith("43"):
        return "43"
    elif basename.startswith("44"):
        return "44"
    return None


def _prev_month(ym):
    """'YYYYMM' → 직전월 'YYYYMM'. 빈 값이면 None."""
    if not ym or len(ym) < 6:
        return None
    y, m = int(ym[:4]), int(ym[4:6])
    m -= 1
    if m == 0:
        y, m = y - 1, 12
    return f"{y}{m:02d}"


def _next_month(ym):
    """'YYYYMM' → 다음월 'YYYYMM'. 빈 값이면 None."""
    if not ym or len(ym) < 6:
        return None
    y, m = int(ym[:4]), int(ym[4:6])
    m += 1
    if m == 13:
        y, m = y + 1, 1
    return f"{y}{m:02d}"


def _snapshot_min_stay_month(snapshots, file_type, min_rows=500):
    """스냅샷 파일들이 실제 보유한 최소 stay_month(판매일자[:6]) 반환.
    live 스냅샷은 마감된 과거월을 더 이상 보유하지 않으므로, 재전송 파일이
    '스냅샷 최소월의 직전월'까지 커버해야 누락(예: 4월)이 생기지 않는다.
    소수 잡음월을 무시하려 min_rows 이상인 월만 후보로 본다."""
    encodings = ['cp949', 'euc-kr', 'utf-8']
    counts = defaultdict(int)
    for fp in snapshots:
        for enc in encodings:
            try:
                with open(fp, 'r', encoding=enc) as f:
                    header = f.readline().split(';')
                    col_map = {h.strip(): i for i, h in enumerate(header)}
                    idx = col_map.get('판매일자', col_map.get('입실일자', -1))
                    if idx < 0:
                        break
                    for line in f:
                        parts = line.split(';')
                        if idx >= len(parts):
                            continue
                        d = parts[idx].strip()
                        if len(d) >= 6 and d[:6].isdigit() and d[:6] >= '202601':
                            counts[d[:6]] += 1
                break  # 인코딩 성공 → 다음 파일로
            except (UnicodeDecodeError, LookupError):
                continue
    valid = [ym for ym, c in counts.items() if c >= min_rows]
    if valid:
        return min(valid)
    return min(counts) if counts else None


def parse_and_aggregate(filepath, file_type, agg, min_month=None, max_month=None,
                         cancel_daily_agg=None, pickup_daily_agg=None,
                         lead_time_agg=None, cancel_lead_agg=None,
                         stay_date_agg=None, category_agg=None,
                         pickup_channel_agg=None, cancel_channel_agg=None,
                         chain_set=None):
    """
    단일 txt 파일 파싱 → 바로 agg 딕셔너리에 집계 (메모리 효율)
    agg 키: (사업장, 권역, 투숙월, 채널, 세그먼트, 타입)
    min_month/max_month: 'YYYYMM' 형식, 범위 밖 stay_month 스킵
    """
    encodings = ['cp949', 'euc-kr', 'utf-8']
    is_cancel = file_type in ("28", "44")
    btype = 'cancel' if is_cancel else 'booking'

    for enc in encodings:
        try:
            with open(filepath, 'r', encoding=enc) as f:
                header_line = f.readline().strip()
                headers = header_line.split(';')
                col_map = {h.strip(): i for i, h in enumerate(headers)}

                has_change_prop = '변경사업장명' in col_map
                code_col = '변경예약집계코드명' if '변경예약집계코드명' in col_map else '예약집계명'
                code_num_col = '변경예약집계코드' if '변경예약집계코드' in col_map else '예약집계코드'

                # 컬럼 인덱스 사전 조회 (루프 최적화)
                idx_prop = col_map.get('영업장명', -1)
                idx_cprop = col_map.get('변경사업장명', -1) if has_change_prop else -1
                idx_selldate = col_map.get('판매일자', -1)  # 투숙일자 = 판매일자
                idx_checkin = col_map.get('입실일자', -1)    # fallback
                idx_code = col_map.get(code_col, -1)
                idx_code_num = col_map.get(code_num_col, -1)
                idx_agent = col_map.get('AGENT명', -1)
                idx_rooms = col_map.get('객실수', -1)
                idx_1night = col_map.get('1박객실료', -1)    # REV 계산 기준
                idx_cancel_date = col_map.get('취소일자', -1)      # col33: 28/44 파일
                idx_pickup_date = col_map.get('최초입력일자', -1)  # col27: 27/43 파일
                idx_member_num = col_map.get('회원번호', -1)      # 회원번호 (86xx = 패키지)
                idx_member = col_map.get('회원명', -1)            # 거래처명
                idx_user = col_map.get('이용자명', -1)            # 예약자명
                idx_rsv_status = col_map.get('예약상태', -1)      # 노쇼 필터
                idx_category_name = col_map.get('변경예약집계코드명', -1)  # 상품카테고리명
                idx_nights = col_map.get('박수', -1)                # 다박 승격용
                idx_pkgcls = col_map.get('패키지분류코드명', -1)    # 연박 프로모션 태그
                idx_roomtype = col_map.get('객실타입', -1)          # 연속 OTA 체인 gid
                _chain = chain_set or set()

                line_count = 0
                ok_count = 0
                error_count = 0
                seen_hashes = set()                              # 행 단위 중복 제거 (해시 기반, 메모리 절약)

                for line in f:
                    line_count += 1

                    # ── 행 단위 중복 제거 (해시) ──
                    line_stripped = line.rstrip('\n\r')
                    h = hash(line_stripped)
                    if h in seen_hashes:
                        continue
                    seen_hashes.add(h)
                    parts = line.split(';')
                    plen = len(parts)

                    try:
                        # 사업장명
                        prop_raw = parts[idx_prop] if idx_prop >= 0 and idx_prop < plen else ''
                        cprop = parts[idx_cprop].strip() if idx_cprop >= 0 and idx_cprop < plen else ''
                        prop_name = normalize_property(cprop) if cprop else normalize_property(prop_raw)

                        # 투숙일자 = 판매일자 (연박은 판매일자가 매일 반복)
                        sell_date = parts[idx_selldate].strip() if idx_selldate >= 0 and idx_selldate < plen else ''
                        if len(sell_date) < 6:
                            # fallback to 입실일자
                            sell_date = parts[idx_checkin].strip() if idx_checkin >= 0 and idx_checkin < plen else ''
                            if len(sell_date) < 6:
                                continue
                        stay_month = sell_date[:6]

                        # 월 필터
                        if min_month and stay_month < min_month:
                            continue
                        if max_month and stay_month > max_month:
                            continue

                        # 코드번호, 코드명, AGENT명
                        code_num  = parts[idx_code_num].strip() if idx_code_num >= 0 and idx_code_num < plen else ''
                        code_name = parts[idx_code].strip() if idx_code >= 0 and idx_code < plen else ''
                        agent_name = parts[idx_agent].strip() if idx_agent >= 0 and idx_agent < plen else ''

                        # 숫자
                        def _int(idx):
                            if idx >= 0 and idx < plen:
                                v = parts[idx].strip()
                                return int(v) if v else 0
                            return 0

                        rooms = _int(idx_rooms)
                        night_rate = _int(idx_1night)

                        # ── 노쇼: OTB 기준과 맞추기 위해 포함 (제거하지 않음) ──
                        # if idx_rsv_status >= 0 and idx_rsv_status < plen:
                        #     rsv_status = parts[idx_rsv_status].strip()
                        #     if rsv_status == '노쇼':
                        #         continue

                        # ── 거래처 제거: 예약자명 == 거래처명(회원명) ──
                        # Inbound(코드58)는 여행사 대행예약이라 회원명=이용자명이 정상 → 예외
                        if idx_member >= 0 and idx_user >= 0 and idx_member < plen and idx_user < plen:
                            member_name = parts[idx_member].strip()
                            user_name = parts[idx_user].strip()
                            if member_name and user_name and member_name == user_name:
                                if code_num != '58':
                                    continue

                        # ── 매출조정 제거 ──
                        if idx_member >= 0 and idx_member < plen and '매출조정' in parts[idx_member]:
                            continue
                        if idx_user >= 0 and idx_user < plen and '매출조정' in parts[idx_user]:
                            continue

                        # BI 로직:
                        # - 판매일자 기준 DB → 연박은 매일 반복 기록됨
                        # - RN = 객실수 (박수 제외, 각 행이 이미 1박 단위)
                        rn = rooms if rooms > 0 else 1

                        # REV = 1박객실료 × 객실수 ÷ 1.1 (VAT 제외, BI Power Query 동일 로직)
                        rev = int(night_rate * rn / 1.1)

                        region = get_region(prop_name)
                        channel = extract_channel(agent_name, code_num)
                        segment = classify_segment(code_num, code_name, agent_name, file_type)

                        key = (prop_name, region, stay_month, channel, segment, btype)
                        agg[key]['rn'] += rn
                        agg[key]['rev'] += rev
                        agg[key]['count'] += 1
                        ok_count += 1

                        # 상품카테고리별 집계: 회원번호 86xx(패키지) → 9개 카테고리
                        # 27(예약)만 사용 — 동기간이 아닌 경우 취소(28) 불필요
                        if category_agg is not None and file_type == "27":
                            mem_num = parts[idx_member_num].strip() if 0 <= idx_member_num < plen else ''
                            mem_name = parts[idx_member].strip() if 0 <= idx_member < plen else ''
                            nights = parts[idx_nights].strip() if 0 <= idx_nights < plen else ''
                            pkgcls = parts[idx_pkgcls].strip() if 0 <= idx_pkgcls < plen else ''
                            is_chain = False
                            if (_chain and 0 <= idx_user < plen and 0 <= idx_prop < plen
                                    and 0 <= idx_roomtype < plen and 0 <= idx_checkin < plen):
                                gid_key = (parts[idx_user].strip(), parts[idx_prop].strip(),
                                           parts[idx_roomtype].strip(), mem_name,
                                           parts[idx_checkin].strip()[:8])
                                is_chain = gid_key in _chain
                            cat_name = classify_product_category(mem_num, mem_name, nights, pkgcls, is_chain)
                            if cat_name:  # 회원번호 86xx만 집계
                                cat_key = (cat_name, prop_name, stay_month, btype)
                                category_agg[cat_key]['rn'] += rn
                                category_agg[cat_key]['rev'] += rev

                        # 투숙일별 집계 (sell_date YYYYMMDD 단위)
                        if stay_date_agg is not None and len(sell_date) >= 8:
                            sd_key = (sell_date[:8], prop_name, segment, btype)
                            stay_date_agg[sd_key]['rn'] += rn
                            stay_date_agg[sd_key]['rev'] += rev

                        # 취소일자 기반 집계 (28/44)
                        if is_cancel and cancel_daily_agg is not None and idx_cancel_date >= 0 and idx_cancel_date < plen:
                            cancel_date_str = parts[idx_cancel_date].strip()
                            if len(cancel_date_str) >= 8:
                                ckey = (cancel_date_str[:8], prop_name, region, segment, stay_month)
                                cancel_daily_agg[ckey]['rn'] += rn
                                cancel_daily_agg[ckey]['rev'] += rev
                                # 채널×취소일별 직접 집계 (비례 배분 금지, 원본 합산)
                                # 27/28(OTA)만 — 43/44(Inbound)는 거래처별 페이지에서 제외
                                if cancel_channel_agg is not None and file_type == "28":
                                    cck = (cancel_date_str[:8], channel, stay_month)
                                    cancel_channel_agg[cck]['rn'] += rn
                                    cancel_channel_agg[cck]['rev'] += rev

                        # 최초입력일자 기반 픽업 집계 (27/43 + 28/44): 취소파일도 포함해야 today_booking 정확
                        if pickup_daily_agg is not None and idx_pickup_date >= 0 and idx_pickup_date < plen:
                            pickup_date_str = parts[idx_pickup_date].strip()
                            if len(pickup_date_str) >= 8:
                                pkey = (pickup_date_str[:8], prop_name, region, segment, stay_month)
                                pickup_daily_agg[pkey]['rn'] += rn
                                pickup_daily_agg[pkey]['rev'] += rev
                                # 채널×픽업일별 직접 집계 (비례 배분 금지, 원본 합산)
                                # 27(OTA 예약)만 — 43(Inbound 예약)은 거래처별 페이지에서 제외
                                if pickup_channel_agg is not None and not is_cancel and file_type == "27":
                                    pck = (pickup_date_str[:8], channel, stay_month)
                                    pickup_channel_agg[pck]['rn'] += rn
                                    pickup_channel_agg[pck]['rev'] += rev

                        # 리드타임 집계 (27/43): 판매일자 - 최초입력일자
                        if not is_cancel and lead_time_agg is not None and idx_pickup_date >= 0 and idx_pickup_date < plen:
                            entry_str = parts[idx_pickup_date].strip()
                            d_sell = _parse_ymd(sell_date)
                            d_entry = _parse_ymd(entry_str)
                            if d_sell and d_entry:
                                lt_days = (d_sell - d_entry).days
                                if lt_days >= 0:
                                    lead_time_agg[(prop_name, stay_month, _lead_time_bucket(lt_days))]['rn'] += rn

                        # 취소 리드타임 집계 (28/44): 취소일자 - 최초입력일자
                        if is_cancel and cancel_lead_agg is not None \
                                and idx_cancel_date >= 0 and idx_cancel_date < plen \
                                and idx_pickup_date >= 0 and idx_pickup_date < plen:
                            cdate_str = parts[idx_cancel_date].strip()
                            entry_str = parts[idx_pickup_date].strip()
                            d_cancel = _parse_ymd(cdate_str)
                            d_entry = _parse_ymd(entry_str)
                            if d_cancel and d_entry:
                                cl_days = (d_cancel - d_entry).days
                                if cl_days >= 0:
                                    cancel_lead_agg[(stay_month, _lead_time_bucket(cl_days))]['rn'] += rn

                    except (IndexError, ValueError):
                        error_count += 1
                        continue

                logger.info(f"  파싱 완료: {line_count:,}행 읽음, {ok_count:,}행 성공, {error_count:,}행 오류")
                return ok_count

        except UnicodeDecodeError:
            continue

    logger.error(f"  인코딩 감지 실패: {filepath}")
    return 0


# 예약파일·취소파일 공통으로 '같은 예약의 같은 박'을 가리키는 열
_LIVE_KEY_COLS = ('판매일자', '영업장', '회원번호', '이용자명', '객실타입', '최초입력일시', '입실일자', '퇴실일자')


def booking_extract_info(filepaths, base_date_str, stay_prefix=None):
    """예약파일(27/43)을 뽑은 시점과, 그때 살아 있던 예약(박 단위) 키.

    재전송 예약파일을 연말 전에 받으면(2025년분 = 2025-12-15 00:16 추출) 추출 뒤에 취소된 건이
    예약파일('예약' 상태)과 취소파일 양쪽에 남는다. 동기간 = 예약파일 + 취소복원 이라서
    이 건을 취소복원에서 또 더하면 두 번 잡힌다 → parse_yoy_adjustments 가 이 정보로 뺀다.

    반환 {'ts': 최대 최초입력일시, 'date': 'YYYYMMDD', 'live': Counter(키), 'active': bool, 'pending': int}
      active: 추출 시점에 투숙 전 '예약' 건이 남아 있음(연도 중에 뽑은 파일) → 보정 적용.
              연말 뒤에 뽑은 파일은 추출 뒤 취소가 없으므로 손대지 않는다.
    """
    ts_max = ''
    live = Counter()
    sell_dates = Counter()
    for fp in filepaths:
        with open(fp, 'r', encoding='cp949', errors='replace') as f:
            cm = {h.strip(): i for i, h in enumerate(f.readline().strip().split(';'))}
            key_idx = [cm.get(c, -1) for c in _LIVE_KEY_COLS]
            i_ts, i_pk = cm.get('최초입력일시', -1), cm.get('최초입력일자', -1)
            i_st, i_sd = cm.get('예약상태', -1), cm.get('판매일자', -1)
            if min(i_ts, i_pk, i_st, i_sd) < 0:
                continue
            need = max(i_ts, i_pk, i_st, i_sd)
            for line in f:
                p = line.rstrip('\n\r').split(';')
                if len(p) <= need:
                    continue
                ts = p[i_ts].strip()
                if ts > ts_max:
                    ts_max = ts
                st = p[i_st].strip()
                if st == '퇴실':          # 이미 나간 박은 뒤에 취소될 수 없음
                    continue
                sd = p[i_sd].strip()
                if st == '예약':
                    sell_dates[sd[:8]] += 1
                if p[i_pk].strip()[:8] > base_date_str:
                    continue
                if stay_prefix and not sd.startswith(stay_prefix):
                    continue
                live[tuple(p[i].strip() if 0 <= i < len(p) else '' for i in key_idx)] += 1
    date = re.sub(r'\D', '', ts_max[:10])
    pending = sum(v for d, v in sell_dates.items() if d > date)
    return {'ts': ts_max, 'date': date, 'live': live, 'active': len(date) == 8 and pending >= 100,
            'pending': pending}


def parse_yoy_adjustments(filepath, base_date_str, adj_by_month, adj_by_prop, adj_by_segment=None, adj_by_prop_seg=None, adj_by_channel_seg=None, adj_by_prop_channel_seg=None, stay_prefix=None, extract=None, stats=None):
    """28/44 취소파일에서 동기간 보정값 추출 (OTB 세그먼트 기준).

    조건: 최초입력일자(col27) ≤ base_date_str AND 취소일자(col33) > base_date_str
    해당 건은 기준일 당시 예약 중이었으나 이후 취소된 것 → 보정값으로 합산
    예약파일(parse_yoy_bookings)과 같은 규칙: 거래처(회원명=이용자명, Inbound 예외)·매출조정 제외,
    REV = 1박객실료 × 객실수 ÷ 1.1.
    extract(booking_extract_info)가 있으면 예약파일 추출 뒤에 취소된 건은 빼는다 —
    추출 당시 예약파일에 살아 있어 이미 동기간에 들어가 있다. 추출 당일 취소는 예약파일에 같은 건이 있을 때만 뺀다.
    stats(dict)에 뺀 객실수를 기록: dup_rn(이중 계산), filtered_rn(거래처·매출조정).
    """
    encodings = ['cp949', 'euc-kr', 'utf-8']

    for enc in encodings:
        try:
            with open(filepath, 'r', encoding=enc) as f:
                header_line = f.readline().strip()
                headers = header_line.split(';')
                col_map = {h.strip(): i for i, h in enumerate(headers)}

                has_change_prop = '변경사업장명' in col_map
                code_col = '변경예약집계코드명' if '변경예약집계코드명' in col_map else '예약집계명'
                code_num_col = '변경예약집계코드' if '변경예약집계코드' in col_map else '예약집계코드'

                idx_prop      = col_map.get('영업장명', -1)
                idx_cprop     = col_map.get('변경사업장명', -1) if has_change_prop else -1
                idx_selldate  = col_map.get('판매일자', -1)
                idx_checkin   = col_map.get('입실일자', -1)
                idx_code_num  = col_map.get(code_num_col, -1)
                idx_code      = col_map.get(code_col, -1)
                idx_agent     = col_map.get('AGENT명', -1)
                idx_pickup    = col_map.get('최초입력일자', -1)
                idx_pickup_ts = col_map.get('최초입력일시', -1)
                idx_cancel    = col_map.get('취소일자', -1)
                idx_rooms     = col_map.get('객실수', -1)
                idx_1night    = col_map.get('1박객실료', -1)
                idx_member    = col_map.get('회원명', -1)
                idx_user      = col_map.get('이용자명', -1)
                key_idx       = [col_map.get(c, -1) for c in _LIVE_KEY_COLS]
                use_extract   = bool(extract and extract.get('active'))

                ok_count = 0
                for line in f:
                    parts = line.split(';')
                    plen = len(parts)
                    try:
                        if idx_pickup < 0 or idx_pickup >= plen:
                            continue
                        pickup_str = parts[idx_pickup].strip()
                        if len(pickup_str) < 8:
                            continue

                        if idx_cancel < 0 or idx_cancel >= plen:
                            continue
                        cancel_str = parts[idx_cancel].strip()
                        if len(cancel_str) < 8:
                            continue

                        # 핵심 조건: 최초입력일자 ≤ base_date AND 취소일자 > base_date
                        if pickup_str[:8] > base_date_str:
                            continue
                        if cancel_str[:8] <= base_date_str:
                            continue

                        # OTB 세그먼트 필터 (OTA, G-OTA, Inbound만)
                        code_num  = parts[idx_code_num].strip() if idx_code_num >= 0 and idx_code_num < plen else ''
                        code_name = parts[idx_code].strip()     if idx_code >= 0 and idx_code < plen else ''
                        agent_nm  = parts[idx_agent].strip()    if idx_agent >= 0 and idx_agent < plen else ''
                        segment   = classify_segment(code_num, code_name, agent_nm, "28")
                        if segment not in ("OTA", "G-OTA", "Inbound"):
                            continue

                        # 사업장명
                        prop_raw  = parts[idx_prop].strip()  if idx_prop >= 0 and idx_prop < plen else ''
                        cprop     = parts[idx_cprop].strip() if idx_cprop >= 0 and idx_cprop < plen else ''
                        prop_name = normalize_property(cprop) if cprop else normalize_property(prop_raw)

                        # 투숙월
                        sell_date = parts[idx_selldate].strip() if idx_selldate >= 0 and idx_selldate < plen else ''
                        if len(sell_date) < 6:
                            sell_date = parts[idx_checkin].strip() if idx_checkin >= 0 and idx_checkin < plen else ''
                            if len(sell_date) < 6:
                                continue
                        stay_month = sell_date[:6]
                        # 연도 경계: 익년 폴더는 익년 투숙월만 (전년 폴더와 중복 방지)
                        if stay_prefix and not stay_month.startswith(stay_prefix):
                            continue

                        # 수량
                        rooms_str = parts[idx_rooms].strip()  if idx_rooms >= 0 and idx_rooms < plen else ''
                        rooms = int(rooms_str) if rooms_str else 0
                        rn = rooms if rooms > 0 else 1
                        rate_str  = parts[idx_1night].strip() if idx_1night >= 0 and idx_1night < plen else ''
                        night_rate = int(rate_str) if rate_str else 0
                        # REV = 1박객실료 × 객실수 ÷ 1.1 (VAT 제외) — 예약파일·본 집계와 같은 정본 규칙
                        rev = int(night_rate * rn / 1.1)

                        # 거래처·매출조정 제거 — 예약파일(parse_yoy_bookings)과 같은 규칙
                        member_name = parts[idx_member].strip() if 0 <= idx_member < plen else ''
                        user_name   = parts[idx_user].strip()   if 0 <= idx_user < plen else ''
                        if (member_name and user_name and member_name == user_name and code_num != '58') \
                                or '매출조정' in member_name or '매출조정' in user_name:
                            if stats is not None:
                                stats['filtered_rn'] = stats.get('filtered_rn', 0) + rn
                            continue

                        # 예약파일 추출 뒤 취소 → 추출 당시 예약파일에 살아 있어 이미 동기간에 포함됨
                        if use_extract:
                            ts_in = parts[idx_pickup_ts].strip() if 0 <= idx_pickup_ts < plen else ''
                            if ts_in and ts_in <= extract['ts']:
                                cx = cancel_str[:8]
                                dup = cx > extract['date']
                                if not dup and cx == extract['date']:
                                    k = tuple(parts[i].strip() if 0 <= i < plen else '' for i in key_idx)
                                    if extract['live'].get(k, 0) > 0:
                                        extract['live'][k] -= 1
                                        dup = True
                                if dup:
                                    if stats is not None:
                                        stats['dup_rn'] = stats.get('dup_rn', 0) + rn
                                    continue

                        adj_by_month[stay_month]['rn']  += rn
                        adj_by_month[stay_month]['rev'] += rev
                        adj_by_prop[prop_name][stay_month]['rn']  += rn
                        adj_by_prop[prop_name][stay_month]['rev'] += rev
                        if adj_by_segment is not None:
                            adj_by_segment[segment][stay_month]['rn']  += rn
                            adj_by_segment[segment][stay_month]['rev'] += rev
                        if adj_by_prop_seg is not None:
                            adj_by_prop_seg[prop_name][segment][stay_month]['rn']  += rn
                            adj_by_prop_seg[prop_name][segment][stay_month]['rev'] += rev
                        if adj_by_channel_seg is not None:
                            channel_nm = extract_channel(agent_nm, code_num)
                            if channel_nm not in ('기타', '미분류'):
                                adj_by_channel_seg[channel_nm][segment][stay_month]['rn']  += rn
                                adj_by_channel_seg[channel_nm][segment][stay_month]['rev'] += rev
                                if adj_by_prop_channel_seg is not None:
                                    adj_by_prop_channel_seg[prop_name][channel_nm][segment][stay_month]['rn']  += rn
                                    adj_by_prop_channel_seg[prop_name][channel_nm][segment][stay_month]['rev'] += rev
                        ok_count += 1

                    except (IndexError, ValueError):
                        continue

                logger.info(f"    YoY보정: {ok_count:,}건 추출 (base={base_date_str})")
                return ok_count

        except UnicodeDecodeError:
            continue

    logger.error(f"  YoY보정 인코딩 실패: {filepath}")
    return 0


def parse_yoy_bookings(filepath, base_date_str, orig_by_prop, orig_by_seg, orig_by_prop_seg=None, orig_by_channel_seg=None, orig_by_prop_channel_seg=None, stay_prefix=None):
    """27/43 예약파일에서 최초입력일자 ≤ base_date인 레코드만 집계.

    동기간 OTB 산출을 위해 기준일 이전에 생성된 예약만 카운트.
    orig_by_prop[prop][month] += {rn, rev}
    orig_by_seg[segment][month] += {rn, rev}
    orig_by_prop_seg[prop][segment][month] += {rn, rev}  (optional)
    """
    encodings = ['cp949', 'euc-kr', 'utf-8']

    for enc in encodings:
        try:
            with open(filepath, 'r', encoding=enc) as f:
                header_line = f.readline().strip()
                headers = header_line.split(';')
                col_map = {h.strip(): i for i, h in enumerate(headers)}

                has_change_prop = '변경사업장명' in col_map
                code_col = '변경예약집계코드명' if '변경예약집계코드명' in col_map else '예약집계명'
                code_num_col = '변경예약집계코드' if '변경예약집계코드' in col_map else '예약집계코드'

                idx_prop      = col_map.get('영업장명', -1)
                idx_cprop     = col_map.get('변경사업장명', -1) if has_change_prop else -1
                idx_selldate  = col_map.get('판매일자', -1)
                idx_checkin   = col_map.get('입실일자', -1)
                idx_code_num  = col_map.get(code_num_col, -1)
                idx_code      = col_map.get(code_col, -1)
                idx_agent     = col_map.get('AGENT명', -1)
                idx_pickup    = col_map.get('최초입력일자', -1)
                idx_rooms     = col_map.get('객실수', -1)
                idx_1night    = col_map.get('1박객실료', -1)
                idx_member    = col_map.get('회원명', -1)
                idx_user      = col_map.get('이용자명', -1)

                ok_count = 0
                seen_hashes = set()
                for line in f:
                    line_stripped = line.rstrip('\n\r')
                    h = hash(line_stripped)
                    if h in seen_hashes:
                        continue
                    seen_hashes.add(h)
                    parts = line.split(';')
                    plen = len(parts)
                    try:
                        # 최초입력일자 필터: base_date 이전 예약만
                        if idx_pickup < 0 or idx_pickup >= plen:
                            continue
                        pickup_str = parts[idx_pickup].strip()
                        if len(pickup_str) < 8:
                            continue
                        if pickup_str[:8] > base_date_str:
                            continue

                        # OTB 세그먼트 필터
                        code_num  = parts[idx_code_num].strip() if idx_code_num >= 0 and idx_code_num < plen else ''
                        code_name = parts[idx_code].strip()     if idx_code >= 0 and idx_code < plen else ''
                        agent_nm  = parts[idx_agent].strip()    if idx_agent >= 0 and idx_agent < plen else ''
                        file_type = detect_file_type(Path(filepath).name)
                        segment   = classify_segment(code_num, code_name, agent_nm, file_type)
                        if segment not in ("OTA", "G-OTA", "Inbound"):
                            continue

                        # 거래처 제거 (Inbound 예외)
                        if idx_member >= 0 and idx_user >= 0 and idx_member < plen and idx_user < plen:
                            member_name = parts[idx_member].strip()
                            user_name = parts[idx_user].strip()
                            if member_name and user_name and member_name == user_name:
                                if code_num != '58':
                                    continue

                        # 매출조정 제거
                        if idx_member >= 0 and idx_member < plen and '매출조정' in parts[idx_member]:
                            continue
                        if idx_user >= 0 and idx_user < plen and '매출조정' in parts[idx_user]:
                            continue

                        # 사업장명
                        prop_raw  = parts[idx_prop].strip()  if idx_prop >= 0 and idx_prop < plen else ''
                        cprop     = parts[idx_cprop].strip() if idx_cprop >= 0 and idx_cprop < plen else ''
                        prop_name = normalize_property(cprop) if cprop else normalize_property(prop_raw)

                        # 투숙월
                        sell_date = parts[idx_selldate].strip() if idx_selldate >= 0 and idx_selldate < plen else ''
                        if len(sell_date) < 6:
                            sell_date = parts[idx_checkin].strip() if idx_checkin >= 0 and idx_checkin < plen else ''
                            if len(sell_date) < 6:
                                continue
                        stay_month = sell_date[:6]
                        # 연도 경계: 익년 폴더는 익년 투숙월만 (전년 폴더와 중복 방지)
                        if stay_prefix and not stay_month.startswith(stay_prefix):
                            continue

                        # 수량
                        rooms_str = parts[idx_rooms].strip()  if idx_rooms >= 0 and idx_rooms < plen else ''
                        rooms = int(rooms_str) if rooms_str else 0
                        rn = rooms if rooms > 0 else 1
                        rate_str  = parts[idx_1night].strip() if idx_1night >= 0 and idx_1night < plen else ''
                        night_rate = int(rate_str) if rate_str else 0
                        rev = int(night_rate * rn / 1.1)

                        orig_by_prop[prop_name][stay_month]['rn']  += rn
                        orig_by_prop[prop_name][stay_month]['rev'] += rev
                        orig_by_seg[segment][stay_month]['rn']  += rn
                        orig_by_seg[segment][stay_month]['rev'] += rev
                        if orig_by_prop_seg is not None:
                            orig_by_prop_seg[prop_name][segment][stay_month]['rn']  += rn
                            orig_by_prop_seg[prop_name][segment][stay_month]['rev'] += rev
                        if orig_by_channel_seg is not None:
                            channel_nm = extract_channel(agent_nm, code_num)
                            if channel_nm not in ('기타', '미분류'):
                                orig_by_channel_seg[channel_nm][segment][stay_month]['rn']  += rn
                                orig_by_channel_seg[channel_nm][segment][stay_month]['rev'] += rev
                                if orig_by_prop_channel_seg is not None:
                                    orig_by_prop_channel_seg[prop_name][channel_nm][segment][stay_month]['rn']  += rn
                                    orig_by_prop_channel_seg[prop_name][channel_nm][segment][stay_month]['rev'] += rev
                        ok_count += 1

                    except (IndexError, ValueError):
                        continue

                return ok_count

        except UnicodeDecodeError:
            continue

    logger.error(f"  YoY예약 인코딩 실패: {filepath}")
    return 0


def build_summary(agg, cancel_daily_agg=None, pickup_daily_agg=None,
                  lead_time_agg=None, cancel_lead_agg=None,
                  stay_date_agg=None, category_agg=None,
                  pickup_channel_agg=None, cancel_channel_agg=None):
    """집계 → JSON-serializable 구조"""

    # 1) 월별 총괄 (전체 사업장)
    monthly_total = defaultdict(lambda: {'booking_rn': 0, 'booking_rev': 0, 'cancel_rn': 0, 'cancel_rev': 0})

    # 2) 사업장별 월별
    prop_monthly = defaultdict(lambda: defaultdict(lambda: {'booking_rn': 0, 'booking_rev': 0, 'cancel_rn': 0, 'cancel_rev': 0}))

    # 3) 채널별 월별
    channel_monthly = defaultdict(lambda: defaultdict(lambda: {'booking_rn': 0, 'booking_rev': 0, 'cancel_rn': 0, 'cancel_rev': 0}))

    # 4) 권역별 월별
    region_monthly = defaultdict(lambda: defaultdict(lambda: {'booking_rn': 0, 'booking_rev': 0, 'cancel_rn': 0, 'cancel_rev': 0}))

    # 5) 세그먼트별 월별
    segment_monthly = defaultdict(lambda: defaultdict(lambda: {'booking_rn': 0, 'booking_rev': 0, 'cancel_rn': 0, 'cancel_rev': 0}))

    # 6) 사업장×채널별 월별
    prop_channel_monthly = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'booking_rn': 0, 'booking_rev': 0, 'cancel_rn': 0, 'cancel_rev': 0})))

    # 7) 권역×세그먼트별 월별
    region_segment_monthly = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'booking_rn': 0, 'booking_rev': 0, 'cancel_rn': 0, 'cancel_rev': 0})))

    # 8) 사업장×세그먼트별 월별
    prop_segment_monthly = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'booking_rn': 0, 'booking_rev': 0, 'cancel_rn': 0, 'cancel_rev': 0})))

    # 9) 채널×세그먼트별 월별 (채널별 OTA/G-OTA 구분용)
    channel_segment_monthly = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'booking_rn': 0, 'booking_rev': 0, 'cancel_rn': 0, 'cancel_rev': 0})))

    # 10) 사업장×채널×세그먼트별 월별 (채널 하위 사업장 세그먼트 필터용)
    prop_channel_segment_monthly = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'booking_rn': 0, 'booking_rev': 0, 'cancel_rn': 0, 'cancel_rev': 0}))))

    for (prop, region, month, channel, segment, btype), vals in agg.items():
        rn = vals['rn']
        rev = vals['rev']

        prefix = 'booking' if btype == 'booking' else 'cancel'

        monthly_total[month][f'{prefix}_rn'] += rn
        monthly_total[month][f'{prefix}_rev'] += rev

        prop_monthly[prop][month][f'{prefix}_rn'] += rn
        prop_monthly[prop][month][f'{prefix}_rev'] += rev

        channel_monthly[channel][month][f'{prefix}_rn'] += rn
        channel_monthly[channel][month][f'{prefix}_rev'] += rev

        region_monthly[region][month][f'{prefix}_rn'] += rn
        region_monthly[region][month][f'{prefix}_rev'] += rev

        segment_monthly[segment][month][f'{prefix}_rn'] += rn
        segment_monthly[segment][month][f'{prefix}_rev'] += rev

        prop_channel_monthly[prop][channel][month][f'{prefix}_rn'] += rn
        prop_channel_monthly[prop][channel][month][f'{prefix}_rev'] += rev

        region_segment_monthly[region][segment][month][f'{prefix}_rn'] += rn
        region_segment_monthly[region][segment][month][f'{prefix}_rev'] += rev

        prop_segment_monthly[prop][segment][month][f'{prefix}_rn'] += rn
        prop_segment_monthly[prop][segment][month][f'{prefix}_rev'] += rev

        channel_segment_monthly[channel][segment][month][f'{prefix}_rn'] += rn
        channel_segment_monthly[channel][segment][month][f'{prefix}_rev'] += rev

        prop_channel_segment_monthly[prop][channel][segment][month][f'{prefix}_rn'] += rn
        prop_channel_segment_monthly[prop][channel][segment][month][f'{prefix}_rev'] += rev

    def calc_adr(d):
        """
        BI 로직 적용:
        - 27/43 예약파일 = 확정(active) 예약만 포함 (취소건 미포함)
        - 28/44 취소파일 = 취소건만 별도 기록
        - 따라서 net_rn = booking_rn (이미 순수 확정 RNS)
        - REV: 원 → 백만원 (÷1,000,000) — 1박객실료×객실수/1.1 (VAT제외) 파싱 단계에서 적용 완료
        - ADR: REV(백만원) × 1000 ÷ RNS → 천원 단위
        """
        # 예약파일(27/43)은 확정건만 포함 → booking_rn이 곧 Net RNS
        net_rn = d.get('booking_rn', 0)
        net_rev_won = d.get('booking_rev', 0)  # 원 단위

        # REV: 원 → 백만원
        booking_rev_m = round(d.get('booking_rev', 0) / 1_000_000, 2)
        cancel_rev_m = round(d.get('cancel_rev', 0) / 1_000_000, 2)
        net_rev_m = round(net_rev_won / 1_000_000, 2)

        # ADR: REV(백만원) × 1000 ÷ RNS → 천원
        adr_k = round((net_rev_m * 1000) / net_rn) if net_rn > 0 else 0

        # 취소율 / Wash Rate: cancel_rn / (booking_rn + cancel_rn) * 100
        gross_rn = d.get('booking_rn', 0) + d.get('cancel_rn', 0)
        wash_rate = round(d.get('cancel_rn', 0) / gross_rn * 100, 1) if gross_rn > 0 else 0.0
        retention_rate = round(100 - wash_rate, 1)

        return {
            'booking_rn': d.get('booking_rn', 0),
            'cancel_rn': d.get('cancel_rn', 0),
            'gross_rn': gross_rn,
            'net_rn': net_rn,
            'booking_rev': booking_rev_m,   # 백만원
            'cancel_rev': cancel_rev_m,     # 백만원
            'net_rev': net_rev_m,           # 백만원
            'adr': adr_k,                   # 천원
            'cancel_rate': wash_rate,       # % (= wash_rate)
            'wash_rate': wash_rate,         # %
            'retention_rate': retention_rate,  # %
        }

    # JSON 변환
    result = {
        'generated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        'monthly_total': {m: calc_adr(v) for m, v in sorted(monthly_total.items())},
        'by_property': {
            p: {m: calc_adr(v) for m, v in sorted(months.items())}
            for p, months in sorted(prop_monthly.items())
        },
        'by_channel': {
            c: {m: calc_adr(v) for m, v in sorted(months.items())}
            for c, months in sorted(channel_monthly.items())
            if c not in ('기타', '미분류')
        },
        'by_region': {
            r: {m: calc_adr(v) for m, v in sorted(months.items())}
            for r, months in sorted(region_monthly.items())
        },
        'by_segment': {
            s: {m: calc_adr(v) for m, v in sorted(months.items())}
            for s, months in sorted(segment_monthly.items())
            if s != '기타'
        },
        'by_property_channel': {
            p: {
                c: {m: calc_adr(v) for m, v in sorted(months.items())}
                for c, months in sorted(channels.items())
            }
            for p, channels in sorted(prop_channel_monthly.items())
        },
        'by_region_segment': {
            r: {
                s: {m: calc_adr(v) for m, v in sorted(months.items())}
                for s, months in sorted(segs.items())
            }
            for r, segs in sorted(region_segment_monthly.items())
        },
        'by_property_segment': {
            p: {
                s: {m: calc_adr(v) for m, v in sorted(months.items())}
                for s, months in sorted(segs.items())
                if s != '기타'
            }
            for p, segs in sorted(prop_segment_monthly.items())
        },
        'by_channel_segment': {
            c: {
                s: {m: calc_adr(v) for m, v in sorted(months.items())}
                for s, months in sorted(segs.items())
                if s != '기타'
            }
            for c, segs in sorted(channel_segment_monthly.items())
            if c not in ('기타', '미분류')
        },
        'by_property_channel_segment': {
            p: {
                c: {
                    s: {m: calc_adr(v) for m, v in sorted(months.items())}
                    for s, months in sorted(segs.items())
                    if s != '기타'
                }
                for c, segs in sorted(channels.items())
            }
            for p, channels in sorted(prop_channel_segment_monthly.items())
        },
    }

    # 메타 정보
    all_months = sorted(monthly_total.keys())
    all_years = sorted(set(m[:4] for m in all_months))
    all_props = sorted(prop_monthly.keys())
    all_channels = sorted(c for c in channel_monthly.keys() if c not in ('기타', '미분류'))
    all_regions = sorted(region_monthly.keys())

    # 사업장→권역 매핑 (HTML 필터에서 사용)
    prop_region_map = {p: get_region(p) for p in all_props}

    result['meta'] = {
        'years': all_years,
        'months': all_months,
        'properties': all_props,
        'channels': all_channels,
        'regions': all_regions,
        'segments': sorted(s for s in segment_monthly.keys() if s != '기타'),
        'total_rows': sum(v['count'] for v in agg.values()),
        'property_region_map': prop_region_map,
    }

    def _to_m(raw_won):
        return round(raw_won / 1_000_000, 2)

    # 3단계: 취소일자 기반 일별 취소 집계 (키: cday, prop, region, segment, stay_month)
    _cd = defaultdict(lambda: {'rn': 0, 'rev': 0})
    _cd_seg = defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0}))
    _cd_prop = defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0}))
    _cd_prop_month = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0})))
    _cd_month = defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0}))
    _cd_seg_month = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0})))
    _cd_prop_seg = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0})))
    _cd_prop_seg_month = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0}))))
    if cancel_daily_agg:
        for (cday, prop, region, segment, stay_month), vals in cancel_daily_agg.items():
            _cd[cday]['rn'] += vals['rn']
            _cd[cday]['rev'] += vals['rev']
            _cd_seg[segment][cday]['rn'] += vals['rn']
            _cd_seg[segment][cday]['rev'] += vals['rev']
            _cd_prop[prop][cday]['rn'] += vals['rn']
            _cd_prop[prop][cday]['rev'] += vals['rev']
            _cd_prop_month[prop][stay_month][cday]['rn'] += vals['rn']
            _cd_prop_month[prop][stay_month][cday]['rev'] += vals['rev']
            _cd_month[stay_month][cday]['rn'] += vals['rn']
            _cd_month[stay_month][cday]['rev'] += vals['rev']
            _cd_seg_month[segment][stay_month][cday]['rn'] += vals['rn']
            _cd_seg_month[segment][stay_month][cday]['rev'] += vals['rev']
            _cd_prop_seg[prop][segment][cday]['rn'] += vals['rn']
            _cd_prop_seg[prop][segment][cday]['rev'] += vals['rev']
            _cd_prop_seg_month[prop][segment][stay_month][cday]['rn'] += vals['rn']
            _cd_prop_seg_month[prop][segment][stay_month][cday]['rev'] += vals['rev']
        result['cancel_daily'] = {
            d: {'rn': v['rn'], 'rev': _to_m(v['rev'])}
            for d, v in sorted(_cd.items())
        }
        result['cancel_daily_by_segment'] = {
            s: {d: {'rn': v['rn'], 'rev': _to_m(v['rev'])} for d, v in sorted(days.items())}
            for s, days in sorted(_cd_seg.items())
        }
        result['cancel_daily_by_property'] = {
            p: {d: {'rn': v['rn'], 'rev': _to_m(v['rev'])} for d, v in sorted(days.items())}
            for p, days in sorted(_cd_prop.items())
        }
        result['cancel_daily_by_property_month'] = {
            p: {
                m: {d: {'rn': v['rn'], 'rev': _to_m(v['rev'])} for d, v in sorted(days.items())}
                for m, days in sorted(months.items())
            }
            for p, months in sorted(_cd_prop_month.items())
        }
        result['cancel_daily_by_segment_month'] = {
            s: {
                m: {d: {'rn': v['rn'], 'rev': _to_m(v['rev'])} for d, v in sorted(days.items())}
                for m, days in sorted(months.items())
            }
            for s, months in sorted(_cd_seg_month.items())
        }
        result['cancel_daily_by_property_segment'] = {
            p: {
                s: {d: {'rn': v['rn'], 'rev': _to_m(v['rev'])} for d, v in sorted(days.items())}
                for s, days in sorted(segs.items())
            }
            for p, segs in sorted(_cd_prop_seg.items())
        }
        result['cancel_daily_by_property_segment_month'] = {
            p: {
                s: {
                    m: {d: {'rn': v['rn'], 'rev': _to_m(v['rev'])} for d, v in sorted(days.items())}
                    for m, days in sorted(months.items())
                }
                for s, months in sorted(segs.items())
            }
            for p, segs in sorted(_cd_prop_seg_month.items())
        }

    # 4단계: 최초입력일자 기반 일별 픽업 집계 (키: pday, prop, region, segment, stay_month)
    _pd = defaultdict(lambda: {'rn': 0, 'rev': 0})
    _pd_seg = defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0}))
    _pd_prop = defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0}))
    _pd_prop_month = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0})))
    _pd_month = defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0}))
    _pd_seg_month = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0})))
    _pd_prop_seg = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0})))
    _pd_prop_seg_month = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0}))))
    if pickup_daily_agg:
        for (pday, prop, region, segment, stay_month), vals in pickup_daily_agg.items():
            _pd[pday]['rn'] += vals['rn']
            _pd[pday]['rev'] += vals['rev']
            _pd_seg[segment][pday]['rn'] += vals['rn']
            _pd_seg[segment][pday]['rev'] += vals['rev']
            _pd_prop[prop][pday]['rn'] += vals['rn']
            _pd_prop[prop][pday]['rev'] += vals['rev']
            _pd_prop_month[prop][stay_month][pday]['rn'] += vals['rn']
            _pd_prop_month[prop][stay_month][pday]['rev'] += vals['rev']
            _pd_month[stay_month][pday]['rn'] += vals['rn']
            _pd_month[stay_month][pday]['rev'] += vals['rev']
            _pd_seg_month[segment][stay_month][pday]['rn'] += vals['rn']
            _pd_seg_month[segment][stay_month][pday]['rev'] += vals['rev']
            _pd_prop_seg[prop][segment][pday]['rn'] += vals['rn']
            _pd_prop_seg[prop][segment][pday]['rev'] += vals['rev']
            _pd_prop_seg_month[prop][segment][stay_month][pday]['rn'] += vals['rn']
            _pd_prop_seg_month[prop][segment][stay_month][pday]['rev'] += vals['rev']
        result['pickup_daily'] = {
            d: {'rn': v['rn'], 'rev': _to_m(v['rev'])}
            for d, v in sorted(_pd.items())
        }
        result['pickup_daily_by_segment'] = {
            s: {d: {'rn': v['rn'], 'rev': _to_m(v['rev'])} for d, v in sorted(days.items())}
            for s, days in sorted(_pd_seg.items())
        }
        result['pickup_daily_by_property'] = {
            p: {d: {'rn': v['rn'], 'rev': _to_m(v['rev'])} for d, v in sorted(days.items())}
            for p, days in sorted(_pd_prop.items())
        }
        result['pickup_daily_by_property_month'] = {
            p: {
                m: {d: {'rn': v['rn'], 'rev': _to_m(v['rev'])} for d, v in sorted(days.items())}
                for m, days in sorted(months.items())
            }
            for p, months in sorted(_pd_prop_month.items())
        }
        result['pickup_daily_by_segment_month'] = {
            s: {
                m: {d: {'rn': v['rn'], 'rev': _to_m(v['rev'])} for d, v in sorted(days.items())}
                for m, days in sorted(months.items())
            }
            for s, months in sorted(_pd_seg_month.items())
        }
        result['pickup_daily_by_property_segment'] = {
            p: {
                s: {d: {'rn': v['rn'], 'rev': _to_m(v['rev'])} for d, v in sorted(days.items())}
                for s, days in sorted(segs.items())
            }
            for p, segs in sorted(_pd_prop_seg.items())
        }
        result['pickup_daily_by_property_segment_month'] = {
            p: {
                s: {
                    m: {d: {'rn': v['rn'], 'rev': _to_m(v['rev'])} for d, v in sorted(days.items())}
                    for m, days in sorted(months.items())
                }
                for s, months in sorted(segs.items())
            }
            for p, segs in sorted(_pd_prop_seg_month.items())
        }

    # 4-b 단계: 채널별 픽업/취소 일별 (원본 합산, 비례 배분 금지)
    # 키: (date, channel, stay_month) → {rn, rev}
    if pickup_channel_agg is not None:
        _pdc = defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0}))
        _pdcm = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0})))
        for (pday, ch, smonth), vals in pickup_channel_agg.items():
            _pdc[ch][pday]['rn'] += vals['rn']
            _pdc[ch][pday]['rev'] += vals['rev']
            _pdcm[ch][smonth][pday]['rn'] += vals['rn']
            _pdcm[ch][smonth][pday]['rev'] += vals['rev']
        result['pickup_daily_by_channel'] = {
            ch: {d: {'rn': v['rn'], 'rev': _to_m(v['rev'])} for d, v in sorted(days.items())}
            for ch, days in sorted(_pdc.items()) if ch not in ('기타', '미분류')
        }
        result['pickup_daily_by_channel_month'] = {
            ch: {
                m: {d: {'rn': v['rn'], 'rev': _to_m(v['rev'])} for d, v in sorted(days.items())}
                for m, days in sorted(months.items())
            }
            for ch, months in sorted(_pdcm.items()) if ch not in ('기타', '미분류')
        }
    if cancel_channel_agg is not None:
        _cdc = defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0}))
        _cdcm = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0})))
        for (cday, ch, smonth), vals in cancel_channel_agg.items():
            _cdc[ch][cday]['rn'] += vals['rn']
            _cdc[ch][cday]['rev'] += vals['rev']
            _cdcm[ch][smonth][cday]['rn'] += vals['rn']
            _cdcm[ch][smonth][cday]['rev'] += vals['rev']
        result['cancel_daily_by_channel'] = {
            ch: {d: {'rn': v['rn'], 'rev': _to_m(v['rev'])} for d, v in sorted(days.items())}
            for ch, days in sorted(_cdc.items()) if ch not in ('기타', '미분류')
        }
        result['cancel_daily_by_channel_month'] = {
            ch: {
                m: {d: {'rn': v['rn'], 'rev': _to_m(v['rev'])} for d, v in sorted(days.items())}
                for m, days in sorted(months.items())
            }
            for ch, months in sorted(_cdcm.items()) if ch not in ('기타', '미분류')
        }

    # 5단계: 순예약 (Net Booking) 일별 — pickup - cancel
    if pickup_daily_agg or cancel_daily_agg:
        all_nd = sorted(set(_pd.keys()) | set(_cd.keys()))
        result['net_daily'] = {
            d: {
                'pickup_rn': _pd.get(d, {'rn': 0})['rn'],
                'cancel_rn': _cd.get(d, {'rn': 0})['rn'],
                'net_rn': _pd.get(d, {'rn': 0})['rn'] - _cd.get(d, {'rn': 0})['rn'],
            }
            for d in all_nd
        }
        all_nd_segs = sorted(set(_pd_seg.keys()) | set(_cd_seg.keys()))
        result['net_daily_by_segment'] = {
            seg: {
                d: {
                    'pickup_rn': _pd_seg.get(seg, {}).get(d, {'rn': 0})['rn'],
                    'cancel_rn': _cd_seg.get(seg, {}).get(d, {'rn': 0})['rn'],
                    'net_rn': (_pd_seg.get(seg, {}).get(d, {'rn': 0})['rn']
                               - _cd_seg.get(seg, {}).get(d, {'rn': 0})['rn']),
                }
                for d in sorted(set(_pd_seg.get(seg, {}).keys()) | set(_cd_seg.get(seg, {}).keys()))
            }
            for seg in all_nd_segs
        }
        # 투숙월별 순예약 집계
        all_months_nd = sorted(set(_pd_month.keys()) | set(_cd_month.keys()))
        result['net_daily_by_month'] = {
            sm: {
                d: {
                    'pickup_rn': _pd_month.get(sm, {}).get(d, {'rn': 0})['rn'],
                    'cancel_rn': _cd_month.get(sm, {}).get(d, {'rn': 0})['rn'],
                    'net_rn': (_pd_month.get(sm, {}).get(d, {'rn': 0})['rn']
                               - _cd_month.get(sm, {}).get(d, {'rn': 0})['rn']),
                }
                for d in sorted(set(_pd_month.get(sm, {}).keys()) | set(_cd_month.get(sm, {}).keys()))
            }
            for sm in all_months_nd
        }

    # 6단계: 리드타임 분포 (예약~투숙 간격) — 전체 + 사업장별
    if lead_time_agg:
        monthly_lt = defaultdict(lambda: {b: 0 for b in LEAD_TIME_BUCKETS})
        prop_monthly_lt = defaultdict(lambda: defaultdict(lambda: {b: 0 for b in LEAD_TIME_BUCKETS}))
        for (prop, month, bucket), vals in lead_time_agg.items():
            monthly_lt[month][bucket] += vals['rn']
            prop_monthly_lt[prop][month][bucket] += vals['rn']
        result['lead_time_distribution'] = {
            m: dict(v) for m, v in sorted(monthly_lt.items())
        }
        result['lead_time_by_property'] = {
            prop: {m: dict(v) for m, v in sorted(months.items())}
            for prop, months in sorted(prop_monthly_lt.items())
        }

    # 7단계: 취소 리드타임 (예약~취소 간격)
    if cancel_lead_agg:
        monthly_clt = defaultdict(lambda: {b: 0 for b in LEAD_TIME_BUCKETS})
        for (month, bucket), vals in cancel_lead_agg.items():
            monthly_clt[month][bucket] += vals['rn']
        result['cancel_lead_time'] = {
            m: dict(v) for m, v in sorted(monthly_clt.items())
        }

    # 8단계: 투숙일별 일별 집계 (stay_date YYYYMMDD 단위 → YYYYMM 그룹)
    # ★ 투숙일 기준 = 27번(FIT예약) + 43번(IB예약)만 사용
    # ★ 28번(FIT취소) / 44번(IB취소)는 절대 사용하지 않음 (투숙 실적은 마이너스 불가)
    if stay_date_agg:
        from collections import defaultdict as _dd
        # booking (27/43)만 집계 — 취소(28/44)는 완전히 제외
        sd_booking = _dd(lambda: _dd(lambda: _dd(lambda: {'rn': 0, 'rev': 0})))  # [month][day][segment]
        for (sell_date, prop, segment, btype), vals in stay_date_agg.items():
            # 취소 데이터 완전 제외
            if btype in ('cancel', 'ib_cancel'):
                continue
            month = sell_date[:6]
            day = int(sell_date[6:8])
            if segment == '기타':
                continue
            sd_booking[month][day][segment]['rn'] += vals['rn']
            sd_booking[month][day][segment]['rev'] += vals['rev']

        stay_date_daily = {}
        all_sd_months = sorted(sd_booking.keys())
        for month in all_sd_months:
            all_days = sorted(sd_booking[month].keys())
            all_segs = set()
            for d in all_days:
                all_segs.update(sd_booking[month][d].keys())
            all_segs.discard('기타')
            seg_list = sorted(all_segs)
            segments = {}
            for seg in seg_list:
                rn_list = []
                rev_list = []
                for d in all_days:
                    rn = sd_booking[month][d].get(seg, {}).get('rn', 0)
                    rev = sd_booking[month][d].get(seg, {}).get('rev', 0)
                    rn_list.append(rn)
                    rev_list.append(round(rev / 1_000_000, 2))
                segments[seg] = {'net_rn': rn_list, 'net_rev': rev_list}
            stay_date_daily[month] = {
                'days': all_days,
                'segments': segments,
            }
        result['stay_date_daily'] = stay_date_daily

    # ─── 상품카테고리별 집계 (product_detail 섹션) ───
    # product-detail.html이 사용하는 구조:
    #   by_category[cat][year][YYYYMM] = {rn, rev, adr}
    #   by_year_ranking[year] = [{name, category, rn, rev, rev_won, adr}, ...]
    #   by_property[prop].by_category[cat][year][YYYYMM] = {rn, rev}
    #   by_property[prop].by_year_ranking[year] = [...]
    if category_agg:
        # 1단계: 중간 집계 — cat × prop × month  (booking − cancel = net)
        # OTA + G-OTA 27/28 파일에서 예약/취소를 모두 받아 net으로 합산
        _cat_prop_month = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0})))
        for (cat_name, prop_name, stay_month, btype), vals in category_agg.items():
            sign = 1 if btype == 'booking' else -1
            _cat_prop_month[cat_name][prop_name][stay_month]['rn'] += sign * vals['rn']
            _cat_prop_month[cat_name][prop_name][stay_month]['rev'] += sign * vals['rev']

        # 2단계: by_category — 전체 사업장 합산
        by_category = {}
        for cat_name, props in _cat_prop_month.items():
            by_year = defaultdict(lambda: {})
            for prop_name, months in props.items():
                for ym, vals in months.items():
                    year = ym[:4]
                    if ym not in by_year[year]:
                        by_year[year][ym] = {'rn': 0, 'rev': 0}
                    by_year[year][ym]['rn'] += vals['rn']
                    by_year[year][ym]['rev'] += vals['rev']
            # rev를 백만원 단위로 변환, ADR 계산
            cat_years = {}
            for yr, ym_data in by_year.items():
                cat_months = {}
                for ym, v in sorted(ym_data.items()):
                    rev_m = round(v['rev'] / 1_000_000, 2)
                    adr_k = round((rev_m * 1000) / v['rn']) if v['rn'] > 0 else 0
                    cat_months[ym] = {'rn': v['rn'], 'rev': rev_m, 'adr': adr_k}
                cat_years[yr] = cat_months
            by_category[cat_name] = cat_years

        # 3단계: by_year_ranking — 연도별 카테고리 순위
        by_year_ranking = defaultdict(list)
        for cat_name, years_data in by_category.items():
            for yr, ym_data in years_data.items():
                yr_rn = sum(v['rn'] for v in ym_data.values())
                yr_rev_m = sum(v['rev'] for v in ym_data.values())
                yr_rev_won = sum(v['rn'] * v.get('adr', 0) * 1000 for v in ym_data.values())  # approx
                yr_adr = round((yr_rev_m * 1000) / yr_rn) if yr_rn > 0 else 0
                by_year_ranking[yr].append({
                    'name': cat_name, 'category': cat_name,
                    'rn': yr_rn, 'rev': round(yr_rev_m, 1),
                    'rev_won': int(yr_rev_m * 1_000_000), 'adr': yr_adr
                })
        for yr in by_year_ranking:
            by_year_ranking[yr].sort(key=lambda x: x['rn'], reverse=True)

        # 4단계: by_property — 사업장별 카테고리 데이터
        by_property_cat = {}
        for cat_name, props in _cat_prop_month.items():
            for prop_name, months in props.items():
                if prop_name not in by_property_cat:
                    by_property_cat[prop_name] = {'by_category': {}, 'by_year_ranking': defaultdict(list)}
                prop_by_year = defaultdict(lambda: {})
                for ym, vals in months.items():
                    year = ym[:4]
                    rev_m = round(vals['rev'] / 1_000_000, 2)
                    adr_k = round((rev_m * 1000) / vals['rn']) if vals['rn'] > 0 else 0
                    prop_by_year[year][ym] = {'rn': vals['rn'], 'rev': rev_m, 'adr': adr_k}
                by_property_cat[prop_name]['by_category'][cat_name] = dict(prop_by_year)
                # 연도별 랭킹 데이터
                for yr, ym_data in prop_by_year.items():
                    yr_rn = sum(v['rn'] for v in ym_data.values())
                    yr_rev_m = sum(v['rev'] for v in ym_data.values())
                    yr_adr = round((yr_rev_m * 1000) / yr_rn) if yr_rn > 0 else 0
                    by_property_cat[prop_name]['by_year_ranking'][yr].append({
                        'name': cat_name, 'category': cat_name,
                        'rn': yr_rn, 'rev': round(yr_rev_m, 1),
                        'rev_won': int(yr_rev_m * 1_000_000), 'adr': yr_adr
                    })
        for prop_name in by_property_cat:
            for yr in by_property_cat[prop_name]['by_year_ranking']:
                by_property_cat[prop_name]['by_year_ranking'][yr].sort(key=lambda x: x['rn'], reverse=True)
            by_property_cat[prop_name]['by_year_ranking'] = dict(by_property_cat[prop_name]['by_year_ranking'])

        all_cat_years = set()
        for yr_data in by_category.values():
            all_cat_years.update(yr_data.keys())

        result['product_detail'] = {
            'by_category': by_category,
            'by_year_ranking': dict(by_year_ranking),
            'by_property': by_property_cat,
            'meta': {
                'years': sorted(all_cat_years),
                'categories': sorted(by_category.keys()),
                'source': '온북 DB 27/28 패키지(회원번호=86xx) → classify_v4 9개 카테고리, net = 예약 − 취소',
            }
        }

    return result


CHECKPOINT_PATH = OUTPUT_DIR / "_parse_checkpoint.pkl"


def _save_checkpoint(data, done_indices):
    """체크포인트 저장 (분할 실행용, 원자적 쓰기)"""
    payload = {
        'agg': dict(data['agg']),
        'cancel_daily_agg': dict(data['cancel_daily_agg']),
        'pickup_daily_agg': dict(data['pickup_daily_agg']),
        'lead_time_agg': dict(data['lead_time_agg']),
        'cancel_lead_agg': dict(data['cancel_lead_agg']),
        'stay_date_agg': dict(data['stay_date_agg']),
        'category_agg': dict(data.get('category_agg', {})),
        'pickup_channel_agg': dict(data.get('pickup_channel_agg', {})),
        'cancel_channel_agg': dict(data.get('cancel_channel_agg', {})),
        'file_stats': data['file_stats'],
        'total_rows': data['total_rows'],
        'done_indices': done_indices,
    }
    tmp_path = str(CHECKPOINT_PATH) + '.tmp'
    with open(tmp_path, 'wb') as f:
        pickle.dump(payload, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp_path, str(CHECKPOINT_PATH))
    logger.info(f"  체크포인트 저장: {len(done_indices)}개 파일 완료")


def _load_checkpoint():
    """체크포인트 로드"""
    if not CHECKPOINT_PATH.exists():
        return None
    with open(CHECKPOINT_PATH, 'rb') as f:
        payload = pickle.load(f)
    # defaultdict 복원
    agg = defaultdict(lambda: {'rn': 0, 'rev': 0.0, 'count': 0})
    agg.update(payload['agg'])
    cancel_daily_agg = defaultdict(lambda: {'rn': 0, 'rev': 0})
    cancel_daily_agg.update(payload['cancel_daily_agg'])
    pickup_daily_agg = defaultdict(lambda: {'rn': 0, 'rev': 0})
    pickup_daily_agg.update(payload['pickup_daily_agg'])
    lead_time_agg = defaultdict(lambda: {'rn': 0})
    lead_time_agg.update(payload['lead_time_agg'])
    cancel_lead_agg = defaultdict(lambda: {'rn': 0})
    cancel_lead_agg.update(payload['cancel_lead_agg'])
    stay_date_agg = defaultdict(lambda: {'rn': 0, 'rev': 0})
    stay_date_agg.update(payload['stay_date_agg'])
    category_agg = defaultdict(lambda: {'rn': 0, 'rev': 0})
    category_agg.update(payload.get('category_agg', {}))
    pickup_channel_agg = defaultdict(lambda: {'rn': 0, 'rev': 0})
    pickup_channel_agg.update(payload.get('pickup_channel_agg', {}))
    cancel_channel_agg = defaultdict(lambda: {'rn': 0, 'rev': 0})
    cancel_channel_agg.update(payload.get('cancel_channel_agg', {}))
    return {
        'agg': agg,
        'cancel_daily_agg': cancel_daily_agg,
        'pickup_daily_agg': pickup_daily_agg,
        'lead_time_agg': lead_time_agg,
        'cancel_lead_agg': cancel_lead_agg,
        'stay_date_agg': stay_date_agg,
        'category_agg': category_agg,
        'pickup_channel_agg': pickup_channel_agg,
        'cancel_channel_agg': cancel_channel_agg,
        'file_stats': payload['file_stats'],
        'total_rows': payload['total_rows'],
        'done_indices': payload['done_indices'],
    }


def main():
    # --phase 인수: 분할 실행 (1=파싱시작, 2=이어서파싱, 3=마무리+JSON생성)
    phase = None
    if '--phase' in sys.argv:
        idx = sys.argv.index('--phase')
        phase = int(sys.argv[idx + 1])

    logger.info("=" * 60)
    logger.info("온북 원시 DB 파싱 시작" + (f" [phase={phase}]" if phase else ""))
    logger.info(f"데이터 디렉토리: {RAW_DB_DIR}")
    logger.info("=" * 60)

    if not RAW_DB_DIR.exists():
        logger.error(f"데이터 디렉토리가 없습니다: {RAW_DB_DIR}")
        sys.exit(1)

    # 모든 txt 파일 수집 (symlink 폴더도 탐색)
    txt_files = sorted(
        Path(dirpath) / fname
        for dirpath, dirnames, filenames in os.walk(RAW_DB_DIR, followlinks=True)
        for fname in filenames
        if fname.lower().endswith(".txt")
    )
    logger.info(f"총 {len(txt_files)}개 txt 파일 발견")

    # 2026 파일 처리 전략:
    # - 재전송 파일(예약/취소): Jan-Mar만 파싱 (stay_month ≤ 202603)
    # - 최신 누적 스냅샷(예약/취소): Apr 이후만 파싱 (stay_month ≥ 202604)
    # - 재전송/스냅샷 중 하나만 있으면 월 필터 없이 전체 파싱
    folder_type_files = defaultdict(list)
    for fp in txt_files:
        ft = detect_file_type(fp.name)
        if ft:
            folder_type_files[(str(fp.parent), ft)].append(fp)
    def _is_retrans(fp):
        # 재전송 파일: 파일명에 날짜범위 패턴 (YYYYMMDD-YYYYMMDD) 포함
        return bool(re.search(r'\(\d{8}-\d{8}\)', fp.name))

    # file → (min_month, max_month) 또는 'skip'
    file_month_filter = {}

    # [복구가능 토글] data/raw_db_retrans_max_override.txt 에 'YYYYMM' 한 줄이 있으면
    # 재전송이 그 달까지 커버하도록 경계를 강제(스냅샷은 그 다음달부터).
    # 라이브 스냅샷이 마감월(예: 5월)을 비정상적으로 계속 보유해 휴리스틱이 미마감으로
    # 오판할 때 사용. 스냅샷이 그 달을 자연 드롭하면 파일 삭제로 원복.
    _retrans_override = None
    _ovr_f = OUTPUT_DIR / "raw_db_retrans_max_override.txt"
    if _ovr_f.exists():
        _v = _ovr_f.read_text(encoding="utf-8").strip()
        if re.fullmatch(r"\d{6}", _v):
            _retrans_override = _v
            logger.info(f"⚠ [토글] 재전송 경계 강제: ≤{_v} (스냅샷 ≥{_next_month(_v)}) / 원복: {_ovr_f} 삭제")

    for (folder, ft), fps in folder_type_files.items():
        folder_path = Path(folder)
        retrans = [fp for fp in fps if _is_retrans(fp)]
        snapshots = [fp for fp in fps if not _is_retrans(fp)]

        # 동일 타입 누적 스냅샷이 여러 개 있으면 최신(파일명 날짜 기준)만 사용
        if len(snapshots) > 1:
            def _snap_date(fp):
                m = re.search(r'_(\d{8})_생성시간', fp.name)
                return m.group(1) if m else '00000000'
            snapshots.sort(key=_snap_date, reverse=True)
            latest = snapshots[0]
            for old_fp in snapshots[1:]:
                file_month_filter[old_fp] = 'skip'
                logger.info(f"  구 스냅샷 스킵 (최신={latest.name}): {old_fp.name}")
            snapshots = [latest]

        if retrans and snapshots:
            # 재전송 + 최신 스냅샷이 공존: 월별 분리 (예약/취소 모두 동일 규칙)
            # 경계 = 스냅샷이 실제 보유한 최소 stay_month (마감된 과거월은 live 스냅샷에서 빠지므로
            # 재전송이 그 직전월까지 커버해야 누락 없음). 정적 하드코딩 시 매월 stale → 4월 누락 버그 재발.
            snap_min = _snapshot_min_stay_month(snapshots, ft)
            retrans_max = _prev_month(snap_min) if snap_min else None
            if _retrans_override:
                # 토글: 재전송이 override 월까지 커버, 스냅샷은 그 다음달부터
                retrans_max = _retrans_override
                snap_min = _next_month(_retrans_override)
            for fp in retrans:
                file_month_filter[fp] = (None, retrans_max)
                logger.info(f"  재전송: ≤{retrans_max} 한정 파싱: {fp.name}")
            for fp in snapshots:
                file_month_filter[fp] = (snap_min, None)
                logger.info(f"  누적스냅샷: ≥{snap_min} 한정 파싱: {fp.name}")

    # 체크포인트 복원
    checkpoint = None
    done_indices = set()
    if phase and phase >= 2:
        checkpoint = _load_checkpoint()
        if checkpoint:
            logger.info(f"체크포인트 로드: {len(checkpoint['done_indices'])}개 파일 완료됨, 이어서 진행")
            done_indices = checkpoint['done_indices']

    if checkpoint:
        agg = checkpoint['agg']
        cancel_daily_agg = checkpoint['cancel_daily_agg']
        pickup_daily_agg = checkpoint['pickup_daily_agg']
        lead_time_agg = checkpoint['lead_time_agg']
        cancel_lead_agg = checkpoint['cancel_lead_agg']
        stay_date_agg = checkpoint['stay_date_agg']
        category_agg = checkpoint.get('category_agg', defaultdict(lambda: {'rn': 0, 'rev': 0}))
        pickup_channel_agg = checkpoint.get('pickup_channel_agg', defaultdict(lambda: {'rn': 0, 'rev': 0}))
        cancel_channel_agg = checkpoint.get('cancel_channel_agg', defaultdict(lambda: {'rn': 0, 'rev': 0}))
        file_stats = checkpoint['file_stats']
        total_rows = checkpoint['total_rows']
    else:
        agg = defaultdict(lambda: {'rn': 0, 'rev': 0.0, 'count': 0})
        cancel_daily_agg = defaultdict(lambda: {'rn': 0, 'rev': 0})
        pickup_daily_agg = defaultdict(lambda: {'rn': 0, 'rev': 0})
        lead_time_agg = defaultdict(lambda: {'rn': 0})
        cancel_lead_agg = defaultdict(lambda: {'rn': 0})
        stay_date_agg = defaultdict(lambda: {'rn': 0, 'rev': 0})
        category_agg = defaultdict(lambda: {'rn': 0, 'rev': 0})
        pickup_channel_agg = defaultdict(lambda: {'rn': 0, 'rev': 0})
        cancel_channel_agg = defaultdict(lambda: {'rn': 0, 'rev': 0})
        file_stats = {}
        total_rows = 0

    type_labels = {"27": "FIT예약", "28": "FIT취소", "43": "IB예약", "44": "IB취소"}

    # 연속 OTA 체인 사전계산 (박수=1 쪼개기 → 연박 식별, 상품카테고리 보강용)
    _years = sorted({p.name for p in RAW_DB_DIR.iterdir()
                     if p.is_dir() and p.name.isdigit() and len(p.name) == 4})
    try:
        chain_set = _ota_chain_nights(RAW_DB_DIR, _years)
        logger.info(f"연속 OTA 체인 밤 수: {len(chain_set):,}")
    except Exception as e:
        logger.warning(f"OTA 체인 사전계산 실패(스킵): {e}")
        chain_set = set()

    for fi, fpath in enumerate(txt_files):
        if fi in done_indices:
            continue  # 이미 처리된 파일 스킵

        file_type = detect_file_type(fpath.name)
        if not file_type:
            logger.warning(f"  스킵 (타입 불명): {fpath.name}")
            done_indices.add(fi)
            continue

        mfilter = file_month_filter.get(fpath)
        if mfilter == 'skip':
            done_indices.add(fi)
            continue

        folder_name = fpath.parent.name
        min_m = max_m = None
        if isinstance(mfilter, tuple):
            min_m, max_m = mfilter
            logger.info(f"파싱: [{type_labels.get(file_type, file_type)}] {folder_name}/{fpath.name} [월필터: {min_m or '*'}~{max_m or '*'}]")
        else:
            logger.info(f"파싱: [{type_labels.get(file_type, file_type)}] {folder_name}/{fpath.name}")

        row_count = parse_and_aggregate(str(fpath), file_type, agg, min_month=min_m, max_month=max_m,
                                         cancel_daily_agg=cancel_daily_agg, pickup_daily_agg=pickup_daily_agg,
                                         lead_time_agg=lead_time_agg, cancel_lead_agg=cancel_lead_agg,
                                         stay_date_agg=stay_date_agg, category_agg=category_agg,
                                         pickup_channel_agg=pickup_channel_agg,
                                         cancel_channel_agg=cancel_channel_agg,
                                         chain_set=chain_set)
        total_rows += row_count
        done_indices.add(fi)

        file_stats[f"{folder_name}/{fpath.name}"] = {
            'type': file_type,
            'label': type_labels.get(file_type, file_type),
            'rows': row_count,
        }

        # 파일마다 체크포인트 저장 (phase 모드, 타임아웃 대비)
        if phase:
            _save_checkpoint({
                'agg': agg, 'cancel_daily_agg': cancel_daily_agg,
                'pickup_daily_agg': pickup_daily_agg, 'lead_time_agg': lead_time_agg,
                'cancel_lead_agg': cancel_lead_agg, 'stay_date_agg': stay_date_agg,
                'category_agg': category_agg,
                'pickup_channel_agg': pickup_channel_agg,
                'cancel_channel_agg': cancel_channel_agg,
                'file_stats': file_stats, 'total_rows': total_rows,
            }, done_indices)

    logger.info(f"\n총 파싱 행 수: {total_rows:,}")
    logger.info(f"집계 키 수: {len(agg):,}")
    logger.info(f"처리 파일: {len(done_indices)}/{len(txt_files)}")

    if phase and len(done_indices) < len(txt_files):
        logger.info("파싱 미완료 — 다음 phase로 이어서 실행 필요")
        return

    # 체크포인트 파일 정리
    if CHECKPOINT_PATH.exists():
        try:
            CHECKPOINT_PATH.unlink()
            logger.info("체크포인트 파일 정리 완료")
        except PermissionError:
            logger.info("체크포인트 파일 정리 스킵 (권한 없음, 수동 삭제 필요)")

    # 요약 생성
    summary = build_summary(agg, cancel_daily_agg=cancel_daily_agg, pickup_daily_agg=pickup_daily_agg,
                             lead_time_agg=lead_time_agg, cancel_lead_agg=cancel_lead_agg,
                             stay_date_agg=stay_date_agg, category_agg=category_agg,
                             pickup_channel_agg=pickup_channel_agg,
                             cancel_channel_agg=cancel_channel_agg)
    summary['file_stats'] = file_stats

    # ─── YoY 동기간 계산 (27/43 예약 + 28/44 취소 기반) ───
    # 동기간 OTB = 기준일 이전 예약(27/43에서 최초입력일자 ≤ base_date)
    #            + 기준일 이후 취소된 건(28/44에서 최초입력일자 ≤ base_date AND 취소일자 > base_date)
    logger.info("\n동기간 계산 중 (22~26년)...")
    # 기준일 = 어제 (GS 시스템은 당일 아침 생성 → 전일까지 데이터 반영)
    yesterday = datetime.now() - timedelta(days=1)
    HISTORICAL_YEARS = [str(y) for y in range(2022, yesterday.year + 1)]
    yoy_adjusted = {}

    for year in HISTORICAL_YEARS:
        int_year = int(year)
        # 어제의 월/일을 해당 연도에 적용 (2월 29일 → 비윤년 처리)
        try:
            base_dt = yesterday.replace(year=int_year)
        except ValueError:
            base_dt = yesterday.replace(year=int_year, day=28)
        base_date_str = base_dt.strftime("%Y%m%d")
        base_mmdd = base_dt.strftime("%m%d")
        logger.info(f"  {year}년 기준일: {base_date_str}")

        adj_by_month   = defaultdict(lambda: {'rn': 0, 'rev': 0})
        adj_by_prop    = defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0}))
        adj_by_segment = defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0}))
        adj_by_prop_seg = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0})))
        adj_by_channel_seg = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0})))
        # 사업장×채널×세그먼트×월 (channel.html 사업장 필터 모드 동기간 보정용)
        adj_by_prop_channel_seg = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0}))))

        cancel_files = [fp for fp in txt_files
                        if fp.parent.name == year
                        and detect_file_type(fp.name) in ("28", "44")]
        # 예약파일 추출 시점: 연도 중에 뽑은 재전송(예: 2025년분 = 2025-12-15 추출)이면 추출 뒤 취소분이
        # 예약파일과 취소파일에 모두 있어 취소복원에서 빼야 한다 (booking_extract_info 참고).
        adj_stats = {}
        extract_cur = booking_extract_info(
            [fp for fp in txt_files if fp.parent.name == year and detect_file_type(fp.name) in ("27", "43")],
            base_date_str)
        if extract_cur['active']:
            logger.info(f"  {year}년 예약파일 추출 {extract_cur['ts']} (투숙 전 예약 {extract_cur['pending']:,}건) → 추출 뒤 취소분 취소복원 제외")
        for fpath in cancel_files:
            parse_yoy_adjustments(str(fpath), base_date_str, adj_by_month, adj_by_prop, adj_by_segment, adj_by_prop_seg, adj_by_channel_seg, adj_by_prop_channel_seg,
                                  extract=extract_cur, stats=adj_stats)

        # 연도 경계(익년 투숙분): 전년 블록은 익년 폴더도 같은 기준일로 읽는다.
        #   예) 2027-01 투숙의 전년 동기간 = 2026-01 투숙 중 2025 기준일까지 예약된 분 → 2026 폴더에 있음.
        #   이게 없으면 화면이 1월 전년 동기간에 전년 1월 '마감 전체'를 표시한다.
        next_year = str(int_year + 1)
        is_ly_block = (int_year == yesterday.year - 1)
        if is_ly_block:
            extract_nxt = booking_extract_info(
                [fp for fp in txt_files if fp.parent.name == next_year and detect_file_type(fp.name) in ("27", "43")],
                base_date_str, stay_prefix=next_year)
            for fpath in [fp for fp in txt_files
                          if fp.parent.name == next_year
                          and detect_file_type(fp.name) in ("28", "44")]:
                parse_yoy_adjustments(str(fpath), base_date_str, adj_by_month, adj_by_prop, adj_by_segment, adj_by_prop_seg, adj_by_channel_seg, adj_by_prop_channel_seg, stay_prefix=next_year,
                                      extract=extract_nxt, stats=adj_stats)
        logger.info(f"  {year}년 취소복원 제외: 이중계산 {adj_stats.get('dup_rn', 0):,}실 · 거래처/매출조정 {adj_stats.get('filtered_rn', 0):,}실")

        # 해당 연도의 27/43 예약파일에서 최초입력일자 ≤ base_date인 건만 집계
        orig_by_prop_month = defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0}))
        orig_by_seg_month  = defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0}))
        orig_by_prop_seg_month = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0})))
        orig_by_channel_seg_month = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0})))
        orig_by_prop_channel_seg_month = defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: defaultdict(lambda: {'rn': 0, 'rev': 0}))))
        booking_files = [fp for fp in txt_files
                         if fp.parent.name == year
                         and detect_file_type(fp.name) in ("27", "43")]
        total_booking_ok = 0
        for fpath in booking_files:
            total_booking_ok += parse_yoy_bookings(str(fpath), base_date_str,
                                                    orig_by_prop_month, orig_by_seg_month,
                                                    orig_by_prop_seg_month,
                                                    orig_by_channel_seg_month,
                                                    orig_by_prop_channel_seg_month)
        if is_ly_block:
            for fpath in [fp for fp in txt_files
                          if fp.parent.name == next_year
                          and detect_file_type(fp.name) in ("27", "43")]:
                total_booking_ok += parse_yoy_bookings(str(fpath), base_date_str,
                                                        orig_by_prop_month, orig_by_seg_month,
                                                        orig_by_prop_seg_month,
                                                        orig_by_channel_seg_month,
                                                        orig_by_prop_channel_seg_month,
                                                        stay_prefix=next_year)
        logger.info(f"  {year}년 기준일 이전 예약: {total_booking_ok:,}건")

        # by_month (전체 사업장 합산)
        all_months_set = set(adj_by_month.keys())
        for p in orig_by_prop_month:
            all_months_set.update(orig_by_prop_month[p].keys())

        by_month = {}
        for m in sorted(all_months_set):
            orig_rn  = sum(orig_by_prop_month[p].get(m, {}).get('rn', 0)  for p in orig_by_prop_month)
            orig_rev = sum(orig_by_prop_month[p].get(m, {}).get('rev', 0) for p in orig_by_prop_month)
            adj_rn  = adj_by_month[m]['rn']
            adj_rev = adj_by_month[m]['rev']
            by_month[m] = {
                'booking_rn':      orig_rn + adj_rn,
                'adjustment_rn':   adj_rn,
                'orig_booking_rn': orig_rn,
                'booking_rev_m':   round((orig_rev + adj_rev) / 1_000_000, 2),
                'adjustment_rev_m': round(adj_rev / 1_000_000, 2),
            }

        # by_property
        all_props_set = set(list(orig_by_prop_month.keys()) + list(adj_by_prop.keys()))
        by_property = {}
        for p in sorted(all_props_set):
            p_orig = orig_by_prop_month.get(p, {})
            p_adj  = adj_by_prop.get(p, {})
            prop_months = {}
            for m in sorted(set(list(p_orig.keys()) + list(p_adj.keys()))):
                orig_rn = p_orig.get(m, {}).get('rn', 0)
                adj_rn  = p_adj.get(m, {}).get('rn', 0)
                prop_months[m] = {
                    'booking_rn':    orig_rn + adj_rn,
                    'adjustment_rn': adj_rn,
                }
            by_property[p] = prop_months

        # by_segment (세그먼트별 월별 보정)
        all_segs_set = set(list(orig_by_seg_month.keys()) + list(adj_by_segment.keys()))
        by_segment = {}
        for seg in sorted(all_segs_set):
            seg_orig = orig_by_seg_month.get(seg, {})
            seg_adj  = adj_by_segment.get(seg, {})
            seg_months = {}
            for m in sorted(set(list(seg_orig.keys()) + list(seg_adj.keys()))):
                orig_rn  = seg_orig.get(m, {}).get('rn', 0)
                orig_rev = seg_orig.get(m, {}).get('rev', 0)
                adj_rn   = seg_adj.get(m, {}).get('rn', 0)
                adj_rev  = seg_adj.get(m, {}).get('rev', 0)
                seg_months[m] = {
                    'booking_rn':      orig_rn + adj_rn,
                    'adjustment_rn':   adj_rn,
                    'booking_rev_m':   round((orig_rev + adj_rev) / 1_000_000, 2),
                    'adjustment_rev_m': round(adj_rev / 1_000_000, 2),
                }
            by_segment[seg] = seg_months

        # by_property_segment (사업장×세그먼트×월 교차)
        all_ps_props = set(list(orig_by_prop_seg_month.keys()) + list(adj_by_prop_seg.keys()))
        by_property_segment = {}
        for p in sorted(all_ps_props):
            p_orig_segs = orig_by_prop_seg_month.get(p, {})
            p_adj_segs  = adj_by_prop_seg.get(p, {})
            prop_seg_data = {}
            for seg in sorted(set(list(p_orig_segs.keys()) + list(p_adj_segs.keys()))):
                seg_orig = p_orig_segs.get(seg, {})
                seg_adj  = p_adj_segs.get(seg, {})
                seg_months = {}
                for m in sorted(set(list(seg_orig.keys()) + list(seg_adj.keys()))):
                    orig_rn  = seg_orig.get(m, {}).get('rn', 0)
                    orig_rev = seg_orig.get(m, {}).get('rev', 0)
                    adj_rn   = seg_adj.get(m, {}).get('rn', 0)
                    adj_rev  = seg_adj.get(m, {}).get('rev', 0)
                    seg_months[m] = {
                        'booking_rn':      orig_rn + adj_rn,
                        'adjustment_rn':   adj_rn,
                        'booking_rev_m':   round((orig_rev + adj_rev) / 1_000_000, 2),
                        'adjustment_rev_m': round(adj_rev / 1_000_000, 2),
                    }
                prop_seg_data[seg] = seg_months
            by_property_segment[p] = prop_seg_data

        # by_channel_segment (거래처×세그먼트×월 교차) — channel.html 동기간 보정용
        all_cs_chs = set(list(orig_by_channel_seg_month.keys()) + list(adj_by_channel_seg.keys()))
        by_channel_segment = {}
        for ch in sorted(all_cs_chs):
            c_orig_segs = orig_by_channel_seg_month.get(ch, {})
            c_adj_segs  = adj_by_channel_seg.get(ch, {})
            ch_seg_data = {}
            for seg in sorted(set(list(c_orig_segs.keys()) + list(c_adj_segs.keys()))):
                seg_orig = c_orig_segs.get(seg, {})
                seg_adj  = c_adj_segs.get(seg, {})
                seg_months = {}
                for m in sorted(set(list(seg_orig.keys()) + list(seg_adj.keys()))):
                    orig_rn  = seg_orig.get(m, {}).get('rn', 0)
                    orig_rev = seg_orig.get(m, {}).get('rev', 0)
                    adj_rn   = seg_adj.get(m, {}).get('rn', 0)
                    adj_rev  = seg_adj.get(m, {}).get('rev', 0)
                    seg_months[m] = {
                        'booking_rn':       orig_rn + adj_rn,
                        'adjustment_rn':    adj_rn,
                        'net_rn':           orig_rn + adj_rn,
                        'booking_rev_m':    round((orig_rev + adj_rev) / 1_000_000, 2),
                        'adjustment_rev_m': round(adj_rev / 1_000_000, 2),
                    }
                ch_seg_data[seg] = seg_months
            by_channel_segment[ch] = ch_seg_data

        # by_property_channel_segment (사업장×거래처×세그먼트×월) — channel.html 사업장 필터 동기간 보정용
        all_pcs_props = set(list(orig_by_prop_channel_seg_month.keys()) + list(adj_by_prop_channel_seg.keys()))
        by_property_channel_segment = {}
        for p in sorted(all_pcs_props):
            p_orig_chs = orig_by_prop_channel_seg_month.get(p, {})
            p_adj_chs  = adj_by_prop_channel_seg.get(p, {})
            prop_ch_data = {}
            for ch in sorted(set(list(p_orig_chs.keys()) + list(p_adj_chs.keys()))):
                c_orig_segs = p_orig_chs.get(ch, {})
                c_adj_segs  = p_adj_chs.get(ch, {})
                ch_seg_data = {}
                for seg in sorted(set(list(c_orig_segs.keys()) + list(c_adj_segs.keys()))):
                    seg_orig = c_orig_segs.get(seg, {})
                    seg_adj  = c_adj_segs.get(seg, {})
                    seg_months = {}
                    for m in sorted(set(list(seg_orig.keys()) + list(seg_adj.keys()))):
                        orig_rn  = seg_orig.get(m, {}).get('rn', 0)
                        orig_rev = seg_orig.get(m, {}).get('rev', 0)
                        adj_rn   = seg_adj.get(m, {}).get('rn', 0)
                        adj_rev  = seg_adj.get(m, {}).get('rev', 0)
                        seg_months[m] = {
                            'booking_rn':       orig_rn + adj_rn,
                            'adjustment_rn':    adj_rn,
                            'net_rn':           orig_rn + adj_rn,
                            'booking_rev_m':    round((orig_rev + adj_rev) / 1_000_000, 2),
                            'adjustment_rev_m': round(adj_rev / 1_000_000, 2),
                        }
                    ch_seg_data[seg] = seg_months
                prop_ch_data[ch] = ch_seg_data
            by_property_channel_segment[p] = prop_ch_data

        total_adj = sum(v['rn'] for v in adj_by_month.values())
        logger.info(f"  {year}년 보정 합계: {total_adj:,} RNs")
        yoy_adjusted[year] = {
            'base_date':      base_mmdd,
            'base_date_full': base_date_str,
            'includes_next_year': bool(is_ly_block),
            'by_month':       by_month,
            'by_property':    by_property,
            'by_segment':     by_segment,
            'by_property_segment': by_property_segment,
            'by_channel_segment': by_channel_segment,
            'by_property_channel_segment': by_property_channel_segment,
        }

    summary['yoy_adjusted'] = yoy_adjusted

    # JSON 출력
    output_path = OUTPUT_DIR / "db_aggregated.json"
    with open(output_path, 'w', encoding='utf-8') as f:
        json.dump(summary, f, ensure_ascii=False)

    logger.info(f"\n출력: {output_path}")
    logger.info(f"연도: {summary['meta']['years']}")
    logger.info(f"사업장: {len(summary['meta']['properties'])}개")
    logger.info(f"채널: {len(summary['meta']['channels'])}개")
    logger.info(f"권역: {summary['meta']['regions']}")

    # 요약 출력
    print("\n" + "=" * 60)
    print("📊 집계 결과 요약")
    print("=" * 60)

    for year in summary['meta']['years']:
        year_months = [m for m in summary['meta']['months'] if m.startswith(year)]
        total_rn = sum(summary['monthly_total'].get(m, {}).get('net_rn', 0) for m in year_months)
        total_rev = sum(summary['monthly_total'].get(m, {}).get('net_rev', 0) for m in year_months)  # 이미 백만원
        adr = round((total_rev * 1000) / total_rn) if total_rn > 0 else 0  # 천원
        print(f"  {year}년: RN {total_rn:>10,} | REV {total_rev:>10,.0f}백만원 | ADR {adr:>6,}천원")

    print(f"\n  전체: {summary['meta']['total_rows']:,}행")
    print("=" * 60)

    # ── 팔라티움 해운대 by sonofelice DB 파싱 (온북 txt와 함께 자동 실행) ──
    try:
        from parse_palatium_db import main as parse_palatium
        print("\n▶ 팔라티움 해운대 by sonofelice DB 파싱 연계 실행...")
        parse_palatium()
    except Exception as e:
        logger.warning(f"팔라티움 해운대 by sonofelice DB 파싱 실패 (무시): {e}")


if __name__ == "__main__":
    main()
