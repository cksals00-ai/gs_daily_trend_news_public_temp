#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
경쟁사 패키지 파서 (2027 상품기획 3차) → docs/data/competitor_packages.json

경쟁사 가격 수집 CSV(sono-competitor-crawler)의 객실명(객실유형) 문자열에서
패키지 이름 · 구성(조식·식음·와인·사우나·워터파크·스키·라운지·키즈·체험·굿즈·바우처…) ·
가격대 · 판매 관찰기간 · 투숙기간을 뽑아 경쟁사 × 패키지 단위로 묶는다.

입력  ~/Projects/sono-competitor-crawler/
        data/daily_extract/sono_daily_YYYYMMDD.csv      (2026-04~09)
        exports/sono_competitor_prices_YYYYMMDD.csv     (2026-09~, 같은 날짜면 이쪽 우선)
      (CRAWLER_ROOT 환경변수 또는 --crawler-root 로 변경)
대상  경쟁사 행(is_own=False) · 판매가능(available) · 객실명·가격 있는 행
규칙
  - 패키지 = 이름표(패키지·PKG·Package·에디션) 또는 구성 키워드가 붙은 요금.
    수영장만 붙은 요금은 객실 기본 혜택으로 보고 제외(호텔 대부분이 투숙객 수영장 무료).
    '스파룸'·'(스파)'·'키즈풀빌라' 같은 객실 이름, '사우나 50% 할인' 같은 할인 문구는 구성 아님.
  - 묶음 = 경쟁사 × 패키지 이름. 이름이 구성 단어뿐이면(예: '조식 2인 패키지') 경쟁사 × 구성 종류.
  - 같은 날 같은 경쟁사·OTA·체크인·객실명·가격은 1건(비발디 4개처럼 경쟁 짝이 겹치면 중복 수집됨).
  - 가격 = OTA 1박 판매가(부가세·구성 포함) 최저·중앙·최고, 주중 = 일~목 체크인, 주말 = 금·토.
  - 판매 관찰 = 가격 수집일 처음~마지막, 진행 중 = 최근 7일 안에 보임.
원천 CSV가 하나도 없으면(GitHub Actions 등) 저장하지 않고 종료(기존 파일 유지).
"""
import argparse
import csv
import json
import os
import re
import sys
import unicodedata
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / 'docs' / 'data' / 'competitor_packages.json'
CRAWLER_DEFAULT = Path(os.environ.get('CRAWLER_ROOT') or (Path.home() / 'Projects' / 'sono-competitor-crawler'))
KST = timezone(timedelta(hours=9))

MIN_DAYS, MIN_OBS = 2, 10          # 묶음 최소 노출(수집일 2일·10건) — 하루짜리 잡음 제거
ACTIVE_DAYS = 7                    # 최근 7일 안에 보이면 '진행 중'
PAIR_RECENT_DAYS = 30              # 사업장별 경쟁 짝 = 그 사업장 최근 수집 30일 안의 짝
PRICE_MIN, PRICE_MAX = 10_000, 5_000_000

# ------------------------------------------------------------------ 사업장 매핑
# 경쟁 짝이 걸린 우리 사업장(수집 이름) → 상품상세 표 사업장(display)
SONO_TO_DISPLAY = {
    '소노벨 비발디파크': '01.벨비발디', '소노캄 비발디파크': '02.캄비발디',
    '소노펠리체 비발디파크': '04.펠리체비발디', '소노펠리체 빌리지 비발디파크': '05.빌리지비발디',
    '소노벨 양평': '06.양평',
    '소노벨 델피노': '07.델피노', '소노캄 델피노': '07.델피노', '소노펠리체 델피노': '07.델피노',
    '소노펠리체 빌리지 델피노': '07.델피노',
    '쏠비치 양양': '08.쏠비치양양', '쏠비치 삼척': '09.쏠비치삼척', '소노벨 단양': '10.소노벨단양',
    '소노캄 경주': '11.소노캄경주', '소노벨 청송': '12.소노벨청송', '소노벨 천안': '13.소노벨천안',
    '소노벨 변산': '14.소노벨변산', '소노캄 여수': '15.소노캄여수', '소노캄 거제': '16.소노캄거제',
    '쏠비치 진도': '17.쏠비치진도', '소노벨 제주': '18.소노벨제주', '소노캄 제주': '19.소노캄제주',
    '소노캄 고양': '20.소노캄고양', '소노문 해운대': '21.소노문해운대', '르네블루 바이 쏠비치': '23.르네블루',
}
# 경쟁 짝이 따로 없는 사업장 → 같은 단지 사업장의 경쟁 짝을 그대로 사용
INHERIT = {'03.펫비발디': '01.벨비발디'}
# GS 실적 범위 밖(팔라티움·파나크·해외)
EXCLUDE_SONO = re.compile(r'팔라티움|팔리티움|파나크|와이키키|하이퐁')
# 초기(4월) 시험 수집 경로 — 건수가 매우 적고, 여기어때 직접 수집은 서로 다른 경쟁사에 같은 객실명이 붙는 오류가 있어 제외
# (같은 OTA는 '네이버호텔/여기어때' 등 메타 경로로 매일 수집됨)
EXCLUDE_DIRECT_OTA = {'여기어때', 'Booking.com', 'Agoda'}

HDR_ALIAS = {
    'crawled_at': '수집일시', 'property_name': '소노사업장', 'property_id': '사업장ID',
    'competitor_name': '경쟁사명', 'ota': 'OTA', 'checkin_date': '체크인', 'checkout_date': '체크아웃',
    'room_type': '객실유형', 'price': '판매가(원)', 'currency': '통화', 'availability': '판매상태',
    'url': 'URL', 'error': '오류',
}

BRANDS = [
    ('한화', '한화'), ('휘닉스', '휘닉스'), ('피닉스', '휘닉스'), ('조선', '조선호텔'), ('L7', '롯데호텔'),
    ('롯데', '롯데호텔'), ('시그니엘', '롯데호텔'), ('신라', '신라호텔'), ('파라다이스', '파라다이스'),
    ('켄싱턴', '켄싱턴'), ('하이원', '하이원'), ('웰리힐리', '웰리힐리'), ('부영', '부영'),
    ('해비치', '해비치'), ('신화월드', '신화월드'), ('마우나', '마우나오션'), ('라한', '라한'),
    ('힐튼', '힐튼'), ('쉐라톤', '메리어트'), ('로열 하와이안', '메리어트'), ('쏘라노', '한화'),
]


def brand_of(comp):
    for kw, b in BRANDS:
        if kw in comp:
            return b
    return comp


def short_name(comp):
    s = comp.replace('한화리조트', '한화')
    s = re.sub(r'호텔\s*(?:&|앤)\s*(?:리조트|스위트)|호텔앤리조트|관광호텔|리조트|호텔', ' ', s)
    s = re.sub(r'\s+', ' ', s).strip()
    return s or comp


# ------------------------------------------------------------------ 문자열 규칙
MARKER = re.compile(r'패키지|[Pp][Kk][Gg]|[Pp]ackage|PACKAGE|에디션|[Ee]dition|EDITION')
EMO = '\x01'
_EMO_RANGES = ((0x1F000, 0x1FAFF), (0x2600, 0x27BF), (0x2B00, 0x2BFF), (0x2300, 0x23FF),
               (0xFE00, 0xFE0F), (0x200D, 0x200D), (0x20E3, 0x20E3), (0x2190, 0x21FF), (0x25A0, 0x25FF))


def _is_emo(ch):
    o = ord(ch)
    for a, b in _EMO_RANGES:
        if a <= o <= b:
            return True
    return unicodedata.category(ch) == 'So'


_BARS = ('ㅣ', 'ᅵ', '｜', '│', '⎜')     # 'ㅣ'(U+3163)는 NFKC 후 'ᅵ'(U+1175)로 바뀜 → 둘 다 구분자


def _norm(raw):
    s = unicodedata.normalize('NFKC', raw or '')
    for b in _BARS:
        s = s.replace(b, '|')
    s = re.sub(r'F\s*&\s*B', 'FnB', s)
    s = ''.join(EMO if _is_emo(ch) else ch for ch in s)
    s = re.sub(EMO + '+', EMO, s)
    s = re.sub(r'[ \t\r\n]+', ' ', s)
    return s.strip()


# (품목, 구성 종류, 정규식) — 순서 중요: 앞 규칙이 잡은 글자는 지워서 뒤 규칙이 다시 세지 않음
ITEM_RULES = [
    ('키즈 시설', '키즈', r'키즈\s*(?:플레이\s*)?(?:라운지|빌리지|카페|클럽|존|파크|체험|놀이터|프로그램)|키즈\s*플레이|'
                        r'하우스\s*키트|놀이\s*키트|키즈\s*키트|어린이\s*(?:체험|놀이|프로그램)'),
    ('수영장', '수영장', r'수영장|오션\s*스파\s*풀|스파\s*풀|오션\s*풀|인\s*앤\s*아웃\s*도어\s*풀|온수\s*풀|인피니티\s*풀|'
                      r'야외\s*풀|실내\s*풀|루프탑\s*풀|물놀이장|웨스틴\s*풀|[Pp]ool|(?<![가-힣])풀\s*(?:무제한|이용|입장|\d+\s*인)'),
    ('스파', '사우나·스파', r'씨메르|스파\s*(?=\d|이용|입장|무료|권|PKG|패키지|[Ff]or)|(?<![A-Za-z])[Ss]pa(?=\s*(?:for|PKG|[Pp]ackage|[Aa]ccess|\d))'),
    ('사우나', '사우나·스파', r'사우나|찜질|[Ss]auna'),
    ('온천', '사우나·스파', r'온천(?!\s*관광)(?!\s*호텔)|[Hh]ot\s*[Ss]pring'),
    ('워터파크', '워터파크', r'(?:워터\s*파크|[Ww]ater\s*[Pp]ark|워터피아|블루\s*캐니언|워터\s*월드|오션\s*월드|캐리비안|아쿠아\s*필드|'
                          r'워터\s*(?=패키지|PKG|BIG|빅)|'
                          r'[Ww]ater\s*[Ww]orld)(?!\s*(?:전망|뷰|[Vv]iew))'),
    ('리프트', '스키', r'리프트|[Ll]ift'),
    ('장비렌탈', '스키', r'장비\s*렌[탈털트]|렌[탈털]|[Rr]ental|리렌'),
    ('눈썰매', '스키', r'스노우\s*빌리지|눈\s*썰매|썰매|스노우\s*파크|스노우\s*플레이|스노우\s*월드'),
    ('스키', '스키', r'스키|[Ss]ki(?![A-Za-z])|스노우\s*보드|시즌권'),
    ('라운지', '라운지', r'라운지|[Ll]ounge|해피\s*아워|[Hh]appy\s*[Hh]our|클럽\s*(?:액세스|혜택|이용)|웨스틴\s*클럽|'
                      r'[Cc]lub\s*(?:[Aa]ccess|[Ll]ounge)'),
    ('조식', '조식', r'조식\s*(?:뷔페|단품)?|뷔페\s*조식|모닝\s*뷔페|아침\s*식사|[Bb]reakfast|BREAKFAST|브렉퍼스트|브런치|[Bb]runch'),
    ('BBQ', '식음', r'BBQ|[Bb]bq|바비큐|바베큐|그릴\s*(?:세트|이용)'),
    ('치킨', '식음', r'치킨|치맥|튀맥|[Cc]hicken'),
    ('식사·F&B', '식음', r'FnB|디너|석식|저녁\s*식사|[Dd]inner|코스\s*요리|한우|식음|식사|룸\s*서비스|[Rr]oom\s*[Ss]ervice|'
                       r'스낵|[Ss]nack|팝콘|[Pp]opcorn|간식|샐러드|라면|피자|밀키트|식권|뷔페|[Bb]uffet|레스토랑|'
                       r'(?:국밥|맛집|식당|밥)\s*\d*\s*인?\s*(?:티켓|이용권|쿠폰)'),
    ('카페·음료', '식음', r'커피|[Cc]offee|음료|드링크|[Dd]rink|카페|아메리카노|아이스크림|디저트|케이크|베이커리|빙수|애프터눈\s*티'),
    ('미니바', '기타', r'미니바|[Mm]ini\s*[Bb]ar'),
    ('와인', '와인·주류', r'와인|[Ww]ine|샴페인|스파클링'),
    ('맥주', '와인·주류', r'맥주|생맥|하이볼|[Bb]eer|비어(?!\s*가든)'),
    ('주류', '와인·주류', r'칵테일|[Cc]ocktail|동백주|막걸리|소주|위스키|주류'),
    ('어메니티', '굿즈', r'어메니티|[Aa]menit(?:y|ies)|몰튼\s*브라운|입욕제|배스\s*밤|바스\s*솔트|\d+\s*종\s*세트'),
    ('굿즈', '굿즈', r'굿즈|티셔츠|T-?[Ss][Hh][Ii][Rr][Tt]|우산|인형|키링|에코백|텀블러|머그|기념품|선물|스프레이|광천\s*김|김\s*\d+\s*캔|'
                   r'피규어|스티커|엽서|베개|수건|타월|[Tt]owel|기프트|[Gg]ift'),
    ('케이블카', '액티비티', r'케이블\s*카|[Cc]able\s*[Cc]ar|곤돌라|[Gg]ondola'),
    ('루지', '액티비티', r'루지|[Ll]uge'),
    ('요트', '액티비티', r'요트|[Yy]acht'),
    ('서핑', '액티비티', r'서핑|[Ss]urf'),
    ('아쿠아리움', '액티비티', r'아쿠아\s*플라넷|아쿠아리움|씨\s*월드|[Aa]quarium|[Aa]qua\s*[Pp]lanet|아쿠아\s*월드'),
    ('뮤지엄·전시', '액티비티', r'뮤지엄|[Mm]useum|미술관|박물관|전시'),
    ('영화', '액티비티', r'영화|[Mm]ovie|CGV|메가박스'),
    ('사진', '액티비티', r'사진관|포토\s*(?:부스|스튜디오|촬영)|스냅\s*촬영'),
    ('골프', '액티비티', r'골프|그린피|[Gg]olf'),
    ('테마파크·체험', '액티비티', r'목장|허브나라|놀이터|놀이\s*공원|테마\s*파크|유월드|슈퍼\s*패스|스페이스\s*파크|아레나\s*파크|서바이벌|'
                              r'짚\s*라인|레일\s*바이크|ATV|승마|자전거|전망대|레저|[Ll]eisure|액티비티|[Aa]ctivit(?:y|ies)|공연|뮤지컬'),
    ('웰니스', '액티비티', r'웰니스|[Ww]ellness|요가|명상|필라테스|[Yy]oga'),
    ('바우처', '바우처', r'바우처|[Vv]oucher|쿠폰|[Cc]oupon|크레딧|[Cc]redit|상품권|면세점|\d+\s*만\s*원|\d{1,3}(?:,\d{3})+\s*원'),
    ('반려동물', '반려동물', r'[Pp]et\s*(?:PKG|[Pp]ark|[Tt]owel|용품)|펫\s*(?:파크|용품|간식|타월|패키지|PKG)|'
                            r'(?:반려(?:동물|견)?|애견)\s*(?:용품|간식|키트|패키지|PKG|놀이터|운동장)|도그\s*(?:파크|런)'),
    ('주차', '기타', r'주차|[Pp]arking|발렛'),
    ('객실 업그레이드', '기타', r'업그레이드|[Uu]pgrade|룸\s*업(?![가-힣])'),
    ('체크아웃 연장', '기타', r'레이트\s*체크\s*아웃|[Ll]ate\s*[Cc]heck\s*-?\s*[Oo]ut|체크\s*아웃\s*연장|얼리\s*체크\s*인|'
                           r'[Ee]arly\s*[Cc]heck\s*-?\s*[Ii]n'),
    ('연박', '연박', r'연박|투\s*나잇|[Tt]wo\s*[Nn]ights?|롱\s*스테이|[Ll]ong\s*[Ss]tay|(?<!\d)[2-9]\s*박(?!\s*당)'),
]
ITEM_RULES = [(i, c, re.compile(p)) for i, c, p in ITEM_RULES]
ITEM_CAT = {i: c for i, c, _ in ITEM_RULES}
ITEM_ORDER = {i: n for n, (i, _, _) in enumerate(ITEM_RULES)}
TICKET = re.compile(r'입장권|이용권|티켓|[Tt]icket|탑승권|종일권|자유\s*이용|(?<![A-Za-z])[Pp]ass(?![A-Za-z])|패스|체험|투어|'
                    r'[Tt]our|프로그램|클래스')
TICKET_ITEM = '입장권·체험'
ITEM_CAT[TICKET_ITEM] = '액티비티'
ITEM_ORDER[TICKET_ITEM] = ITEM_ORDER['테마파크·체험'] + 0.5

CATEGORIES = ['조식', '식음', '와인·주류', '사우나·스파', '수영장', '워터파크', '스키', '라운지', '키즈', '액티비티',
              '굿즈', '바우처', '반려동물', '연박', '기타']
CAT_ORDER = {c: n for n, c in enumerate(CATEGORIES)}
BUNDLE_CATS = set(CATEGORIES) - {'수영장', '라운지', '기타', '연박'}   # 이것만으로는 패키지 아님(객실 기본 혜택)
KEY_CATS = set(CATEGORIES) - {'기타'}                        # 이름 없는 묶음의 기준 구성

NEG = re.compile(r'[Nn]o\s*[Pp]ool\s*[Aa]ccess|[Nn]o\s*[Bb]reakfast|(?:조식|식사|석식)\s*(?:불포함|미포함|별도|제외|없음|선택)|'
                 r'불포함|미포함')
ROOM_ONLY = re.compile(r'룸\s*온[리니]|[Rr]oom\s*[Oo]nly|ROOM\s*ONLY|객실\s*만|숙박\s*만|객실\s*단품')
SEG_SPLIT = re.compile(r'\s+-\s+|[' + EMO + r'+&,/|\[\]()【】<>·]|\s및\s|\s또는\s|\s{2,}')
DROP_SEG = re.compile(r'\d+\s*%|할인(?!권)|추가\s*(?:요금|금액|시|비용)|별도|유료|현장\s*결제|페스타')
KEEP_SEG = re.compile(r'쿠폰|바우처|할인권')

PROMO = re.compile(r'초?특가|세일|SALE|[Ss]ale|할인|얼리\s*버드|[Ee]arly\s*[Bb]ird|타임\s*(?:딜|세일)|핫\s*딜|반짝|단독|라스트\s*미닛|'
                   r'[Ll]ast\s*[Mm]inute|오픈\s*런|비토즈\s*픽|비토즈|놀백|회원\s*전용|카카오(?!\s*프렌즈)|네이버|NOL|페스타|숙세페|'
                   r'숙박\s*세일|프로모션|[Pp]romotion|이벤트|[Ee]vent|FLASH|[Ff]lash|특전|라이브|LIVE|[Ll]ive|최저가|BEST|[Bb]est|'
                   r'단\s*하루|한정|선착순|오픈\s*기념|[Ss]pecial|SPECIAL|스페셜|혜택|[Dd]eal|DEAL|픽(?![가-힣])|초강력|강력|파격|역대급|'
                   r'깜짝|번쩍|슈퍼|핫(?!앤)|메가|폭탄|시크릿|SECRET|[Ss]ecret|월간|기획전|단독|Lite|LITE|라이트|야놀자|여기어때|'
                   r'여기\s*STAY|트립닷컴|아고다|쿠팡|티몬|위메프|인터파크|호텔패스|트립비토즈|멤버십|GOLD|[Gg]old\s*[Mm]ember|'
                   r'이번\s*주|금주|오늘|주간|위크|[Ww]eek|WEEK|SUPER|[Ss]uper|대장정|\d+\s*일\s*간|(?<![A-Za-z])(?:PICK|[Pp]ick|[Pp]rice|PRICE)(?![A-Za-z])')
IGNORE = re.compile(r'제공|포함|무료|이용|증정|기준|박당|1\s*박|전용|성인|소인|대인|아동|유아|어린이|소아|인원|가족형|가족|커플|추가|선택|'
                    r'택\s*1|택일|무제한|[Aa]ccess|[Ii]ncluded|[Ii]nclude[sd]?|[Ii]ncl|[Ff]ree|(?<![A-Za-z])(?:for|and|with|the|of|at|in|to|by|or)(?![A-Za-z])|'
                    r'환불\s*불가|가능|불가|야외|실내|종일|왕복|일반|MAX|max|[Aa][Ll][Ll]\s*[Ii][Nn][Cc][Ll][Uu][Ss][Ii][Vv][Ee]|'
                    r'올\s*인클루시브|인클루시브|구매시?|주중|주말|평일|휴일|금토|일목|단품|페이|결제|즉시|Part|PART|[Aa]dult\s*[Oo]nly|'
                    r'특정일|지정일|해당일|당일|'
                    r'[Pp]eople|[Pp]ersons?|[Pp]ax|OTT|상시|정기|기본|세트|각|매일|체크\s*인|체크\s*아웃|[Cc]heck\s*-?\s*(?:[Ii]n|[Oo]ut)')
# 영문 단어는 앞뒤가 영문이 아닐 때만(‘Season’의 S를 지우지 않게)
ROOM = (r'스위트|스위츠|디럭스|딜럭스|스탠다드|스탠더드|슈페리어|슈피리어|프리미어|프리미엄|패밀리|트윈|트리플|쿼드|더블|싱글|킹|퀸|'
        r'온돌|한실|한옥|로얄|로열|오션|시티|마운틴|가든|리버|레이크|하버|파노라마|뷰|전망|콘도|테라스|베드|룸|객실|빌라|호텔형|'
        r'호텔|리조트|원룸|투룸|주니어|이그제큐티브|그랜드|코너|평형|평|타입|랜덤|배정|현장|층|저층|고층|중층|하프|파셜|부분|정원|'
        r'취사|리뉴얼|비리뉴얼|본관|신관|별관|타워|윙|캐빈|스카이|유로|카카오\s*프렌즈|키즈|캐릭터|쥬쥬|콩순이|또봇|코코몽|'
        r'펫\s*룸|펫\s*객실|요이불|이불|침대|엑스트라\s*베드|유러피언|모던|클래식|노블|스튜디오|패밀리형|연립형|빌라형|콘도형|'
        r'원룸형|힐\s*콘도|체크인\s*시|갤러리|'
        r'(?<![A-Za-z])(?:[A-Z]{1,3}\d*|[Rr]oom|[Ss]uites?|[Dd]eluxe|[Ss]tandard|[Ss]uperior|[Pp]remier|[Ff]amily|[Tt]win|'
        r'[Dd]ouble|[Kk]ing|[Qq]ueen|[Vv]iew|[Oo]cean|[Cc]ity|[Bb]ed)(?![A-Za-z])|\d+')
ROOM_RE = re.compile(ROOM)
ROOM_TOKEN = re.compile(r'(?:' + ROOM + r')+')
LOCATION = re.compile(r'평창|설악|속초|거제|여수|부산|해운대|제주|서귀포|양평|홍천|비발디|델피노|변산|부안|천안|아산|온양|덕산|단양|경주|'
                      r'진도|고양|일산|킨텍스|영덕|동해|삼척|양양|강릉|용평|정선|대관령|섭지코지|남해|청송|주왕산')
BRAND_STEMS = re.compile(r'한화|휘닉스|피닉스|[Pp]hoenix|신라|롯데|조선|웨스틴|파라다이스|켄싱턴|하이원|웰리힐리|해비치|부영|신화월드|'
                         r'히든베이|베네치아|벨메르|디오션|오시아노|블룸비스타|삼성|라마다|글로스터|케이트리|마우나|라한|힐튼|웰리|'
                         r'스플라스|리솜|쏘라노|소노')
SEASON = re.compile(r'(?:하이|미들|로우|골드|피크)\s*시즌|봄|여름|가을|겨울|하계|동계|추계|춘계|하절기|동절기|썸머|섬머|서머|윈터|어텀|오텀|'
                    r'시즌|극?최?준?성수기|비수기|'
                    r'[Ss]eason|SEASON|[Ss]pring|SPRING|[Ss]ummer|SUMMER|[Aa]utumn|[Ww]inter|WINTER|\d+\s*(?:-\s*\d+\s*)?월')
PERSON = re.compile(r'(?:성인|소인|대인|아동|유아|어린이|소아)?\s*\d+\s*(?:인|명|매|잔|회|캔|대|종|박|부|개|장|시간|H|h)'
                    r'|[Ff]or\s*\d+|\(\d\)\s*\d')


def extract_items(t):
    """정규화 문자열 → (품목 목록[등장 순·중복 없음], 룸온리 여부). 할인·추가요금 조각은 무시."""
    room_only = bool(ROOM_ONLY.search(t))
    s = NEG.sub(' ', ROOM_ONLY.sub(' ', t))
    found = []
    for seg in SEG_SPLIT.split(s):
        seg = seg.strip()
        if not seg:
            continue
        if DROP_SEG.search(seg) and not KEEP_SEG.search(seg):
            continue
        hit = False
        for item, _cat, rx in ITEM_RULES:
            if rx.search(seg):
                hit = True
                if item not in found:
                    found.append(item)
                seg = rx.sub(' ', seg)
        if not hit and TICKET.search(seg) and TICKET_ITEM not in found:
            found.append(TICKET_ITEM)
    return found, room_only


def _strip_items(text):
    s = text
    for _i, _c, rx in ITEM_RULES:
        s = rx.sub(' ', s)
    return TICKET.sub(' ', s)


def _residue(text):
    """이름 판정용 잔여 글자: 이름표·인원·구성·할인·객실·지명·흔한 말 제거."""
    s = _base(text)
    s = ROOM_RE.sub(' ', s)
    return re.sub(r'[\W\d_]+', '', s)


def _base(text):
    s = NEG.sub(' ', ROOM_ONLY.sub(' ', text.replace(EMO, ' ')))
    s = _strip_items(s)
    s = MARKER.sub(' ', s)
    s = PERSON.sub(' ', s)
    s = PROMO.sub(' ', s)
    s = IGNORE.sub(' ', s)
    return LOCATION.sub(' ', s)


def _comp_tokens(comp):
    return [t for t in re.split(r'[\s&()·,/]+', comp or '') if len(t) >= 2]


def _key(text, comp):
    """묶음 키: 잔여 글자에서 경쟁사 이름·브랜드·계절 단어 제거(계절만 남으면 계절 유지)."""
    s = _base(text)
    for tok in _comp_tokens(comp):
        s = s.replace(tok, ' ')
    s = BRAND_STEMS.sub(' ', s)
    no_season = re.sub(r'[\W\d_]+', '', ROOM_RE.sub(' ', SEASON.sub(' ', s))).lower()
    with_season = re.sub(r'[\W\d_]+', '', ROOM_RE.sub(' ', s)).lower()
    key = (no_season or with_season).replace('open', '오픈')     # 'OPEN'·'오픈' 같은 이름
    return re.sub(r'[\u4e00-\u9fff]', '', key) or key            # '추(秋)캉스' = '추캉스'


def _clean_disp(text, strip_room=True):
    s = text.replace(EMO, ' ')
    s = re.sub(r'\s+', ' ', s).strip(' -|_:~*.,★')
    if strip_room:
        toks = s.split(' ')
        while len(toks) > 1 and ROOM_TOKEN.fullmatch(toks[0]):
            toks.pop(0)
        s = ' '.join(toks)
    return s.strip(' -|_:~*.,')


def _candidates(t):
    """이름 후보(우선순위 순): [괄호] 내용 → 맨 앞 이모지로 감싼 말 → 이름표가 든 조각."""
    out = []
    for m in re.finditer(r'[\[【]([^\]】]*)[\]】]', t):
        out.append(m.group(1))
    m = re.match(r'^\s*(?:[\[【][^\]】]*[\]】]\s*)*' + EMO + r'([^' + EMO + r'\[\]]+)' + EMO, t)
    if m:
        out.append(m.group(1))
    for piece in re.split(r'\s+-\s+|[' + EMO + r'/,\[\]()【】<>]|\s{2,}|_', t):
        if MARKER.search(piece):
            out.append(piece)
    return out


def pick_label(t, comp=''):
    """정규화 문자열 → (표시 이름, 키) 또는 None(이름 없음 = 구성으로 묶음)."""
    for cand in _candidates(t):
        for piece in cand.split('|'):
            if not piece.strip():
                continue
            if '+' in piece and MARKER.search(piece):      # '배정+태양의서커스PKG' → '태양의서커스PKG'
                piece = next(x for x in piece.split('+') if MARKER.search(x))
            has_mk = bool(MARKER.search(piece))
            items, _ = extract_items(piece)
            if not has_mk and (items or '+' in piece):
                continue             # 이름표 없이 구성 단어·'+' 나열 = 구성 설명(이름 아님)
            res = _residue(piece)
            if len(res) < 2:
                continue
            if (items or PROMO.search(piece)) and not re.sub(r'[\W\d_]+', '', SEASON.sub(' ', ROOM_RE.sub(' ', _base(piece)))):
                continue             # '워터파크 하이시즌 PKG'·'썸머특가'처럼 계절 말 + 구성·할인뿐 → 이름 아님
            key = _key(piece, comp)
            if not key:
                continue
            disp = _clean_disp(piece)
            if disp:
                return disp, key
    return None


def promo_tags(t):
    tags = []
    for m in PROMO.finditer(t):
        w = re.sub(r'\s+', '', m.group(0))
        if w and w not in tags and w not in ('픽', '혜택', '특전'):
            tags.append(w)
    return tags[:4]


def parse_rate(raw, comp=''):
    """객실명 1개 → 패키지 정보 dict 또는 None(패키지 아님)."""
    t = _norm(raw)
    if not t:
        return None
    items, room_only = extract_items(t)
    cats = sorted({ITEM_CAT[i] for i in items}, key=CAT_ORDER.get)
    has_marker = bool(MARKER.search(t))
    if not (has_marker or any(c in BUNDLE_CATS for c in cats)):
        return None
    lab = pick_label(t, comp)
    if lab:
        disp, key = lab
        kind, gkey = 'N', 'N|' + key
    else:
        kcats = [c for c in cats if c in KEY_CATS]
        if not kcats:
            return None              # 이름도 구성도 없는 '패키지' 문구 — 판단 불가
        kind, gkey, disp = 'G', 'G|' + '+'.join(kcats), None
    return {'kind': kind, 'key': gkey, 'name': disp, 'items': items, 'cats': cats,
            'room_only': room_only, 'promo': promo_tags(t),
            'example': re.sub(r'\s+', ' ', t.replace(EMO, ' ')).strip()[:180]}


def _item_sort(i):
    return (CAT_ORDER.get(ITEM_CAT.get(i), 99), ITEM_ORDER.get(i, 99))


def item_combo_name(items):
    shown = [i for i in sorted(items, key=_item_sort) if ITEM_CAT.get(i) != '기타']
    return '+'.join(shown[:5]) if shown else '구성'


# ------------------------------------------------------------------ 파일 읽기
def list_files(root):
    root = Path(root)
    files = {}
    for sub, pat in (('data/daily_extract', 'sono_daily_*.csv'), ('exports', 'sono_competitor_prices_*.csv')):
        for f in sorted((root / sub).glob(pat)):
            m = re.search(r'(\d{8})', f.name)
            if m:
                files[m.group(1)] = f          # exports가 나중 → 같은 날짜면 덮어씀(우선)
    return [(d, files[d]) for d in sorted(files)]


def _d(s):
    try:
        return date.fromisoformat((s or '')[:10])
    except ValueError:
        return None


def _ota(v):
    return v.split('/', 1)[1] if '/' in v else v


def _pct(hist, q):
    n = sum(hist.values())
    if not n:
        return None
    k, acc = q * (n - 1), 0
    for v in sorted(hist):
        acc += hist[v]
        if acc - 1 >= k:
            return v * 1000
    return max(hist) * 1000


class Group:
    __slots__ = ('comp', 'kind', 'key', 'obs', 'days', 'by_day', 'seen_from', 'seen_to', 'stay_from', 'stay_to', 'stay_ym',
                 'hist', 'wk', 'we', 'otas', 'items', 'names', 'name_items', 'combos', 'examples', 'promo', 'room_only')

    def __init__(self, comp, kind, key):
        self.comp, self.kind, self.key = comp, kind, key
        self.obs = 0
        self.days = set()
        self.by_day = Counter()
        self.seen_from = self.seen_to = self.stay_from = self.stay_to = None
        self.stay_ym, self.hist, self.wk, self.we = Counter(), Counter(), Counter(), Counter()
        self.otas, self.items, self.names, self.combos = Counter(), Counter(), Counter(), Counter()
        self.examples, self.promo = Counter(), Counter()
        self.name_items = {}
        self.room_only = 0

    def add(self, day, ci, price, ota, p):
        self.obs += 1
        self.days.add(day)
        self.by_day[day] += 1
        self.seen_from = min(self.seen_from or day, day)
        self.seen_to = max(self.seen_to or day, day)
        self.stay_from = min(self.stay_from or ci, ci)
        self.stay_to = max(self.stay_to or ci, ci)
        self.stay_ym[ci.strftime('%Y%m')] += 1
        b = int(price // 1000)
        self.hist[b] += 1
        (self.we if ci.weekday() in (4, 5) else self.wk)[b] += 1
        self.otas[ota] += 1
        for i in p['items']:
            self.items[i] += 1
        if p['name']:
            self.names[p['name']] += 1
            if p['name'] not in self.name_items:
                self.name_items[p['name']] = frozenset(ITEM_CAT[i] for i in p['items'] if ITEM_CAT[i] != '기타')
        self.combos[item_combo_name(p['items'])] += 1
        self.examples[p['example']] += 1
        for t in p['promo']:
            self.promo[t] += 1
        self.room_only += p['room_only']


def _display_name(g):
    if g.kind == 'G':
        return g.combos.most_common(1)[0][0] + ' 포함'
    top = g.names.most_common(1)[0][0]
    if len(set(g.name_items.values())) > 1:   # 같은 이름의 여러 구성(예: 펀펀 케이블카/요트) → 구성 단어 뺀 이름
        bare = re.sub(r'\s+', ' ', PERSON.sub(' ', _strip_items(top))).strip(' -|_+&,')
        if len(re.sub(r'[\W\d_]+', '', bare)) >= 2:
            return bare
    return top


def build(crawler_root, today=None):
    files = list_files(crawler_root)
    if not files:
        return None
    parse_cache = {}
    groups = {}
    comp_stat = defaultdict(lambda: {'obs': 0, 'pkg': 0, 'room': Counter()})
    pair_last, prop_last = {}, {}
    unmapped = Counter()
    rows_used = 0
    for dstr, fp in files:
        day = date(int(dstr[:4]), int(dstr[4:6]), int(dstr[6:8]))
        seen = set()
        with open(fp, encoding='utf-8-sig', newline='') as fh:
            rd = csv.reader(fh)
            try:
                hdr = [HDR_ALIAS.get(h.strip(), h.strip()) for h in next(rd)]
            except StopIteration:
                continue
            ix = {h: i for i, h in enumerate(hdr)}
            need = ('소노사업장', '경쟁사명', 'OTA', '체크인', '체크아웃', '객실유형', '판매가(원)', '판매상태')
            if any(c not in ix for c in need):
                print(f'  ⚠ {fp.name}: 필요한 열 없음 — 건너뜀', file=sys.stderr)
                continue
            i_sp, i_cp, i_ota, i_ci, i_co = ix['소노사업장'], ix['경쟁사명'], ix['OTA'], ix['체크인'], ix['체크아웃']
            i_rt, i_pr, i_st = ix['객실유형'], ix['판매가(원)'], ix['판매상태']
            i_own, i_cur = ix.get('is_own'), ix.get('통화')
            width = len(hdr)
            for row in rd:
                if len(row) < width:
                    continue
                sono, comp = row[i_sp].strip(), row[i_cp].strip()
                own = (row[i_own] in ('True', 'true', '1')) if i_own is not None else (comp == sono)
                if own or row[i_st] != 'available':
                    continue
                if i_cur is not None and row[i_cur] not in ('', 'KRW'):
                    continue
                raw_ota = row[i_ota].strip()
                if raw_ota in EXCLUDE_DIRECT_OTA:
                    continue
                rt = row[i_rt].strip()
                if not rt or EXCLUDE_SONO.search(sono):
                    continue
                disp = SONO_TO_DISPLAY.get(sono)
                if not disp:
                    unmapped[sono] += 1
                    continue
                ci, co = _d(row[i_ci]), _d(row[i_co])
                try:
                    price = float(row[i_pr])
                except ValueError:
                    continue
                if not ci:
                    continue
                nights = (co - ci).days if co and co > ci else 1
                price /= nights
                if not (PRICE_MIN <= price <= PRICE_MAX):
                    continue
                pk = (disp, comp)
                if pair_last.get(pk, date.min) < day:
                    pair_last[pk] = day
                if prop_last.get(disp, date.min) < day:
                    prop_last[disp] = day
                ota = _ota(raw_ota)
                uk = (comp, ota, ci, rt, int(price))
                if uk in seen:               # 경쟁 짝이 겹치는 사업장 중복 수집
                    continue
                seen.add(uk)
                rows_used += 1
                cs = comp_stat[comp]
                cs['obs'] += 1
                ck = (comp, rt)
                p = parse_cache.get(ck, 0)
                if p == 0:
                    p = parse_cache[ck] = parse_rate(rt, comp)
                if p is None:
                    cs['room'][int(price // 1000)] += 1
                    continue
                cs['pkg'] += 1
                gk = (comp, p['key'])
                g = groups.get(gk)
                if g is None:
                    g = groups[gk] = Group(comp, p['kind'], p['key'])
                g.add(day, ci, price, ota, p)

    base = max(prop_last.values()) if prop_last else None
    if base is None:
        return None
    # 사업장별 경쟁 짝: 그 사업장 마지막 수집일 기준 30일 안에 보인 짝
    props = {}
    for (disp, comp), last in pair_last.items():
        if last >= prop_last[disp] - timedelta(days=PAIR_RECENT_DAYS):
            props.setdefault(disp, set()).add(comp)
    props_out = {}
    for disp in sorted(set(props) | set(INHERIT)):
        if disp in INHERIT:
            src = INHERIT[disp]
            if src in props:
                props_out[disp] = {'competitors': sorted(props[src]), 'via': src}
            continue
        props_out[disp] = {'competitors': sorted(props[disp]), 'via': None}
    comp_props = defaultdict(set)
    for disp, v in props_out.items():
        for c in v['competitors']:
            comp_props[c].add(disp)

    pkgs = []
    for g in groups.values():
        if len(g.days) < MIN_DAYS or g.obs < MIN_OBS:
            continue
        thr = max(1, g.obs * 0.05)
        items = sorted([i for i, n in g.items.items() if n >= thr], key=_item_sort)
        cats = sorted({ITEM_CAT[i] for i in items} - {'기타'}, key=CAT_ORDER.get)
        pkgs.append({
            'id': g.comp + '|' + g.key,
            'competitor': g.comp, 'short': short_name(g.comp), 'brand': brand_of(g.comp),
            'props': sorted(comp_props.get(g.comp, ())),
            'name': _display_name(g), 'named': g.kind == 'N',
            'inclusions': cats, 'items': items,
            'price_min': min(g.hist) * 1000, 'price_p50': _pct(g.hist, 0.5), 'price_max': max(g.hist) * 1000,
            'price_p10': _pct(g.hist, 0.1), 'price_p90': _pct(g.hist, 0.9),
            'wk_p50': _pct(g.wk, 0.5), 'we_p50': _pct(g.we, 0.5),
            'obs': g.obs, 'days': len(g.days),
            'obs30': sum(n for d, n in g.by_day.items() if d > base - timedelta(days=30)),
            'seen_from': g.seen_from.isoformat(), 'seen_to': g.seen_to.isoformat(),
            'active': g.seen_to >= base - timedelta(days=ACTIVE_DAYS - 1),
            'stay_from': g.stay_from.isoformat(), 'stay_to': g.stay_to.isoformat(),
            'stay_ym': dict(sorted(g.stay_ym.items())),
            'otas': [o for o, _ in g.otas.most_common(6)],
            'promo': [t for t, _ in g.promo.most_common(3)],
            'room_only_share': round(g.room_only / g.obs, 3),
            'example': g.examples.most_common(1)[0][0],
            'variants': len(g.names) if g.kind == 'N' else len(g.combos),
        })
    pkgs.sort(key=lambda k: (k['competitor'], not k['active'], not k['named'], -k['obs']))

    comps_out = {}
    for comp, cs in sorted(comp_stat.items()):
        if comp not in comp_props:
            continue
        comps_out[comp] = {
            'short': short_name(comp), 'brand': brand_of(comp), 'props': sorted(comp_props[comp]),
            'obs': cs['obs'], 'pkg_obs': cs['pkg'], 'pkg_share': round(cs['pkg'] / cs['obs'], 3) if cs['obs'] else 0,
            'room_p50': _pct(cs['room'], 0.5),
            'packages': sum(1 for k in pkgs if k['competitor'] == comp),
        }
    now = today or datetime.now(KST)
    return {
        'meta': {
            'built': now.strftime('%Y-%m-%d %H:%M'),
            'base_date': base.isoformat(),
            'date_from': files[0][0][:4] + '-' + files[0][0][4:6] + '-' + files[0][0][6:],
            'files': len(files), 'rows': rows_used, 'packages': len(pkgs),
            'active_packages': sum(1 for k in pkgs if k['active']),
            'categories': CATEGORIES,
            'unmapped': dict(unmapped.most_common(10)),
            'rules': {
                'package': '이름표(패키지·PKG·Package·에디션) 또는 구성(조식·식음·와인·사우나·워터파크·스키·라운지·키즈·체험·굿즈·바우처 등)이 붙은 요금. '
                           '수영장만 붙은 요금은 객실 기본 혜택으로 보고 제외',
                'group': '경쟁사 × 패키지 이름(이름이 구성뿐이면 경쟁사 × 구성 종류) · 같은 날 같은 요금 중복은 1건',
                'price': 'OTA 1박 판매가(부가세·구성 포함) · 주중 = 일~목 체크인, 주말 = 금·토',
                'period': '판매 관찰 = 가격 수집일 처음~마지막 · 진행 중 = 최근 %d일 안에 보임' % ACTIVE_DAYS,
                'pair': '사업장별 경쟁사 = 그 사업장 최근 %d일 수집 기준(펫비발디는 벨비발디와 같은 단지 기준)' % PAIR_RECENT_DAYS,
                'min': '수집일 %d일·%d건 미만 묶음 제외' % (MIN_DAYS, MIN_OBS),
            },
        },
        'props': props_out,
        'competitors': comps_out,
        'packages': pkgs,
    }


def main(argv=None):
    ap = argparse.ArgumentParser(description='경쟁사 패키지 파서 → competitor_packages.json')
    ap.add_argument('--crawler-root', default=str(CRAWLER_DEFAULT))
    ap.add_argument('--out', default=str(OUT))
    a = ap.parse_args(argv)
    doc = build(a.crawler_root)
    if not doc:
        print(f'⚠ 경쟁사 가격 CSV 없음({a.crawler_root}) — competitor_packages.json 저장 안 함(기존 유지)', file=sys.stderr)
        return 0
    if not doc['packages']:
        print('⚠ 패키지 0건 — 저장 안 함(기존 유지)', file=sys.stderr)
        return 0
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix('.json.tmp')
    tmp.write_text(json.dumps(doc, ensure_ascii=False, separators=(',', ':')), encoding='utf-8')
    tmp.replace(out)
    m = doc['meta']
    print(f"✅ competitor_packages.json — 파일 {m['files']}개({m['date_from']}~{m['base_date']}) · 경쟁 요금 {m['rows']:,}건 · "
          f"패키지 {m['packages']}개(진행 중 {m['active_packages']}) · {out.stat().st_size / 1024:.0f}KB")
    return 0


if __name__ == '__main__':
    sys.exit(main())
