import csv
import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
import parse_competitor_packages as P  # noqa: E402


def rate(raw, comp=''):
    return P.parse_rate(raw, comp)


class ParseRate(unittest.TestCase):
    def test_named_package_with_inclusions(self):
        p = rate('❄️스노우 OPEN 패키지❄️스카이 로얄 40평(A/B 타입 랜덤 배정) - [4인제공] 온도 조식뷔페+스노우빌리지 종일권+'
                 '블루캐니언 실내 워터파크', '휘닉스 리조트 평창')
        self.assertEqual(p['kind'], 'N')
        self.assertEqual(p['name'], '스노우 OPEN 패키지')
        self.assertEqual(p['cats'], ['조식', '워터파크', '스키'])
        # 영문/한글 '오픈'은 같은 묶음
        q = rate('스카이 스탠다드 20평(스노우 오픈 PKG)', '휘닉스 리조트 평창')
        self.assertEqual(p['key'], q['key'])

    def test_name_of_inclusion_words_only_is_grouped_by_composition(self):
        a = rate('[조식 2인 패키지] 카카오프렌즈 스카이 스탠다드', '휘닉스 리조트 평창')
        b = rate('카카오 스카이스탠다드패밀리(조식2인)', '휘닉스 리조트 평창')
        c = rate('[Water Park - Breakfast Package for 2] Standard (20PY)', '휘닉스 리조트 평창')
        self.assertEqual((a['kind'], a['key']), ('G', 'G|조식'))
        self.assertEqual(b['key'], 'G|조식')
        self.assertEqual(c['key'], 'G|조식+워터파크')
        self.assertEqual(rate('[조식+온천 2인 패키지] 슈페리어 더블', '아산 온양관광호텔')['key'], 'G|조식+사우나·스파')

    def test_campaign_variants_share_one_group(self):
        a = rate('⛵펀펀 요트 패키지⛵키즈 프리미엄 트윈룸 - 조식 3인 + 요트 티켓 3매 제공', '히든베이 호텔')
        b = rate('키즈 프리미엄 트윈(펀펀 아쿠아플라넷 PKG)', '히든베이 호텔')
        self.assertEqual(a['key'], b['key'])
        c = rate('키즈 프리미엄 트윈(키캉스PKG★, 조식(성인2인+소인1인)+하우스키트(다다움파/박당제공))', '히든베이 호텔')
        d = rate('❤️히든베이 키캉스❤️키즈 프리미엄 트윈룸 ㅣ 성인 2인 & 소인 1인 조식 + 하우스키트 제공', '히든베이 호텔')
        self.assertEqual(c['key'], d['key'])            # 경쟁사 이름(히든베이)은 묶음 키에서 뺌
        self.assertIn('키즈 시설', c['items'])
        e = rate('🌨️평창 트래블로그ㅣ하늘목장 패키지🌨️ 스위트 - 조식뷔페 2인 + 하늘목장 입장권 2매 제공', '한화리조트 평창')
        f = rate('🚠트래블로그 | 케이블카🚠 스위트  - 케이블카 왕복 탑승권 2매 제공', '한화리조트 평창')
        self.assertEqual(e['key'], f['key'])            # 'ㅣ'(NFKC 후 다른 글자)도 구분자

    def test_not_a_package(self):
        for comp, s in [
            ('그랜드 조선 부산', '키즈 디럭스 시티뷰(Gold class, 수영장 무제한 access)'),     # 수영장만 = 객실 혜택
            ('웨스틴 조선 부산', '디럭스룸, 공원전망 - 실내 수영장 및 피트니스 무료 이용(1)1 + 투숙객 사우나 50% 할인(1)1'),
            ('웨스틴 조선 부산', '이그제큐티브 파크 스위트룸 - 클럽 라운지 이용 가능, 킹침대 1개'),    # 라운지만 = 객실 등급
            ('신라스테이 부산', '프리미어 디럭스 패밀리룸, 바다 전망 (No Pool Access)'),
            ('신라스테이 부산', '[룸온리] 프리미어 디럭스 패밀리 트윈 시티뷰 + 미니바 무료'),
            ('변산반도 스테이리조트', 'A-302(스파)  [체크인]15:00 [체크아웃]11:00'),            # 스파 = 객실 안 욕조
            ('영덕 힐링턴 리조트', '스파 하프 오션 뷰룸 - (체크아웃: 11:00 전)'),
            ('여수 베네치아 호텔&스위트', '키즈 풀 스위트'),
            ('블룸비스타 호텔', '콩순이 패밀리 키즈룸'),
            ('휘닉스 리조트 평창', '스탠다드 콘도 (더블베드 / 온돌, 반려동물 동반 가능)'),
            ('한화리조트 평창', '로얄 스위트 (멍패커_시네마) - Room Only'),
            ('한화리조트 설악', '[객실단품] 쏘라노 디럭스(모던)'),
            ('글로스터호텔 킨텍스', '글로스터 시네마 킹'),
            ('제주 신화월드 호텔앤리조트', '수페리어 트윈룸 - 워터파크 전망'),
        ]:
            self.assertIsNone(rate(s, comp), s)

    def test_discount_and_negation_are_not_inclusions(self):
        p = rate('디럭스 저층 해변 현장배정 [조식포함]+수영장＆피트니스 무료, 사우나 50％ 할인', '웨스틴 조선 부산')
        self.assertEqual(p['key'], 'G|조식+수영장')
        self.assertNotIn('사우나', p['items'])
        p = rate('본관 시티더블, [룸온리] 씨메르+오션스파풀+키즈빌리지 PKG', '파라다이스 호텔 부산')
        self.assertEqual(p['kind'], 'G')                 # '룸온리'는 이름 아님
        self.assertEqual(p['cats'], ['사우나·스파', '수영장', '키즈'])
        self.assertTrue(p['room_only'])

    def test_promo_and_season_words_are_not_names(self):
        for comp, s in [('오시아노관광호텔', '[🎉숙박세일페스타🎉] 스탠다드 더블 - 조식 2인 PKG'),
                        ('파라다이스 호텔 부산', '[초강력특가] 본관오션테라스더블+씨메르+오션풀'),
                        ('L7 호텔 부산', '스탠다드 퀸 타운뷰(성수기 수영장 PKG 4부)'),
                        ('웰리힐리파크', '스위트 B(워터파크 하이시즌 PKG)'),
                        ('하이원리조트 힐콘도', '마운틴콘도 테라스 스위트 MTS 동계 상시 PKG★리프트 2인 [체크인]15:00 [체크아웃]11:00')]:
            p = rate(s, comp)
            self.assertIsNotNone(p, s)
            if p['kind'] == 'N':
                self.assertNotRegex(p['name'], r'특가|세일|페스타|체크인|시즌|성수기', s)
        self.assertEqual(rate('스위트 B(워터파크 하이시즌 PKG)', '웰리힐리파크')['key'], 'G|워터파크')
        self.assertEqual(rate('💎Season Edition💎스카이 스탠다드 20평 - [2인제공] 시즌 액티비티 1종+F&B 1회',
                              '휘닉스 리조트 평창')['name'], 'Season Edition')

    def test_display_name_strips_room_words(self):
        p = rate('스위트 베드 평창 트래블로그 패키지 허브나라', '한화리조트 평창')
        self.assertTrue(p['name'].startswith('평창 트래블로그'), p['name'])
        p = rate('[초강력특가] 스탠다드 시티뷰 체크인시 배정+태양의서커스PKG', '신라스테이 부산')
        self.assertEqual(p['name'], '태양의서커스PKG')


HDR_KO = ['수집일시', '소노사업장', '사업장ID', '경쟁사명', 'OTA', '체크인', '체크아웃', '객실유형', '객실카테고리', '판매가(원)',
          '통화', '판매상태', 'URL', '오류', 'is_own', 'is_promo', '별점(10점)', '리뷰수']
HDR_EN_NO_OWN = ['crawled_at', 'property_name', 'property_id', 'competitor_name', 'ota', 'checkin_date', 'checkout_date',
                 'room_type', 'price', 'currency', 'availability', 'url', 'error']
PKG = '❄️스노우 OPEN 패키지❄️스탠다드 20평 - [2인제공] 조식뷔페+블루캐니언 워터파크'


def write_csv(path, header, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, 'w', encoding='utf-8-sig', newline='') as fh:
        w = csv.writer(fh)
        w.writerow(header)
        w.writerows(rows)


def ko_row(day, sono, comp, ota, ci, co, rt, price, status='available', own='False'):
    return [day + ' 19:00:00', sono, 'x', comp, ota, ci, co, rt, '', str(price), 'KRW', status, '', '', own, 'False', '0', '0']


class Build(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def make(self):
        comp = '휘닉스 리조트 평창'
        cis = ['2026-12-0%d' % d for d in range(1, 7)]            # 12/1(화)~12/6(일): 금·토 = 12/4·12/5
        rows = []
        for i, ci in enumerate(cis):
            co = ci[:-1] + str(int(ci[-1]) + 1)
            price = 300000 + i * 10000
            # 비발디 4개 사업장이 같은 경쟁사를 중복 수집 → 1건으로 셈
            rows.append(ko_row('2026-11-28', '소노벨 비발디파크', comp, '네이버호텔/TripBToz', ci, co, PKG, price))
            rows.append(ko_row('2026-11-28', '소노캄 비발디파크', comp, '네이버호텔/TripBToz', ci, co, PKG, price))
            rows.append(ko_row('2026-11-28', '소노벨 비발디파크', comp, '네이버호텔/야놀자', ci, co, '스탠다드 20평', price - 50000))
        rows.append(ko_row('2026-11-28', '소노벨 비발디파크', '소노벨 비발디파크', '야놀자', cis[0], '2026-12-02', '패밀리', 200000, own='True'))
        rows.append(ko_row('2026-11-28', '소노벨 비발디파크', comp, '네이버호텔/TripBToz', cis[0], '2026-12-02', PKG, 999999, status='sold_out'))
        rows.append(ko_row('2026-11-28', '팔라티움 해운대 바이 소노펠리체', '파라다이스 호텔 부산', '네이버호텔/TripBToz', cis[0],
                           '2026-12-02', '[조식 2인 패키지] 디럭스', 400000))
        rows.append(ko_row('2026-11-28', '소노벨 비발디파크', comp, '여기어때', cis[0], '2026-12-02', PKG, 1000000))  # 시험 수집 경로
        write_csv(self.root / 'exports' / 'sono_competitor_prices_20261128.csv', HDR_KO, rows)
        # 둘째 날: is_own 열 없는 옛 영문 헤더(경쟁사 = 경쟁사명 ≠ 우리 사업장)
        rows2 = [['2026-11-29 19:00:00', '소노벨 비발디파크', 'x', comp, '네이버호텔/TripBToz', ci, ci[:-1] + str(int(ci[-1]) + 1),
                  PKG, str(310000), 'KRW', 'available', '', ''] for ci in cis]
        rows2.append(['2026-11-29 19:00:00', '소노벨 비발디파크', 'x', '소노벨 비발디파크', '야놀자', cis[0], '2026-12-02', '패밀리',
                      '200000', 'KRW', 'available', '', ''])
        write_csv(self.root / 'data' / 'daily_extract' / 'sono_daily_20261129.csv', HDR_EN_NO_OWN, rows2)

    def test_end_to_end(self):
        self.make()
        doc = P.build(self.root)
        self.assertEqual(doc['meta']['base_date'], '2026-11-29')
        self.assertEqual(doc['meta']['files'], 2)
        self.assertEqual(doc['meta']['rows'], 6 + 6 + 6)          # 패키지 6+6, 객실만 6 (중복·자사·매진·제외 빠짐)
        self.assertEqual(sorted(doc['props']), ['01.벨비발디', '02.캄비발디', '03.펫비발디'])
        self.assertEqual(doc['props']['03.펫비발디']['via'], '01.벨비발디')
        self.assertEqual(len(doc['packages']), 1)
        k = doc['packages'][0]
        self.assertEqual(k['name'], '스노우 OPEN 패키지')
        self.assertEqual(k['inclusions'], ['조식', '워터파크'])
        self.assertEqual((k['obs'], k['days']), (12, 2))
        self.assertEqual((k['price_min'], k['price_max']), (300000, 350000))
        self.assertEqual(k['we_p50'], 330000)                     # 금(12/4)=330천·토(12/5)=340천 + 둘째날 310천×2
        self.assertEqual((k['seen_from'], k['seen_to'], k['active']), ('2026-11-28', '2026-11-29', True))
        self.assertEqual((k['stay_from'], k['stay_to']), ('2026-12-01', '2026-12-06'))
        self.assertEqual(k['stay_ym'], {'202612': 12})
        self.assertEqual(k['props'], ['01.벨비발디', '02.캄비발디', '03.펫비발디'])
        c = doc['competitors']['휘닉스 리조트 평창']
        self.assertEqual((c['obs'], c['pkg_obs'], c['short']), (18, 12, '휘닉스 평창'))

    def test_no_source_files_writes_nothing(self):
        out = self.root / 'out.json'
        out.write_text('{"keep": true}', encoding='utf-8')
        self.assertIsNone(P.build(self.root))
        with redirect_stderr(io.StringIO()):
            self.assertEqual(P.main(['--crawler-root', str(self.root), '--out', str(out)]), 0)
        self.assertEqual(json.loads(out.read_text(encoding='utf-8')), {'keep': True})


if __name__ == '__main__':
    unittest.main()
