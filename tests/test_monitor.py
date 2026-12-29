import json
import os
import unittest
from unittest.mock import patch

import monitor


class MonitorTests(unittest.TestCase):
    def tearDown(self):
        monitor.CACHE.clear()

    def test_latency_nearest_rank(self):
        from news.telemetry import latency_summary
        report = latency_summary([('A','live',i,i==100) for i in range(1,101)]
                                 + [('A','history',400,False)])
        self.assertEqual(report[0]['mode'], 'history')
        self.assertEqual([report[1][key] for key in ('p50','p95','p99','timeouts')], [50,95,99,1])

    def test_report_cache(self):
        monitor.CACHE.clear()
        with patch.object(monitor, 'snapshot', return_value={"articles": []}) as query:
            self.assertEqual(json.loads(monitor.report()), {"articles": []})
            self.assertEqual(monitor.report(), monitor.report())
            query.assert_called_once()
            monitor.CACHE['expires'] = -1
            monitor.report()
            self.assertEqual(query.call_count, 2)

    def test_telemetry(self):
        import tempfile
        import threading
        from pathlib import Path
        from news import telemetry as t
        with tempfile.TemporaryDirectory() as root, patch.object(t, "DB", Path(root)/"metrics.db"), patch.object(t, "_local", threading.local()):
            self.assertFalse(t.metrics(7)["available"])
            with patch.object(t.time, "time", return_value=100000):
                t.record(("매체", "live"), 429, 1.5, 3600, elapsed=0.321)
                t.record(("매체", "live"), 200, 1.5)
                t.record(("매체", "live"), -1)
                t.checkpoint(7, 14, 22, 3)
                snapshot = t.metrics(7)
                self.assertEqual(snapshot["starts"][0]["saved"], 14)
                self.assertEqual(t.metrics(8)["starts"], [])
                self.assertEqual(snapshot["latency"][0]["p95"], 321)
                r = snapshot["calls"][0]
                self.assertEqual((r["calls"],r["limited"],r["reused"],r["retry_until"]), (2,1,1,103600))
            with patch.object(t.time, "time", return_value=103600):
                self.assertEqual(t.metrics(7)["calls"], [])
            t._local.conn.close()

    def test_latest_macro_run(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        with TemporaryDirectory() as root:
            path = Path(root) / 'macro.log'
            self.assertIsNone(monitor.macro_run(path))
            path.write_text("""INFO Starting incremental update 2026-12-29T09:00:00
INFO USD_KRW after=2026-12-20 inserted=3
INFO Finished inserted=3 failed=0
INFO Starting incremental update 2026-12-29T13:00:00
INFO US_CPI after=2026-11-01 inserted=0
ERROR WTI_SPOT failed, will retry from the last saved date
""")
            run = monitor.macro_run(path)
            self.assertEqual(run['results'], {'US_CPI': 0, 'WTI_SPOT': None})
            self.assertFalse(run['finished'])

    def test_log_missing(self):
        self.assertIsNone(monitor.log_age("missing-monitor-test.log"))

    @unittest.skipUnless(os.environ.get('TEST_MONITOR') == '1', 'Needs local dashboard and Chrome')
    def test_dashboard(self):
        from playwright.sync_api import sync_playwright
        with sync_playwright() as pw:
            browser = pw.chromium.launch(channel='chrome', headless=True)
            page = browser.new_page(viewport={"width": 1280, "height": 940})
            errors = []
            page.on("pageerror", lambda error: errors.append(str(error)))
            url = f"http://127.0.0.1:{monitor.PORT}/"
            page.goto(url)
            page.wait_for_selector('#metrics strong')
            self.assertEqual(page.locator('#metrics strong').count(), 4)
            self.assertEqual(page.locator('#bars .bar').count(), 24)
            page.click('[data-range="1"]')
            self.assertEqual(page.locator('#bars .bar').count(), 12)
            page.select_option('#graphMode','rt')
            self.assertTrue(page.evaluate("Array.from(document.querySelectorAll('.bar .bf')).every(e=>e.style.height==='0%')"))
            page.select_option('#source','history')
            self.assertTrue(page.evaluate('''[ "live","history" ].every(m=>
                sum(data.errors.filter(x=>x.mode===m&&x.final),"n")===sum(data[m],"failed"))'''))
            page.fill('#search','매일경제')
            self.assertIn('매일경제',page.inner_text('#outlets'))
            page.wait_for_selector('#gapStats b')
            self.assertIn('429', page.inner_text('#limits'))
            self.assertIn('최장 대기', page.inner_text('#queueSummary'))
            self.assertIn('중복률', page.inner_text('#queueSummary'))
            page.get_by_text('매체별 대기와 처리 결과', exact=True).click()
            self.assertIn('과거 큐 예상 완료', page.inner_text('#queueDetails'))
            page.select_option('#timingMode','history')
            self.assertTrue(page.inner_text('#timings'))
            self.assertNotIn('실시간',page.inner_text('#timings'))
            self.assertIn('기존 기사', page.inner_text('#dupes'))
            self.assertIn('실시간 누적',page.inner_text('#success'))
            page.select_option('#gapPeriod','month')
            page.select_option('#gapPub','매일경제')
            self.assertEqual(page.locator('#calendar i').count(),30)
            page.select_option('#gapPeriod','target')
            self.assertGreater(page.locator('#calendar i').count(),365)
            self.assertEqual(page.evaluate("reportRate([{status:'saved',n:3,failed:0,pending:0},{status:'unverified',n:2,pending:1,failed:0},{status:'existing',n:8,failed:0,pending:0}]).rate"), '75.0%')
            page.click('#hist summary')
            self.assertIn('목록 탐색',page.inner_text('#hist details'))
            if os.environ.get('MONITOR_PREVIEW'):
                page.screenshot(path=os.environ['MONITOR_PREVIEW'])
            page.set_viewport_size({"width":375,"height":800})
            self.assertTrue(page.evaluate("document.documentElement.scrollWidth<=innerWidth"))
            for view in ('dart', 'macro', 'newsView'):
                page.click(f'[data-view="{view}"]')
                self.assertTrue(page.is_visible('#' + view))
                self.assertTrue(page.evaluate("document.documentElement.scrollWidth<=innerWidth"))
            self.assertIn('공시 목록', page.inner_text('#dart'))
            self.assertEqual(page.locator('#macro table').first.locator('tbody tr').count(), len(monitor.CODES))
            sample = page.request.get(url+'api/status').json()
            sample['errors']=[dict(mode='history',publisher='매일경제',reason='HTTP 404 페이지 없음',n=7,final=True,lifetag=0),
                              dict(mode='history',publisher='매일경제',reason='HTTP 429 호출 제한',n=2,final=False,lifetag=0)]
            sample.update(history_lock=False,live_lock=False,live_age=901,
                          run={"starts_at":"2026-01-01","ends_at":"2026-02-01","id":1,"finished_at":None})
            page.route('**/api/status', lambda r: r.fulfill(json=sample))
            page.click('#reload')
            page.locator('#outlets').get_by_text('HTTP 429 호출 제한 · 재시도 2',exact=False).wait_for(timeout=5000)
            self.assertIn('중단 확인 필요',page.inner_text('#hist'))
            self.assertIn('로그 확인 필요',page.inner_text('#live'))
            self.assertIn('과거 뉴스 수집 중단', page.inner_text('#alerts'))
            self.assertIn('시각 산출 대기', page.inner_text('#hist'))
            self.assertIn('예상 완료', page.inner_text('#dart'))
            self.assertIn('HTTP 404 페이지 없음 · 최종 7', page.inner_text('#outlets'))
            self.assertIn('HTTP 429 호출 제한 · 재시도 2', page.inner_text('#outlets'))
            self.assertIn('HTTP 404',page.inner_text('#hist .causes'))
            page.unroute('**/api/status')
            page.route('**/api/status',lambda r:r.fulfill(status=503))
            page.click('#reload')
            page.wait_for_selector('#error',timeout=3000)
            self.assertEqual(page.locator('#metrics strong').count(),4)
            self.assertEqual(errors,[])
            browser.close()


class HealthTests(unittest.TestCase):
    def test_schedule_grace_and_interruption(self):
        from datetime import datetime, timedelta
        from zoneinfo import ZoneInfo
        now = datetime(2026, 12, 29, 13, 25, tzinfo=ZoneInfo('Asia/Seoul'))
        dart = dict(through=now.date()-timedelta(days=1), gaps=0, saved=1,
                    missing=0, total=2, active=False, checked=now)
        run = dict(start='2026-12-29T09:00:01', finished=True,
                   results=dict.fromkeys(monitor.CODES, 0))
        macro = dict(run=run, active=False)
        self.assertEqual(monitor.collection_health(now, dart, macro), [])
        self.assertIn('거시경제지표 예약 실행 지연',
                      monitor.collection_health(now+timedelta(minutes=6), dart, macro))
        dart.update(active=True, checked=now-timedelta(minutes=16), gaps=1)
        run['finished'] = False
        self.assertEqual(len(monitor.collection_health(now, dart, macro)), 3)

    def test_rules_alert_expires(self):
        import tempfile
        from pathlib import Path
        from datetime import datetime, timedelta
        with tempfile.TemporaryDirectory() as root:
            log = Path(root) / "data" / "history.log"
            log.parent.mkdir()
            now = datetime.fromisoformat("2026-12-29T09:01:00+09:00")
            log.write_text("2026-12-29T09:00:00+09:00 매체 rules ReadTimeout timeout retry in 120\n")
            self.assertEqual(monitor.rules_alerts(now, Path(root)),
                             ["매체 수집 규칙 조회 · 응답 시간 초과 · 09:02 이후 재시도"])
            self.assertEqual(monitor.rules_alerts(now+timedelta(minutes=1), Path(root)), [])
