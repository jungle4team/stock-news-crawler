import io
import os
import zipfile
from datetime import timedelta
from unittest.mock import MagicMock, Mock, patch

import requests

from disclosure import daily, documents, intraday
from disclosure.__main__ import save_day
from disclosure.budget import Exhausted, Metered
from tests.dart_case import DartCase


def filing(day, n):
    stamp = day.strftime('%Y%m%d')
    return dict(rcept_no=f'{stamp}{n:06}', rcept_dt=stamp, corp_code='00000001',
                corp_name='가상전자', corp_cls='K', report_nm='원공시' if n == 1 else '[정정]공시')


def page(n, pages, *rows):
    return dict(status='000', page_no=n, total_page=pages, total_count=len(rows), list=rows)


def response(body):
    r = MagicMock(status_code=200)
    if isinstance(body, dict):
        r.json.return_value = body
    else:
        r.content = body
    r.__enter__.return_value = r
    return r


def archive(row):
    data = io.BytesIO()
    with zipfile.ZipFile(data, 'w') as z:
        z.writestr(row['rcept_no'] + '.xml', '<document/>')
    return response(data.getvalue())


class IntradayTests(DartCase):
    def setUp(self):
        super().setUp()
        self.day = self.now.date()
        self.a, self.b = (filing(self.day, n) for n in (1, 2))
        self.enterContext(patch.dict(os.environ, DART_DAILY_CALLS='20', DART_LIVE_RESERVE='10'))
        self.enterContext(patch('time.sleep'))
        self.enterContext(patch.object(documents.shutil, 'disk_usage', return_value=Mock(free=20 * 1024**3)))

    def poll(self, *results, day=None, limit=10):
        session = Mock()
        session.get.side_effect = results
        return intraday.poll(self.db, session, 'test', day or self.day, limit)

    def test_changing_pages_deduplicate_and_do_not_complete_day(self):
        # A duplicate appears across pages, then a correction with its own ID.
        counts, calls = self.poll(response(page(1, 2, self.a, self.a)),
                                  response(page(2, 3, self.a, self.b)),
                                  archive(self.b), archive(self.a))
        self.assertEqual((counts['saved'], calls), (2, 4))
        self.assertEqual(self.one('SELECT count(*) FROM disclosure.crawl_progress'), 0)
        self.assertEqual(self.one('SELECT count(published_at) FROM disclosure.filings'), 0)
        self.assertEqual(self.one("SELECT count(*) FROM pipeline.outbox WHERE processing_mode='REALTIME'"), 2)
        self.assertEqual(self.poll(response(page(1, 1, self.b, self.a)))[1], 1)
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 2)
        self.assertEqual(self.one('SELECT calls FROM disclosure.api_usage'), 5)
        lag = self.one("""SELECT max(o.created_at-f.first_seen_at)
            FROM pipeline.outbox o JOIN disclosure.filings f ON f.filing_id=o.document_id""")
        self.assertGreaterEqual(lag.total_seconds(), 0)
        print('synthetic first_seen to outbox max ms', round(lag.total_seconds()*1000, 1))

    def test_overnight_reconciliation_preserves_first_request(self):
        self.poll(response(page(1, 1, self.a)), limit=0)
        tomorrow = self.day + timedelta(days=1)
        self.db.execute("INSERT INTO disclosure.crawl_progress VALUES ('DART',%s,1,now())", (self.day,))
        session = Mock()
        session.get.side_effect = [response(page(1, 1, self.b, self.a)), archive(self.b), archive(self.a)]
        with self.connect() as db, patch.object(daily, 'START', self.day):
            meter = Metered(db, session)
            daily.refresh_list(db, meter, tomorrow, 'test')
            documents.run(db, meter, tomorrow, 10, 'test')
        self.assertEqual(self.one("SELECT total_count FROM disclosure.crawl_progress"), 2)
        self.assertEqual(self.db.execute("""SELECT collection_mode,processing_mode FROM pipeline.outbox
            ORDER BY document_id""").fetchall(), [('REALTIME', 'REALTIME'), ('BACKFILL', 'BACKFILL')])
        self.assertEqual(self.one('SELECT historical FROM disclosure.api_usage'), 3)

    def test_reserved_calls_retries_and_quota_restart(self):
        with patch.dict(os.environ, DART_DAILY_CALLS='4', DART_LIVE_RESERVE='3'):
            historical = Mock()
            meter = Metered(self.db, historical)
            meter.get('synthetic')
            with self.assertRaises(Exhausted):
                meter.get('synthetic')
            self.assertEqual(historical.get.call_count, 1)
            counts, calls = self.poll(requests.Timeout(), response(page(1, 1, self.a)), archive(self.a))
            self.assertEqual((counts['saved'], calls), (1, 3))
            with self.assertRaises(Exhausted):
                self.poll()
            self.assertEqual(self.one('SELECT calls FROM disclosure.api_usage'), 4)

    def test_api_stop_and_restart_on_new_day(self):
        with patch('disclosure.budget.datetime') as clock:
            clock.now.return_value = self.now
            with self.assertRaises(Exhausted):
                self.poll(response(page(1, 1, self.a)), response(b'<status>020</status>'))
            with self.assertRaises(Exhausted):
                self.poll()
            self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 0)
            clock.now.return_value = self.now + timedelta(days=1)
            self.poll(response({'status': '013'}), archive(self.a), day=clock.now.return_value.date())
        self.assertEqual(self.one('SELECT processing_mode FROM pipeline.outbox'), 'REALTIME')
        self.assertEqual(self.one('SELECT count(*) FROM disclosure.api_usage'), 2)

    def test_bulk_lock_does_not_block_another_receipt(self):
        with self.connect() as other:
            other.execute("SELECT pg_advisory_lock(hashtext('disclosure.documents'))")
            other.execute("SELECT pg_advisory_lock(%s::bigint)", (int(self.b['rcept_no']),))
            self.poll(response(page(1, 1, self.a, self.b)), archive(self.a))
            self.assertEqual(self.one('SELECT document_id FROM pipeline.outbox'), self.a['rcept_no'])
        self.poll(response(page(1, 1, self.a, self.b)), archive(self.b))
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 2)
        with self.connect() as other:
            other.execute("SELECT pg_advisory_lock(hashtext('disclosure.intraday'))")
            self.assertIsNone(self.poll())

    def test_missing_then_available_and_interrupted_save(self):
        listing = response(page(1, 1, self.a))
        self.poll(listing, response(b'<status>014</status>'))
        self.assertEqual(self.one('SELECT status FROM disclosure.documents'), 'retry')
        with patch.object(documents, 'capture', side_effect=RuntimeError('crash')):
            with self.assertRaisesRegex(RuntimeError, 'crash'):
                self.poll(listing, archive(self.a))
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 0)
        self.assertEqual(self.poll(listing)[1], 1)
        self.assertEqual(self.one('SELECT processing_mode FROM pipeline.outbox'), 'REALTIME')
        self.assertIsNone(self.one('SELECT collected_at FROM pipeline.snapshots'))

    def test_manual_request_not_promoted(self):
        save_day(self.db, self.day, [self.a])
        documents.reserve_backfill(self.db, self.a['rcept_no'])
        self.poll(response(page(1, 1, self.a)))
        self.assertEqual(self.one('SELECT archive_request_mode FROM disclosure.filings'), 'BACKFILL')
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 0)

    def test_bad_page_does_not_starve_previous_reservations(self):
        self.poll(response(page(1, 1, self.a)), limit=0)
        with self.assertRaises(documents.StopDownload):
            self.poll(response(page(2, 2, self.b)), archive(self.a))
        self.assertEqual(self.one('SELECT document_id FROM pipeline.outbox'), self.a['rcept_no'])
        self.assertEqual(self.one('SELECT count(*) FROM disclosure.crawl_progress'), 0)
