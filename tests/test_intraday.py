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

    def test_unavailable_does_not_stop_new_downloads(self):
        rows = [filing(self.day, n) for n in range(1, 11)]
        missing = [response(b'<status>014</status>') for _ in range(5)]
        counts, calls = self.poll(response(page(1, 1, *rows)), *missing,
                                  *map(archive, reversed(rows[:5])))
        self.assertEqual((counts['saved'], counts['retry'], calls), (5, 5, 11))

    def test_retry_rotates_across_limit_and_new_arrivals(self):
        self.poll(response(page(1, 1, self.a)), *[requests.Timeout()] * 3)
        listing = response(page(1, 1, self.a, self.b))
        self.poll(listing, response(b'<status>014</status>'), limit=1)
        self.poll(listing, response(b'<status>013</status>'), limit=1)
        newer = response(page(1, 1, self.a, self.b, filing(self.day, 3)))
        self.poll(newer, archive(self.a), limit=1)
        self.assertEqual(self.one('SELECT document_id FROM pipeline.outbox'), self.a['rcept_no'])

    def test_repeated_unavailable_waits_then_saves_realtime(self):
        listing = response(page(1, 1, self.a))
        for code in (b'013', b'014'):
            self.poll(listing, response(b'<status>' + code + b'</status>'))
        self.assertEqual(self.poll(listing)[1], 1)
        self.db.execute("UPDATE disclosure.documents SET checked_at=now()-interval '30 minutes'")
        self.assertEqual(self.poll(listing, archive(self.a))[1], 2)
        self.assertEqual(self.one('SELECT processing_mode FROM pipeline.outbox'), 'REALTIME')

    def test_five_real_failures_still_stop(self):
        rows = [filing(self.day, n) for n in range(6)]
        with self.assertRaisesRegex(documents.StopDownload, 'five consecutive'):
            self.poll(response(page(1, 1, *rows)), *[requests.Timeout()] * 15)
        self.assertEqual(self.one("SELECT count(*) FROM disclosure.documents WHERE status='retry'"), 5)

    def test_smaller_daily_list_keeps_receipts_and_checkpoint(self):
        self.poll(response(page(1, 1, self.a, self.b)), limit=0)
        tomorrow = self.day + timedelta(days=1)
        session = Mock()
        session.get.side_effect = [response(page(1, 1, self.a)), archive(self.b), archive(self.a),
                                   response({'status': '013'})]
        with self.connect() as db, patch.object(daily, 'START', self.day):
            meter = Metered(db, session)
            daily.refresh_list(db, meter, tomorrow, 'test')
            self.assertEqual(self.one('SELECT total_count FROM disclosure.crawl_progress'), 2)
            documents.run(db, meter, tomorrow, 10, 'test')
            save_day(db, self.day, [])
            daily.refresh_list(db, meter, tomorrow + timedelta(days=1), 'test')
        self.assertEqual(session.get.call_count, 4)
        self.assertEqual(self.one('SELECT count(*) FROM disclosure.crawl_progress'), 2)
        self.assertEqual(self.one("SELECT count(*) FROM pipeline.outbox WHERE processing_mode='REALTIME'"), 2)

    def test_extra_receipt_cannot_mask_missing_listed_id(self):
        self.poll(response(page(1, 1, self.a)), limit=0)
        with patch('disclosure.__main__.save_filings'):
            with self.assertRaisesRegex(RuntimeError, 'DB 건수 불일치'):
                save_day(self.db, self.day, [self.b])
        self.assertEqual(self.one('SELECT count(*) FROM disclosure.crawl_progress'), 0)

    def test_full_batch_starts_with_listed_new_then_oldest_retry(self):
        self.poll(response(page(1, 1, self.a, self.b)),
                  response(b'<status>014</status>'), response(b'<status>013</status>'))
        self.db.execute("""UPDATE disclosure.documents SET checked_at=now()-interval '1 minute'
                           WHERE filing_id=%s""", (self.a['rcept_no'],))
        c, d, e = (filing(self.day, n) for n in (3, 4, 5))
        e['corp_cls'] = 'E'
        self.poll(response(page(1, 1, c, d, e)), archive(d), archive(self.a), limit=2)
        self.poll(response(page(1, 1, c, d, e)), archive(c), archive(self.b), limit=2)
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 4)

    def test_unavailable_expires_after_next_day_but_network_retries_continue(self):
        c = filing(self.day, 3)
        self.poll(response(page(1, 1, self.a, self.b, c)), *[requests.Timeout()] * 3,
                  response(b'<status>013</status>'), response(b'<status>014</status>'))
        self.db.execute("""UPDATE disclosure.documents SET error_code='not_ready_wait',
            checked_at=now()-interval '31 minutes' WHERE filing_id=%s""", (self.a['rcept_no'],))
        later = self.day + timedelta(days=2)
        new = filing(later, 1)
        listing = response(page(1, 1, new))
        self.assertEqual(self.poll(listing, archive(new), archive(c), day=later)[1], 3)
        self.assertEqual(self.poll(listing, day=later)[1], 1)
        self.assertEqual(self.one("SELECT count(*) FROM disclosure.documents WHERE status='retry'"), 2)
        session = Mock()
        session.get.side_effect = [archive(self.b), response(b'<status>014</status>')]
        counts = documents.run(self.db, Metered(self.db, session), later, 10, 'test')
        self.assertEqual((counts['saved'], counts['missing']), (1, 1))
        self.assertEqual(self.one("SELECT count(*) FROM pipeline.outbox WHERE processing_mode='REALTIME'"), 3)

    def test_next_day_unavailable_retry_preserves_realtime(self):
        listing = response(page(1, 1, self.a))
        for _ in range(2):
            self.poll(listing, response(b'<status>014</status>'))
        self.db.execute("UPDATE disclosure.documents SET checked_at=now()-interval '31 minutes'")
        self.poll(response({'status': '013'}), archive(self.a), day=self.day + timedelta(days=1))
        self.assertEqual(self.one('SELECT processing_mode FROM pipeline.outbox'), 'REALTIME')
