from datetime import datetime, timedelta
from unittest import TestCase
from unittest.mock import patch, call, ANY

from disclosure import daily


class DailyTests(TestCase):
    def setUp(self):
        for name in ('datetime', 'MARKER', 'database', 'run', 'api_key', 'subprocess'):
            setattr(self, name, self.enterContext(patch.object(daily, name)))
        self.datetime.now.return_value = datetime(2026, 12, 29, 1, 10, tzinfo=daily.KST)
        self.MARKER.exists.return_value = False
        self.refresh = self.enterContext(patch.object(daily, 'refresh_list'))
        self.db = self.database.return_value.__enter__.return_value

    def test_resume_and_no_duplicate(self):
        self.db.execute.return_value.fetchone.return_value = (True,)
        daily.daily()
        self.MARKER.write_text.assert_called_once_with('2026-12-29')
        self.MARKER.exists.return_value = True
        self.MARKER.read_text.return_value = '2026-12-29'
        daily.daily()
        self.run.assert_called_once()
        self.subprocess.run.assert_not_called()

    def test_continues_after_backfill(self):
        daily.daily()
        end = self.datetime.now.return_value.date()
        self.refresh.assert_called_once_with(self.db, ANY, end, self.api_key.return_value)
        self.assertEqual(self.run.call_args.kwargs['start'], daily.START)
        self.assertEqual(self.run.call_args.kwargs['prioritize_from'], daily.END)
        self.assertEqual(self.run.call_args.kwargs['realtime_day'], end - timedelta(days=1))
        self.assertEqual(self.run.call_args.args[2], end)
        self.subprocess.run.assert_not_called()

    def test_quota(self):
        self.run.side_effect = daily.StopDownload('OpenDART 020')
        with self.assertRaises(SystemExit):
            daily.daily()
        self.MARKER.write_text.assert_called_once_with('2026-12-29')
        self.subprocess.run.assert_not_called()


class ListingTests(TestCase):
    def test_resume_gaps_and_zero_day(self):
        from unittest.mock import MagicMock
        db = MagicMock()
        day = daily.START
        db.execute.return_value = [(day,), (day + timedelta(days=2),)]
        with patch.object(daily, 'collect_day', return_value=[]) as collect, patch.object(daily, 'save_day') as save:
            daily.refresh_list(db, None, day + timedelta(days=4), 'key')
            self.assertEqual(collect.call_count, 2)
            self.assertEqual(save.call_args_list, [call(db, day + timedelta(days=i), []) for i in (1, 3)])
