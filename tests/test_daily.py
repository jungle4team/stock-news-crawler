from datetime import datetime
from unittest import TestCase
from unittest.mock import patch, call

from disclosure import daily


class DailyTests(TestCase):
    def setUp(self):
        for name in ('datetime', 'MARKER', 'database', 'run', 'api_key', 'subprocess'):
            setattr(self, name, self.enterContext(patch.object(daily, name)))
        self.datetime.now.return_value = datetime(2026, 12, 29, 1, 10, tzinfo=daily.KST)
        self.MARKER.exists.return_value = False
        self.db = self.database.return_value.__enter__.return_value

    def test_resume_and_no_duplicate(self):
        self.db.execute.return_value.fetchone.return_value = (275865, 1, 3)
        daily.daily()
        self.MARKER.write_text.assert_called_once_with('2026-12-29')
        self.MARKER.exists.return_value = True
        self.MARKER.read_text.return_value = '2026-12-29'
        daily.daily()
        self.run.assert_called_once()
        self.subprocess.run.assert_not_called()

    def test_complete(self):
        self.db.execute.return_value.fetchone.return_value = (275865, 0, 3)
        daily.daily()
        self.assertEqual(self.subprocess.run.call_args_list, [
            call(['launchctl', verb, daily.TARGET], check=True)
            for verb in ('disable', 'bootout')])

    def test_quota(self):
        self.run.side_effect = daily.StopDownload('OpenDART 020')
        daily.daily()
        self.MARKER.write_text.assert_called_once_with('2026-12-29')
        self.subprocess.run.assert_not_called()
