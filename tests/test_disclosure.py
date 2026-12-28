import unittest
from datetime import date
from unittest.mock import Mock, patch

import requests

from disclosure import __main__ as dart


class DisclosureTests(unittest.TestCase):
    day = date(2026, 1, 2)

    def test_leap_year(self):
        self.assertEqual(dart.year_before(date(2024, 2, 29)), date(2023, 2, 28))

    @patch.object(dart, "fetch")
    def test_no_data(self, fetch):
        fetch.return_value = {"status": "013"}
        self.assertEqual(dart.collect_day(None, "", self.day), [])

    @patch.object(dart, "PAGE_SIZE", 1)
    @patch.object(dart, "fetch")
    def test_pages(self, fetch):
        def page(n, number):
            return dict(status="000", page_no=n, total_count=2, total_page=2,
                        list=[dict(rcept_no=number, rcept_dt="20260102")])
        fetch.side_effect = [page(1, "a"), page(2, "b")]
        self.assertEqual(len(dart.collect_day(None, "", self.day)), 2)
        for bad in (page(2, "a"), {"status": "013"}, page(2, "b") | {"list": []}):
            fetch.side_effect = [page(1, "a"), bad]
            with self.assertRaises(RuntimeError):
                dart.collect_day(None, "", self.day)

    @patch.object(dart.time, "sleep")
    def test_limit_is_not_empty_day(self, sleep):
        session = Mock()
        session.get.return_value.status_code = 200
        session.get.return_value.json.return_value = {"status": "020"}
        with self.assertRaisesRegex(RuntimeError, "020"):
            dart.collect_day(session, "", self.day)
        self.assertEqual(session.get.call_count, 1)

    @patch.object(dart.time, "sleep")
    def test_connection_error(self, sleep):
        session = Mock()
        session.get.side_effect = requests.Timeout("secret")
        with self.assertRaises(RuntimeError) as error:
            dart.collect_day(session, "secret", self.day)
        self.assertNotIn("secret", str(error.exception))
        self.assertEqual(session.get.call_count, 4)
