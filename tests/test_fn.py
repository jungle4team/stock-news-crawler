import unittest
from datetime import date
from unittest.mock import Mock

import requests

from news import failures, lifetag, history


class FnTests(unittest.TestCase):
    def test_match(self):
        html = '<a href="/post/42"><span class="cate">실버</span><h3>제목  예시</h3><time>2026.12.29</time></a>'
        self.assertEqual(list(lifetag.entries(html.encode())), [(date(2026,12,29), "제목 예시", "/post/42")])
        for invalid in [html.replace("실버","경제"), html.replace("/post/", "/news/"), html.replace("12.29","13.01")]:
            self.assertFalse(list(lifetag.entries(invalid.encode())))
        self.assertFalse(lifetag.matches(None, "제목", date.today(), "증권"))
        self.assertFalse(lifetag.matches(None, None, date.today(), None))

    def test_skip_before_request(self):
        db, site = Mock(), Mock()
        db.execute.return_value.fetchone.side_effect = [None, (True,)]
        history.article(db,site,lifetag.FN,1,None,None,("url","title",date.today(),None))
        site.get.assert_not_called()
        self.assertIn("excluded", db.execute.call_args.args[0])

    def test_causes(self):
        self.assertEqual(failures.code(requests.Timeout()), "timeout")
        self.assertEqual(failures.code(PermissionError("robots_denied")), "robots_denied")
        self.assertEqual(failures.code(ValueError("HTTP 404")), "HTTP 404")
        self.assertNotIn("private", failures.label("private", "failed"))
        self.assertIn("미기록", failures.label(None, "blocked"))


    def test_retry_limits(self):
        db = Mock()
        old = "https://www.fnnews.com/news/202501010904111357"
        for url, reason, retries in [(old, "HTTP 404", 0), (None, "HTTP 404", 2),
                                     (old, "HTTP 500", 2), ("unknown", "HTTP 404", 1)]:
            history.retry(db, "history_queue", "url=%s", (url,), ValueError(reason), False, fn_url=url)
            self.assertEqual(db.execute.call_args.args[1][0], retries)
