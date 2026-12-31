"""KST request limits shared by listing, ZIP, retry and manual commands."""
import os
from datetime import datetime
from zoneinfo import ZoneInfo

KST = ZoneInfo("Asia/Seoul")


class Exhausted(RuntimeError):
    pass


class Metered:
    def __init__(self, db, session, *, live=False):
        self.db = db
        self.session = session
        self.live = live
        self.limit = int(os.getenv("DART_DAILY_CALLS", "18000"))
        self.reserve = int(os.getenv("DART_LIVE_RESERVE", "10000"))
        if not 0 <= self.reserve < self.limit:
            raise ValueError("expected 0 <= DART_LIVE_RESERVE < DART_DAILY_CALLS")
        self.calls = 0

    def get(self, url, **kwargs):
        # Autocommit before HTTP. A crash may spend one extra slot, never refund a call.
        day = datetime.now(KST).date()
        used = self.db.execute("""
            INSERT INTO disclosure.api_usage AS u(day, calls, historical)
            VALUES (%s, 1, %s)
            ON CONFLICT (day) DO UPDATE SET calls=u.calls+1,
                historical=u.historical+excluded.historical
            WHERE NOT u.blocked AND u.calls < %s
                AND (excluded.historical=0 OR u.historical < %s)
            RETURNING calls
        """, (day, int(not self.live), self.limit, self.limit - self.reserve)).fetchone()
        if not used:
            raise Exhausted("DART daily request budget exhausted")
        self.request_day = day
        self.calls += 1
        return self.session.get(url, allow_redirects=False, **kwargs)

    def block(self):
        self.db.execute("UPDATE disclosure.api_usage SET blocked=true WHERE day=%s",
                        (self.request_day,))
