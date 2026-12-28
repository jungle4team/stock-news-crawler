"""Optional continuous collection. One in-flight task per publisher."""
import heapq
import logging
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait

from news.bodies import FEEDS, Publisher
from news.classification.sections import EXTRA_FEEDS, EXTRA_LISTS
from news.direct import process_outlet
from news.sources.dated import DATED

NORMAL = 300
FAST = 30
WORKERS = 16
log = logging.getLogger(__name__)
# A fast check must be a single XML request, never a paginated section scan.
SINGLE_FEEDS = sorted(name for name, paths in FEEDS.items()
                      if len(paths) == 2 and name not in EXTRA_FEEDS
                      and name not in EXTRA_LISTS and name not in DATED)


class ScheduledOutlet(Publisher):
    def __init__(self, name, fast):
        host, *paths = FEEDS[name]
        super().__init__(host)
        self.feed = self.origin + paths[0] if fast else None
        self.validators = {}
        self.refresh_at = 0
        self.interval = FAST if fast else NORMAL

    def load_rules(self):
        self.stopped = False
        self.retry_after = 0
        self.refresh = time.monotonic() >= self.refresh_at
        if self.refresh:
            # Periodic unconditional refresh also catches stale feed validators.
            self.rules = None
            self.validators.clear()
            super().load_rules()
            self.refresh_at = time.monotonic() + NORMAL

    def get(self, url, redirects=2):
        headers = self.validators if self.feed == url else None
        return super().get(url, redirects, validators=headers)

    def next_delay(self, counts):
        if self.stopped:
            self.refresh_at = 0
            return max(1800, self.retry_after)
        if not self.feed or counts is None:
            return NORMAL
        active = counts.get("saved") or counts.get("batch_full")
        self.interval = FAST if active else min(NORMAL, self.interval * 2)
        return self.interval


def watch(connect, fast, *, browser=True):
    sites = {name: ScheduledOutlet(name, name in fast) for name in FEEDS}
    # Prioritize the selected feeds on startup. Reschedule each source from
    # its own completion time rather than waiting for the slowest publisher.
    start = time.monotonic()
    due = [(start - int(name in fast), name) for name in sites]
    heapq.heapify(due)
    running = {}
    try:
        with ThreadPoolExecutor(max_workers=WORKERS) as pool:
            while True:
                while due and due[0][0] <= time.monotonic() and len(running) < WORKERS:
                    _, name = heapq.heappop(due)
                    task = pool.submit(process_outlet, connect, name,
                                       live_site=sites[name], browser=browser)
                    running[task] = name
                timeout = (max(0, due[0][0] - time.monotonic())
                           if due and len(running) < WORKERS else None)
                if not running:
                    time.sleep(timeout)
                    continue
                done, _ = wait(running, timeout=timeout, return_when=FIRST_COMPLETED)
                for task in done:
                    name = running.pop(task)
                    try:
                        counts = task.result()
                    except Exception:
                        log.exception("Collector for %s failed", name)
                        sites[name].refresh_at = 0
                        counts = None
                    delay = sites[name].next_delay(counts)
                    heapq.heappush(due, (time.monotonic() + delay, name))
    finally:
        for site in sites.values():
            site.session.close()
