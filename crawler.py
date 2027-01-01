import argparse

from news.database import database
from news.bodies import FEEDS, RETIRED_PUBLISHERS, backfill, retry_urls
from news.direct import collect_direct
from news.watch import SINGLE_FEEDS, watch


def main():
    parser = argparse.ArgumentParser()
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--retry-urls", action="store_true", help="Recheck known publisher links")
    modes.add_argument("--bodies-only", action="store_true", help="Repair existing listings")
    modes.add_argument("--drain", action="store_true", help="Process queued URLs only")
    modes.add_argument("--pending-only", action="store_true", help="Discover publisher articles (default)")
    modes.add_argument("--watch", nargs="+", choices=SINGLE_FEEDS, metavar="PUBLISHER",
                       help="Run continuously, checking selected single feeds every 30–300 seconds")
    parser.add_argument("--no-browser", action="store_true", help="Disable optional Crawl4AI recovery")
    parser.add_argument("--publisher", choices=sorted(FEEDS), help="Repair one publisher")
    args = parser.parse_args()
    if args.publisher and not (args.bodies_only or args.retry_urls):
        parser.error("--publisher requires --bodies-only or --retry-urls")
    with database() as db:
        # One controller, even when all the watch workers are idle.
        if not db.execute("SELECT pg_try_advisory_lock(hashtext('news.realtime.controller'))").fetchone()[0]:
            print("Publisher job already running")
            return
        if not args.watch and not db.execute("SELECT pg_try_advisory_lock(34278,2)").fetchone()[0]:
            print("Publisher job already running")
            return
        if not (args.bodies_only or args.retry_urls):
            db.execute("""UPDATE news.publisher_queue SET status='unsupported',next_try=NULL
                WHERE publisher=ANY(%s) AND article_id IS NULL AND next_try IS NOT NULL""",
                       (RETIRED_PUBLISHERS,))
        if args.watch:
            watch(database, args.watch, browser=not args.no_browser)
        elif args.retry_urls:
            retry_urls(db, args.publisher)
        elif args.bodies_only:
            backfill(db, retry=True, publisher=args.publisher)
        else:
            collect_direct(db, database, drain=args.drain, browser=not args.no_browser)


if __name__ == "__main__":
    main()
