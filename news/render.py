"""Render a few empty public articles, after the ordinary HTTP queue has run."""
import asyncio
import os
from pathlib import Path
from urllib.parse import urlsplit

from news.bodies import AGENT, FEEDS


OUTLET = "조선일보"
ORIGIN = "https://" + FEEDS[OUTLET][0]
MAX_PAGES = 5


async def render_batch(site, pages):
    """Return rendered HTML, never Crawl4AI's markdown. Keep successful pages on timeout."""
    if not pages or site.stopped or site.origin != ORIGIN or not site.rules:
        return {}
    # Keep the heavy optional dependency off the normal collection path.
    os.environ.setdefault("CRAWL4_AI_BASE_DIRECTORY", str(Path(__file__).resolve().parents[1] / "data"))
    os.environ.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")
    os.environ.setdefault("CRAWL4AI_CHROMIUM_SANDBOX", "true")
    rendered = {}
    try:
        from crawl4ai import AsyncWebCrawler, BrowserConfig, CacheMode, CrawlerRunConfig

        config = BrowserConfig(channel="chrome", chrome_channel="chrome", headless=True,
                               user_agent=AGENT, ignore_https_errors=False,
                               accept_downloads=False, verbose=False)
        run = CrawlerRunConfig(cache_mode=CacheMode.DISABLED, prefetch=True,
                               wait_until="domcontentloaded", page_timeout=15000,
                               delay_before_return_html=1, verbose=False)
        scripts = {}
        lock = asyncio.Lock()

        async def intercept(page, context, **kwargs):
            # Chrome has no direct network access. Replay the exact document we
            # already verified and load only the publisher's own page scripts.
            await context.set_offline(True)

            async def serve(route):
                req = route.request
                if site.stopped or req.method != "GET" or not req.url.startswith(ORIGIN + "/"):
                    return await route.abort()
                if req.resource_type == "document" and req.frame == page.main_frame and req.url == current:
                    return await route.fulfill(body=pages[current], content_type="text/html; charset=utf-8")
                if req.resource_type != "script" or not urlsplit(req.url).path.startswith("/pf/"):
                    return await route.abort()
                async with lock:
                    if req.url not in scripts:
                        if len(scripts) >= 8 or site.stopped:
                            return await route.abort()
                        scripts[req.url] = None
                        try:
                            # Same robots rules, per-site delay and 403/429 handling as requests.
                            scripts[req.url] = await asyncio.to_thread(site.get, req.url)
                        except (OSError, ValueError):
                            return await route.abort()
                    script = scripts[req.url]
                if not script:
                    return await route.abort()
                return await route.fulfill(body=script, content_type="application/javascript")

            await page.route("**/*", serve)
            return page

        async with asyncio.timeout(45), AsyncWebCrawler(config=config) as crawler:
            crawler.crawler_strategy.set_hook("on_page_context_created", intercept)
            for current in list(pages)[:MAX_PAGES]:
                if site.stopped:
                    break
                if not current.startswith(ORIGIN + "/") or not site.rules.can_fetch(current, AGENT):
                    continue
                result = await crawler.arun(url=current, config=run)
                if result.success and result.status_code == 200 and result.html and not site.stopped:
                    rendered[current] = result.html.encode("utf-8")
    except Exception as exc:
        # Optional renderer failures must not discard unrelated articles or queue state.
        print(OUTLET, "Crawl4AI unavailable", type(exc).__name__, str(exc)[:160], flush=True)
    return rendered
