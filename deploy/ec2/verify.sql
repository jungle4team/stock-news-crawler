-- Compare with psql -X -qAt -v ON_ERROR_STOP=1 while all writers are stopped.
-- Sequence values are not protected by a repeatable-read snapshot.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL TIME ZONE 'UTC';
SET LOCAL DateStyle = 'ISO, YMD';
SET LOCAL search_path = pg_catalog;

SELECT 'news.history_runs', count(*) FROM news.history_runs;
SELECT 'run', id, starts_at, ends_at, finished_at FROM news.history_runs ORDER BY id;
SELECT 'news.news_articles', count(*), max(id), sum(id), count(content), max(crawled_at)
FROM news.news_articles;
SELECT 'news.news_article_stocks', count(*) FROM news.news_article_stocks;
SELECT 'news.collection_targets', count(*), sum(pages), max(end_at) FROM news.collection_targets;
SELECT 'news.naver_candidates', count(*), max(seen_at) FROM news.naver_candidates;
SELECT 'news.fn_lifetag', count(*), max(day) FROM news.fn_lifetag;

-- Blank group keys identify grand totals, including for an empty queue.
SELECT 'news.publisher_queue', status, count(*), sum(attempts), min(next_try), max(next_try),
       count(*) FILTER (WHERE article_id IS NULL AND next_try IS NOT NULL)
FROM news.publisher_queue GROUP BY ROLLUP(status) ORDER BY status COLLATE "C" NULLS FIRST;
SELECT 'news.crawl_progress', run_id, status, count(*), max(id), sum(page),
       sum(attempts), min(next_try), max(next_try), max(day)
FROM news.crawl_progress GROUP BY GROUPING SETS ((), (run_id, status))
ORDER BY run_id NULLS FIRST, status COLLATE "C";
SELECT 'news.history_queue', run_id, status, count(*), sum(attempts), min(next_try),
       max(next_try), max(processed_at)
FROM news.history_queue GROUP BY GROUPING SETS ((), (run_id, status))
ORDER BY run_id NULLS FIRST, status COLLATE "C";

-- Include is_called to distinguish an unused identity from a consumed first ID.
SELECT format('SELECT %L, last_value, is_called FROM %s',
              tbl || '.id', pg_get_serial_sequence(tbl, 'id'))
FROM (VALUES ('news.news_articles'), ('news.history_runs'), ('news.crawl_progress')) AS ids(tbl)
ORDER BY tbl COLLATE "C"
\gexec

SELECT 'disclosure.filings', count(*), min(receipt_date), max(receipt_date) FROM disclosure.filings;
SELECT 'disclosure.crawl_progress', count(*), sum(total_count), min(receipt_date),
       max(receipt_date), max(completed_at) FROM disclosure.crawl_progress;
SELECT 'disclosure.documents', status, count(*), coalesce(sum(size_bytes), 0), max(checked_at)
FROM disclosure.documents GROUP BY ROLLUP(status) ORDER BY status COLLATE "C" NULLS FIRST;
SELECT 'macro.economic_indicators', indicator_code, count(*), min(reference_date),
       max(reference_date), max(collected_at)
FROM macro.economic_indicators GROUP BY ROLLUP(indicator_code)
ORDER BY indicator_code COLLATE "C" NULLS FIRST;
SELECT 'macro.indicator_revisions', count(*), max(superseded_at) FROM macro.indicator_revisions;

-- An upgrade may add these relations. Empty tables must emit the same zero rows as absent ones.
SELECT to_regclass('disclosure.api_usage') IS NOT NULL AS has_usage,
       to_regclass('pipeline.snapshots') IS NOT NULL AS has_snapshots,
       to_regclass('pipeline.outbox') IS NOT NULL AS has_outbox
\gset
\if :has_usage
SELECT 'disclosure.api_usage', day, calls, historical, blocked, to_jsonb(a)->>'last_live_retry'
FROM disclosure.api_usage a ORDER BY day;
\endif
\if :has_snapshots
SELECT 'pipeline.snapshots', source, count(*), sum(document_version), max(document_version)
FROM pipeline.snapshots GROUP BY source ORDER BY source COLLATE "C";
\endif
\if :has_outbox
SELECT 'pipeline.outbox', source, processing_mode, count(*), count(published_at),
       min(created_at) FILTER (WHERE published_at IS NULL), max(published_at)
FROM pipeline.outbox GROUP BY source, processing_mode
ORDER BY source COLLATE "C", processing_mode COLLATE "C";
\endif
COMMIT;
