-- Aggregates only. Can also be used while writers are running.
BEGIN READ ONLY;
SET LOCAL TIME ZONE 'Asia/Seoul';
SET LOCAL statement_timeout='30s';
SELECT now() AS checked_at, max(crawled_at) AS last_news,
       count(*) FILTER (WHERE crawled_at>=now()-interval '1 hour') AS news_last_hour
FROM news.news_articles;
SELECT count(*) AS live_waiting FROM news.publisher_queue
WHERE article_id IS NULL AND next_try IS NOT NULL;
SELECT r.id, r.finished_at, count(*) FILTER (WHERE q.status='pending') AS history_waiting
FROM news.history_runs r LEFT JOIN news.history_queue q ON q.run_id=r.id
GROUP BY r.id ORDER BY r.id DESC LIMIT 5;
SELECT max(checked_at) FILTER (WHERE status='saved') AS last_zip,
       count(*) FILTER (WHERE status='retry') AS retries FROM disclosure.documents;
SELECT day,calls,historical,blocked FROM disclosure.api_usage ORDER BY day DESC LIMIT 2;
SELECT indicator_code, max(reference_date) AS latest_reference,
       max(collected_at) AS latest_collection FROM macro.economic_indicators
GROUP BY 1 ORDER BY 1;
SELECT source,processing_mode,count(*) AS pending,min(created_at) AS oldest_pending
FROM pipeline.outbox WHERE published_at IS NULL GROUP BY 1,2 ORDER BY 1,2;
COMMIT;
