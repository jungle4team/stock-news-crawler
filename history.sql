-- Keep existing source/ID fields and distinguish newly collected rows.
ALTER TABLE news.news_articles ADD COLUMN IF NOT EXISTS collection_mode text;
ALTER TABLE news.news_articles ALTER COLUMN collection_mode SET DEFAULT 'REALTIME';

CREATE TABLE IF NOT EXISTS news.history_runs (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    starts_at timestamptz NOT NULL,
    ends_at timestamptz NOT NULL,
    finished_at timestamptz,
    CHECK (starts_at < ends_at)
);
CREATE TABLE IF NOT EXISTS news.crawl_progress (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id bigint NOT NULL REFERENCES news.history_runs,
    publisher text NOT NULL,
    kind text NOT NULL,
    pattern text NOT NULL,
    day date NOT NULL,
    page integer NOT NULL DEFAULT 1,
    last_url text,
    oldest timestamptz,
    status text NOT NULL DEFAULT 'pending',
    attempts integer NOT NULL DEFAULT 0,
    next_try timestamptz DEFAULT now(),
    error text,
    UNIQUE(run_id,publisher,kind,pattern,day)
);
CREATE TABLE IF NOT EXISTS news.history_queue (
    run_id bigint NOT NULL REFERENCES news.history_runs,
    publisher text NOT NULL,
    url text NOT NULL,
    title text,
    stamp timestamptz,
    hint text,
    status text NOT NULL DEFAULT 'pending',
    attempts integer NOT NULL DEFAULT 0,
    next_try timestamptz DEFAULT now(),
    error text,
    PRIMARY KEY(run_id,url)
);
ALTER TABLE news.history_queue
    ADD COLUMN IF NOT EXISTS published_at_source text,
    ADD COLUMN IF NOT EXISTS published_at_precision text;
CREATE INDEX IF NOT EXISTS history_pending ON news.history_queue(run_id,publisher,next_try)
    WHERE status='pending';
CREATE INDEX IF NOT EXISTS crawl_pending ON news.crawl_progress(run_id,publisher,next_try)
    WHERE status='pending';
CREATE OR REPLACE VIEW news.history_status AS
WITH scans AS (
 SELECT run_id,publisher,count(*) FILTER(WHERE status='pending') AS lists_left,
 count(*) FILTER(WHERE status IN ('limited','failed','repeat','empty')) AS limited_lists,
 min(oldest) AS oldest_listing FROM news.crawl_progress GROUP BY 1,2
), items AS (
 SELECT run_id,publisher,count(*) FILTER(WHERE status='saved') AS saved,
 min(stamp) FILTER(WHERE status='saved') AS first_saved,
 max(stamp) FILTER(WHERE status='saved') AS last_saved,
 count(*) FILTER(WHERE status='pending') AS waiting,
 count(*) FILTER(WHERE status='existing') AS existing,
 count(*) FILTER(WHERE status IN ('failed','unverified','blocked')) AS failures
 FROM news.history_queue GROUP BY 1,2
)
SELECT scans.*,coalesce(saved,0) saved,first_saved,last_saved,
 coalesce(waiting,0) waiting,coalesce(existing,0) existing,coalesce(failures,0) failures
 FROM scans LEFT JOIN items USING(run_id,publisher);

-- No synthetic discovery or completion timestamps for legacy rows.
ALTER TABLE news.history_queue ADD COLUMN IF NOT EXISTS first_seen_at timestamptz;
ALTER TABLE news.history_queue ALTER COLUMN first_seen_at SET DEFAULT clock_timestamp();
ALTER TABLE news.history_queue ADD COLUMN IF NOT EXISTS processed_at timestamptz;
