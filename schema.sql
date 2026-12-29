CREATE SCHEMA IF NOT EXISTS news;

CREATE TABLE IF NOT EXISTS news.news_articles (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source text NOT NULL,
    external_id text NOT NULL,
    title text NOT NULL,
    publisher text NOT NULL,
    url text NOT NULL,
    summary text,
    published_at timestamptz NOT NULL,
    crawled_at timestamptz NOT NULL DEFAULT now(),
    raw_data jsonb NOT NULL,
    UNIQUE (source, external_id)
);
CREATE INDEX IF NOT EXISTS news_published ON news.news_articles (published_at DESC);

-- Store source evidence independently of any classifier or future public.stocks IDs.
CREATE TABLE IF NOT EXISTS news.news_article_stocks (
    article_id bigint NOT NULL REFERENCES news.news_articles(id),
    market text NOT NULL,
    symbol varchar(6) NOT NULL,
    mapping_source text NOT NULL,
    mapping_status text NOT NULL DEFAULT 'candidate' CHECK (mapping_status = 'candidate'),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (article_id, market, symbol, mapping_source)
);
CREATE INDEX IF NOT EXISTS news_by_symbol ON news.news_article_stocks(symbol, market);
COMMENT ON TABLE news.news_article_stocks IS '종목별 뉴스 목록에 노출된 후보. 관련성 확정 또는 학습 정답이 아님.';

CREATE TABLE IF NOT EXISTS news.collection_targets (
    end_at timestamptz NOT NULL,
    start_at timestamptz NOT NULL,
    rank integer NOT NULL,
    market text NOT NULL,
    symbol varchar(6) NOT NULL,
    company text NOT NULL,
    cap_krw_100m bigint NOT NULL,
    master_date date NOT NULL,
    status text NOT NULL DEFAULT 'pending',
    pages integer NOT NULL DEFAULT 0,
    oldest_seen timestamptz,
    PRIMARY KEY(end_at, market, symbol),
    UNIQUE(end_at, rank)
);

-- Also applies to installations created before full-text collection.
ALTER TABLE news.news_articles
    ADD COLUMN IF NOT EXISTS content text,
    ADD COLUMN IF NOT EXISTS content_url text,
    ADD COLUMN IF NOT EXISTS content_fetched_at timestamptz,
    ADD COLUMN IF NOT EXISTS content_checked_at timestamptz,
    ADD COLUMN IF NOT EXISTS content_status text NOT NULL DEFAULT 'pending';
COMMENT ON COLUMN news.news_articles.content IS 'Verified publisher article text, separate from the listing summary';

CREATE TABLE IF NOT EXISTS news.naver_candidates (
    external_id text NOT NULL,
    publisher text NOT NULL,
    title_key text NOT NULL,
    published_at timestamptz NOT NULL,
    market text NOT NULL,
    symbol varchar(6) NOT NULL,
    seen_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (external_id, market, symbol)
);
CREATE INDEX IF NOT EXISTS candidate_match ON news.naver_candidates(publisher,title_key,published_at);

CREATE TABLE IF NOT EXISTS news.publisher_queue (
    url text PRIMARY KEY,
    publisher text NOT NULL,
    title text NOT NULL,
    title_key text NOT NULL,
    published_at timestamptz NOT NULL,
    article_id bigint REFERENCES news.news_articles(id),
    attempts integer NOT NULL DEFAULT 0,
    status text NOT NULL DEFAULT 'pending',
    next_try timestamptz DEFAULT now()
);
CREATE INDEX IF NOT EXISTS publisher_pending ON news.publisher_queue(publisher,next_try)
    WHERE article_id IS NULL;
CREATE INDEX IF NOT EXISTS publisher_match ON news.publisher_queue(publisher,title_key,published_at);
CREATE INDEX IF NOT EXISTS news_original_url ON news.news_articles(content_url);

ALTER TABLE news.news_articles
    ADD COLUMN IF NOT EXISTS original_category text,
    ADD COLUMN IF NOT EXISTS category text,
    ADD COLUMN IF NOT EXISTS category_checked_at timestamptz;
CREATE INDEX IF NOT EXISTS news_category_published
    ON news.news_articles(category, published_at DESC);

-- Prefer the original article ID (and its existing stock links) for shared URLs.
CREATE OR REPLACE VIEW news.articles_with_content AS
SELECT DISTINCT ON (content_url) id, publisher, title, published_at, content_url, content,
       content_fetched_at, source, original_category, category
FROM news.news_articles
WHERE content IS NOT NULL AND content_url IS NOT NULL
ORDER BY content_url, id;

-- Preserve publisher desk evidence between discovery and delayed extraction.
ALTER TABLE news.publisher_queue ADD COLUMN IF NOT EXISTS listing_section text;
-- Leave older rows unknown. A migration timestamp is not a discovery timestamp.
ALTER TABLE news.publisher_queue ADD COLUMN IF NOT EXISTS first_seen_at timestamptz;
ALTER TABLE news.publisher_queue ALTER COLUMN first_seen_at SET DEFAULT clock_timestamp();

ALTER TABLE news.publisher_queue ADD COLUMN IF NOT EXISTS error text;
CREATE TABLE IF NOT EXISTS news.fn_lifetag (
    day date NOT NULL, title text NOT NULL, path text NOT NULL,
    checked_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (day,title)
);
-- Queue outcomes are recorded in the same transaction as the article.
ALTER TABLE news.publisher_queue ADD COLUMN IF NOT EXISTS processed_at timestamptz;
ALTER TABLE news.publisher_queue ADD COLUMN IF NOT EXISTS reused boolean;
