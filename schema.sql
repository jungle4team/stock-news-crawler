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
ALTER TABLE news.publisher_queue
    ADD COLUMN IF NOT EXISTS published_at_source text,
    ADD COLUMN IF NOT EXISTS published_at_precision text;
ALTER TABLE news.news_articles
    ADD COLUMN IF NOT EXISTS published_at_source text,
    ADD COLUMN IF NOT EXISTS published_at_precision text;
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

-- Existing articles keep unknown provenance. New listing defaults match history.sql.
ALTER TABLE news.news_articles ADD COLUMN IF NOT EXISTS collection_mode text;
ALTER TABLE news.news_articles ALTER COLUMN collection_mode SET DEFAULT 'REALTIME';

CREATE SCHEMA IF NOT EXISTS pipeline;
CREATE TABLE IF NOT EXISTS pipeline.snapshots (
    source text NOT NULL CHECK (source IN ('PUBLISHER','NAVER','DART')),
    document_id text NOT NULL,
    document_version integer NOT NULL CHECK (document_version > 0),
    document_type text NOT NULL CHECK (document_type IN ('NEWS','DISCLOSURE')),
    collection_mode text CHECK (collection_mode IN ('REALTIME','BACKFILL')),
    input jsonb NOT NULL,
    PRIMARY KEY (source, document_id, document_version)
);
-- A migration is not an observation. Leave pre-existing rows undated.
ALTER TABLE pipeline.snapshots
    ADD COLUMN IF NOT EXISTS collected_at timestamptz,
    ADD COLUMN IF NOT EXISTS snapshot_created_at timestamptz,
    ADD COLUMN IF NOT EXISTS published_at_source text,
    ADD COLUMN IF NOT EXISTS published_at_precision text
        CHECK (published_at_precision IN ('DAY','MINUTE','SECOND','ESTIMATED'));
ALTER TABLE pipeline.snapshots ALTER COLUMN snapshot_created_at SET DEFAULT clock_timestamp();

-- Keep the six-column v1 interface independent of collection metadata.
CREATE OR REPLACE VIEW pipeline.document_versions AS
SELECT source, document_id, document_version, document_type, collection_mode, input
FROM pipeline.snapshots
-- Keep the view non-updatable while allowing indexed lookup by all three keys.
UNION ALL
SELECT source, document_id, document_version, document_type, collection_mode, input
FROM pipeline.snapshots WHERE false;

CREATE TABLE IF NOT EXISTS pipeline.outbox (
    event_id uuid PRIMARY KEY,
    source text NOT NULL,
    document_id text NOT NULL,
    document_version integer NOT NULL,
    document_type text NOT NULL,
    event_type text NOT NULL CHECK (event_type='documents.collected'),
    collection_mode text CHECK (collection_mode IN ('REALTIME','BACKFILL')),
    processing_mode text NOT NULL CHECK (processing_mode IN ('REALTIME','BACKFILL')),
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL,
    published_at timestamptz,
    FOREIGN KEY (source,document_id,document_version) REFERENCES pipeline.snapshots,
    UNIQUE (source,document_id,document_version,event_type)
);
CREATE INDEX IF NOT EXISTS outbox_pending ON pipeline.outbox(created_at,event_id)
    WHERE published_at IS NULL;
CREATE INDEX IF NOT EXISTS outbox_pending_by_mode
    ON pipeline.outbox(processing_mode,created_at,event_id) WHERE published_at IS NULL;

CREATE OR REPLACE FUNCTION pipeline.utc(t timestamptz) RETURNS text
LANGUAGE sql STABLE STRICT AS $$
    SELECT rtrim(rtrim(to_char(t AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US'),'0'),'.') || 'Z'
$$;

CREATE OR REPLACE FUNCTION pipeline.enqueue(v pipeline.snapshots, route text)
RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE
    eid uuid := gen_random_uuid();
    ts timestamptz := clock_timestamp();
BEGIN
    INSERT INTO pipeline.outbox
        (event_id,source,document_id,document_version,document_type,event_type,
         collection_mode,processing_mode,created_at,payload)
    VALUES (eid,v.source,v.document_id,v.document_version,v.document_type,'documents.collected',
        v.collection_mode,route,ts,jsonb_build_object(
            'schema_version',1,'event_id',eid,'event_type','documents.collected',
            'occurred_at',pipeline.utc(ts),'collection_mode',v.collection_mode,
            'processing_mode',route,'raw_ref',jsonb_build_object(
                'source',v.source,'document_id',v.document_id,
                'document_version',v.document_version,'document_type',v.document_type)))
    ON CONFLICT (source,document_id,document_version,event_type) DO NOTHING;
    RETURN FOUND;
END $$;

-- Live writers hold the source row lock. A NULL route seeds a legacy snapshot
-- without authorizing a job. Only reconciliation may enqueue that snapshot.
CREATE OR REPLACE FUNCTION pipeline.capture(
    src text, doc text, mode text, body jsonb, route text,
    acquired timestamptz, time_source text, time_precision text)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    v pipeline.snapshots;
BEGIN
    SELECT * INTO v FROM pipeline.snapshots
    WHERE source=src AND document_id=doc ORDER BY document_version DESC LIMIT 1;
    IF FOUND AND (route IS NULL OR v.input=body) THEN RETURN; END IF;
    INSERT INTO pipeline.snapshots
        (source,document_id,document_version,document_type,collection_mode,input,
         collected_at,published_at_source,published_at_precision)
    VALUES (
        src, doc, coalesce(v.document_version,0)+1,
        CASE WHEN src='DART' THEN 'DISCLOSURE' ELSE 'NEWS' END, mode, body,
        acquired, time_source, time_precision)
    ON CONFLICT DO NOTHING RETURNING * INTO v;
    IF NOT FOUND THEN
        -- A concurrent initial import can only seed the same legacy v1.
        IF route IS NULL THEN RETURN; END IF;
        RAISE EXCEPTION 'unexpected concurrent snapshot' USING ERRCODE='40001';
    END IF;
    IF route IS NOT NULL THEN PERFORM pipeline.enqueue(v,route); END IF;
END $$;

-- Keep the original entry point for callers without acquisition evidence.
CREATE OR REPLACE FUNCTION pipeline.capture(src text, doc text, mode text, body jsonb, route text)
RETURNS void LANGUAGE sql AS $$
    SELECT pipeline.capture(src, doc, mode, body, route, NULL, NULL, NULL)
$$;

CREATE OR REPLACE FUNCTION pipeline.news_input(a news.news_articles)
RETURNS jsonb LANGUAGE sql STABLE AS $$
    SELECT jsonb_build_object('title',a.title,'publisher',a.publisher,'url',a.url,
        'published_at',pipeline.utc(a.published_at),'content',a.content)
    WHERE a.content ~ '[^[:space:]]' AND a.source IN ('PUBLISHER','NAVER')
        AND a.title<>'' AND a.publisher<>'' AND a.url<>''
$$;

CREATE OR REPLACE FUNCTION pipeline.article_saved() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    body jsonb;
    route text := 'REALTIME';
    acquired timestamptz := NEW.content_fetched_at;
BEGIN
    IF TG_OP='UPDATE' THEN
        body := pipeline.news_input(OLD);
        IF body IS NOT NULL THEN
            PERFORM pipeline.capture(OLD.source,OLD.id::text,OLD.collection_mode,body,NULL,
                                     NULL,OLD.published_at_source,OLD.published_at_precision);
        END IF;
        -- An edit without a fresh fetch must not inherit the previous version's time.
        IF NEW.content_fetched_at IS NOT DISTINCT FROM OLD.content_fetched_at THEN
            acquired := NULL;
        END IF;
        route := coalesce(nullif(current_setting('pipeline.processing_mode',true),''),'REALTIME');
    ELSIF NEW.collection_mode='BACKFILL' THEN
        route := 'BACKFILL';
    END IF;
    body := pipeline.news_input(NEW);
    IF body IS NOT NULL THEN
        PERFORM pipeline.capture(NEW.source,NEW.id::text,NEW.collection_mode,body,route,
                                 acquired,NEW.published_at_source,NEW.published_at_precision);
    END IF;
    RETURN NULL;
END $$;
DROP TRIGGER IF EXISTS article_saved ON news.news_articles;
CREATE TRIGGER article_saved AFTER INSERT OR UPDATE OF title,publisher,url,published_at,content
ON news.news_articles FOR EACH ROW EXECUTE FUNCTION pipeline.article_saved();
