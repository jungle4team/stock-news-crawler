CREATE SCHEMA IF NOT EXISTS disclosure;

CREATE TABLE IF NOT EXISTS disclosure.filings (
    source text NOT NULL,
    filing_id text NOT NULL,
    corp_code text NOT NULL,
    corp_name text NOT NULL,
    stock_code text,
    market text NOT NULL,
    report_name text NOT NULL,
    filer_name text,
    receipt_date date NOT NULL,
    published_at timestamptz,
    first_seen_at timestamptz NOT NULL DEFAULT now(),
    remarks text,
    source_url text NOT NULL,
    raw_data jsonb NOT NULL,
    PRIMARY KEY (source, filing_id)
);
-- DART listing dates alone do not establish a publication time.
ALTER TABLE disclosure.filings
    ADD COLUMN IF NOT EXISTS published_at_source text,
    ADD COLUMN IF NOT EXISTS published_at_precision text;
CREATE INDEX IF NOT EXISTS filings_date ON disclosure.filings (source, receipt_date);
CREATE INDEX IF NOT EXISTS filings_company ON disclosure.filings (corp_code, receipt_date);

CREATE TABLE IF NOT EXISTS disclosure.crawl_progress (
    source text NOT NULL,
    receipt_date date NOT NULL,
    total_count integer NOT NULL CHECK (total_count >= 0),
    completed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source, receipt_date)
);

-- A partial intraday pass never writes crawl_progress.
ALTER TABLE disclosure.filings ADD COLUMN IF NOT EXISTS archive_request_mode text
    CHECK (archive_request_mode IN ('REALTIME','BACKFILL'));
CREATE TABLE IF NOT EXISTS disclosure.api_usage (
    day date PRIMARY KEY,
    calls integer NOT NULL,
    historical integer NOT NULL,
    blocked boolean NOT NULL DEFAULT false
);
-- Persist the turn across one-shot polls when only one ZIP fits.
ALTER TABLE disclosure.api_usage ADD COLUMN IF NOT EXISTS last_live_retry boolean;
