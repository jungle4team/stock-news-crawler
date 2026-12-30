CREATE TABLE IF NOT EXISTS disclosure.documents (
    source text NOT NULL,
    filing_id text NOT NULL,
    status text NOT NULL CHECK (status IN ('saved','missing','retry')),
    file_path text,
    size_bytes bigint,
    sha256 text,
    error_code text,
    checked_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source, filing_id),
    FOREIGN KEY (source, filing_id) REFERENCES disclosure.filings,
    CHECK (status <> 'saved' OR (file_path IS NOT NULL AND size_bytes IS NOT NULL AND sha256 IS NOT NULL))
);

-- Record daily selection before the download limit, retries or a restart.
-- Existing listings without an explicit request use the historical path.
ALTER TABLE disclosure.filings ADD COLUMN IF NOT EXISTS archive_request_mode text
    CHECK (archive_request_mode IN ('REALTIME','BACKFILL'));

ALTER TABLE disclosure.documents ADD COLUMN IF NOT EXISTS collection_mode text;

-- Candidates still need on-disk verification before capture.
CREATE OR REPLACE VIEW disclosure.archive_candidates AS
SELECT d.filing_id, d.collection_mode, jsonb_build_object(
    'report_name',f.report_name,'corp_name',f.corp_name,'corp_code',f.corp_code,
    'stock_code',f.stock_code,'receipt_date',to_char(f.receipt_date,'YYYY-MM-DD'),
    'published_at',pipeline.utc(f.published_at),
    'archive',jsonb_build_object('relative_path',substr(d.file_path,length('data/dart/')+1),
        'size_bytes',d.size_bytes,'sha256',d.sha256)) AS input,
    CASE WHEN f.published_at IS NOT NULL THEN f.published_at_source END AS published_at_source,
    CASE WHEN f.published_at IS NOT NULL THEN f.published_at_precision END AS published_at_precision
FROM disclosure.documents d JOIN disclosure.filings f USING(source,filing_id)
WHERE d.source='DART' AND d.status='saved' AND d.file_path LIKE 'data/dart/%';
