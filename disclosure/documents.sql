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
