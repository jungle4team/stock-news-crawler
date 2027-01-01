CREATE SCHEMA IF NOT EXISTS macro;

CREATE TABLE IF NOT EXISTS macro.economic_indicators (
    indicator_code text NOT NULL,
    reference_date date NOT NULL,
    frequency text NOT NULL CHECK (frequency IN ('D', 'M')),
    unit text NOT NULL,
    actual_value numeric,
    upper_value numeric,
    effective_from date,
    source text NOT NULL,
    source_url text NOT NULL,
    report_date date,
    status text NOT NULL CHECK (status IN ('observed','in_effect','unavailable')),
    collected_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    released_at timestamptz,
    PRIMARY KEY (indicator_code, reference_date),
    CHECK (frequency <> 'M' OR extract(day FROM reference_date) = 1),
    CHECK ((status = 'unavailable') = (actual_value IS NULL)),
    CHECK ((status = 'in_effect') = (effective_from IS NOT NULL)),
    CHECK (effective_from <= reference_date),
    CHECK (upper_value IS NULL OR upper_value >= actual_value),
    CHECK ((indicator_code = 'US_POLICY_RATE') = (upper_value IS NOT NULL))
);
-- Leave the source zone unknown on legacy rows until the series is rechecked.
ALTER TABLE macro.economic_indicators
    ADD COLUMN IF NOT EXISTS released_at timestamptz,
    ADD COLUMN IF NOT EXISTS source_timezone text,
    ALTER COLUMN collected_at SET DEFAULT statement_timestamp();
COMMENT ON COLUMN macro.economic_indicators.source_timezone IS
    'IANA zone for the source calendar. Does not imply a publication time.';
COMMENT ON COLUMN macro.economic_indicators.collected_at IS
    'First DB receipt of this value. Replays and metadata enrichment keep it.';
COMMENT ON COLUMN macro.economic_indicators.released_at IS
    'Official publication time for the period or effective policy decision. NULL if unverified or unavailable. Does not date later revisions.';
COMMENT ON COLUMN macro.economic_indicators.reference_date IS
    'Observation day or month start, not the release date.';
COMMENT ON COLUMN macro.economic_indicators.actual_value IS
    'US_POLICY_RATE uses the lower bound here and the upper bound in upper_value.';
COMMENT ON COLUMN macro.economic_indicators.report_date IS
    'Date of the source report when available, not necessarily first publication.';

-- Keep the older snapshot only if a later import actually changes an observation.
CREATE TABLE IF NOT EXISTS macro.indicator_revisions (
    indicator_code text NOT NULL,
    reference_date date NOT NULL,
    superseded_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    prior_row jsonb NOT NULL
);
COMMENT ON COLUMN macro.indicator_revisions.superseded_at IS
    'When the importer detected the replacement, not when the source announced it.';
CREATE INDEX IF NOT EXISTS indicator_revisions_lookup
    ON macro.indicator_revisions (indicator_code, reference_date, superseded_at);

-- The first replacement strictly AFTER the cutoff contains the then-current value.
-- Only use the live row when there is no such replacement. A later collection
-- must never silently fill a gap in the history.
CREATE OR REPLACE FUNCTION macro.indicator_as_of(
    p_code text, p_day date, p_at timestamptz
) RETURNS TABLE (
    status text, actual_value numeric, upper_value numeric, frequency text,
    unit text, source_timezone text, collected_at timestamptz, released_at timestamptz
) LANGUAGE sql STABLE STRICT AS $$
    SELECT coalesce(v.status, 'unrecoverable'), v.actual_value, v.upper_value,
           v.frequency, v.unit, v.source_timezone, v.collected_at, v.released_at
    FROM (
        SELECT coalesce(
            (SELECT r.prior_row FROM macro.indicator_revisions r
             WHERE r.indicator_code = p_code AND r.reference_date = p_day
               AND r.superseded_at > p_at
             ORDER BY r.superseded_at LIMIT 1),
            (SELECT to_jsonb(i) FROM macro.economic_indicators i
             WHERE i.indicator_code = p_code AND i.reference_date = p_day)
        ) AS snapshot
    ) choice
    LEFT JOIN LATERAL jsonb_populate_record(
        NULL::macro.economic_indicators, choice.snapshot
    ) v ON v.collected_at <= p_at AND (v.released_at IS NULL OR v.released_at <= p_at);
$$;
