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
    collected_at timestamptz NOT NULL DEFAULT now(),
    released_at timestamptz,
    PRIMARY KEY (indicator_code, reference_date),
    CHECK (frequency <> 'M' OR extract(day FROM reference_date) = 1),
    CHECK ((status = 'unavailable') = (actual_value IS NULL)),
    CHECK ((status = 'in_effect') = (effective_from IS NOT NULL)),
    CHECK (effective_from <= reference_date),
    CHECK (upper_value IS NULL OR upper_value >= actual_value),
    CHECK ((indicator_code = 'US_POLICY_RATE') = (upper_value IS NOT NULL))
);
-- Existing installations need the same nullable column as a new database.
ALTER TABLE macro.economic_indicators
    ADD COLUMN IF NOT EXISTS released_at timestamptz;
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
    superseded_at timestamptz NOT NULL DEFAULT now(),
    prior_row jsonb NOT NULL
);
