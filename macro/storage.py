"""Shared observation layout and atomic full/range imports."""
from contextlib import contextmanager
from pathlib import Path

from .releases import read_events
from .rules import INDICATORS, validate_point


COLUMNS = """indicator_code, reference_date, frequency, unit, actual_value, upper_value,
             effective_from, source, source_url, report_date, status, source_timezone, released_at"""


@contextmanager
def collection_lock(db):
    """Serialize source reads through commit without a transaction across HTTP."""
    acquired = db.execute("SELECT pg_try_advisory_lock(34278,4)").fetchone()[0]
    try:
        yield acquired
    finally:
        if acquired:
            db.execute("SELECT pg_advisory_unlock(34278,4)")


def record(p, stamp):
    return (p.code, p.day, p.frequency, p.unit, p.value, p.upper, p.effective,
            p.source, p.url, p.report, p.status, INDICATORS[p.code].timezone, stamp)


def store(db, rows):
    """Insert new keys and compare supplied keys only. Return additions and revisions."""
    times = {(code, key): stamp for code, key, stamp in read_events()}
    with db.transaction():
        db.execute("SELECT pg_advisory_xact_lock(34278,4)")
        db.execute(Path(__file__).with_name("schema.sql").read_text())
        db.execute("""CREATE TEMP TABLE stage_indicators (
            LIKE macro.economic_indicators INCLUDING DEFAULTS INCLUDING INDEXES,
            revised boolean
        ) ON COMMIT DROP""")
        with db.cursor() as cur, cur.copy(
                f"COPY pg_temp.stage_indicators ({COLUMNS}) FROM STDIN") as copy:
            for p in rows:
                validate_point(p)
                stamp = times.get((p.code, p.effective or p.day)) if p.value is not None else None
                copy.write_row(record(p, stamp))
        result = _merge(db)
        db.execute("DROP TABLE pg_temp.stage_indicators")
        return result


def _merge(db):
    # Daily expansion can hide a missing policy decision by carrying an older
    # level forward. Reject the entire batch before saving any revisions.
    conflict = db.execute("""SELECT s.indicator_code, s.reference_date,
            s.effective_from < m.effective_from AS regressed
        FROM pg_temp.stage_indicators s
        JOIN macro.economic_indicators m USING (indicator_code, reference_date)
        WHERE (m.frequency, m.unit) IS DISTINCT FROM (s.frequency, s.unit)
           OR (m.source_timezone IS NOT NULL AND m.source_timezone <> s.source_timezone)
           OR s.effective_from < m.effective_from
        LIMIT 1""").fetchone()
    if conflict:
        code, day, regressed = conflict
        reason = "effective date moved backwards" if regressed else "stored frequency/unit/timezone mismatch"
        raise ValueError(f"{code} {day}: {reason}")

    # A narrower export replay can find an older bulletin for an overlapping month.
    db.execute("""DELETE FROM pg_temp.stage_indicators s USING macro.economic_indicators m
        WHERE (m.indicator_code, m.reference_date) = (s.indicator_code, s.reference_date)
          AND s.report_date < m.report_date""")

    # NULL revised = new key, false = same measurement, true = changed measurement.
    db.execute("""UPDATE pg_temp.stage_indicators s
        SET revised = (s.actual_value, s.upper_value) IS DISTINCT FROM (m.actual_value, m.upper_value),
            released_at = CASE WHEN s.status <> 'unavailable'
                AND m.effective_from IS NOT DISTINCT FROM s.effective_from
                THEN coalesce(s.released_at, m.released_at) ELSE s.released_at END
        FROM macro.economic_indicators m
        WHERE (m.indicator_code, m.reference_date) = (s.indicator_code, s.reference_date)""")
    revised = db.execute("""INSERT INTO macro.indicator_revisions
            (indicator_code, reference_date, superseded_at, prior_row)
        SELECT m.indicator_code, m.reference_date, statement_timestamp(), to_jsonb(m)
        FROM macro.economic_indicators m
        JOIN pg_temp.stage_indicators s USING (indicator_code, reference_date)
        WHERE s.revised""").rowcount
    db.execute("""UPDATE macro.economic_indicators m
        SET actual_value = s.actual_value, upper_value = s.upper_value, status = s.status,
            effective_from = s.effective_from, source = s.source, source_url = s.source_url,
            report_date = s.report_date, source_timezone = s.source_timezone,
            released_at = s.released_at,
            collected_at = CASE WHEN s.revised THEN s.collected_at ELSE m.collected_at END
        FROM pg_temp.stage_indicators s
        WHERE (m.indicator_code, m.reference_date) = (s.indicator_code, s.reference_date)
          AND (s.revised OR
              (s.effective_from, s.source, s.source_url, s.report_date, s.source_timezone, s.released_at)
              IS DISTINCT FROM
              (m.effective_from, m.source, m.source_url, m.report_date, m.source_timezone, m.released_at))""")
    added = db.execute(f"""INSERT INTO macro.economic_indicators ({COLUMNS}, collected_at)
        SELECT {COLUMNS}, collected_at FROM pg_temp.stage_indicators
        WHERE revised IS NULL""").rowcount
    return added, revised
