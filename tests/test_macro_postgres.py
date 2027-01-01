"""Synthetic macro imports in a disposable PostgreSQL cluster."""
from contextlib import nullcontext
import json
import os
from pathlib import Path
import secrets
import subprocess
import time
import tempfile
import unittest
from dataclasses import replace
from datetime import date, datetime, timedelta
from decimal import Decimal
from unittest.mock import Mock, patch

import psycopg

from macro import __main__ as full, incremental, reconcile, releases, sources as src
from macro.__main__ import store, ten_years_before, validate
from macro.rules import INDICATORS, POLICY


@unittest.skipUnless(os.getenv("TEST_MACRO_PG") in ("1", "docker"), "needs isolated PostgreSQL")
class MacroPostgresTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Neither libpq nor the postmaster should inherit a service/host override.
        env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
        env.update(LC_ALL="C", LANG="C")
        without_pg = patch.dict(os.environ, env, clear=True)
        without_pg.start()
        cls.addClassCleanup(without_pg.stop)
        cls.connection = dict(user="macro_test", dbname="postgres", connect_timeout=2)
        cls.cluster_name = "macro_test_" + secrets.token_hex(8)
        if os.environ["TEST_MACRO_PG"] == "docker":
            cls.start_container()
            return
        root = tempfile.TemporaryDirectory(dir="/tmp")
        cls.addClassCleanup(root.cleanup)
        cls.cluster = Path(root.name, "pg")
        cls.connection["host"] = root.name
        subprocess.run(["initdb", "-D", cls.cluster, "-U", "macro_test", "-A", "trust",
                        "--no-locale", "-E", "UTF8"], check=True, stdout=subprocess.DEVNULL)
        pg = ["pg_ctl", "-D", cls.cluster, "-w"]
        subprocess.run(pg + ["-l", root.name + "/pg.log", "-o",
                             f"-c listen_addresses='' -k {root.name} -c cluster_name={cls.cluster_name}", "start"], check=True)
        cls.addClassCleanup(subprocess.run, pg + ["-m", "fast", "stop"], check=True)

    @classmethod
    def start_container(cls):
        password = secrets.token_urlsafe(32)
        container = subprocess.check_output([
            "docker", "run", "--pull=never", "--rm", "-d",
            "--tmpfs", "/var/lib/postgresql/data", "-p", "127.0.0.1::5432",
            "-e", "POSTGRES_USER=macro_test", "-e", "POSTGRES_PASSWORD",
            "postgres:17", "-c", f"cluster_name={cls.cluster_name}"],
            env=dict(os.environ, POSTGRES_PASSWORD=password), text=True).strip()
        cls.addClassCleanup(subprocess.run, ["docker", "stop", container],
                            stdout=subprocess.DEVNULL, check=True)
        address = subprocess.check_output(["docker", "port", container, "5432/tcp"], text=True)
        host, port = address.strip().split(":")
        if host != "127.0.0.1":
            raise RuntimeError("Expected a loopback-only port")
        cls.connection.update(host=host, port=int(port), password=password)
        deadline = time.monotonic() + 45
        while True:
            try:
                with psycopg.connect(**cls.connection):
                    return
            except psycopg.OperationalError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.25)

    def setUp(self):
        self.db = self.enterContext(psycopg.connect(**self.connection, autocommit=True))
        self.assertEqual(self.one("SHOW cluster_name"), self.cluster_name)
        if "port" not in self.connection:
            self.assertEqual(Path(self.one("SHOW data_directory")).resolve(), self.cluster.resolve())
            self.assertEqual(self.one("SHOW listen_addresses"), "")
        self.db.execute("DROP SCHEMA IF EXISTS macro CASCADE")
        self.db.execute("SET TIME ZONE 'Asia/Seoul'")
        self.events = []
        self.enterContext(patch("macro.storage.read_events", return_value=self.events))
        self.cpi = src.Point("US_CPI", date(2001, 1, 1), Decimal("103.10"),
                             "1982-84=100", "BLS CUUR0000SA0", "https://example.org/cpi", "M")

    def one(self, sql):
        return self.db.execute(sql).fetchone()[0]

    def at(self, point, stamp):
        return self.db.execute("""SELECT status, actual_value, upper_value
            FROM macro.indicator_as_of(%s, %s, %s)""", (point.code, point.day, stamp)).fetchone()

    def test_full_ten_year_coverage_and_replay(self):
        stop = date(2011, 1, 1)
        start = ten_years_before(stop)
        rows = []
        for code, spec in INDICATORS.items():
            day = start
            while day < stop:
                if spec.frequency == "M" or code in POLICY or day.weekday() < 5:
                    rows.append(src.Point(
                        code, day, Decimal("1.25"), spec.unit, "synthetic", "https://example.org",
                        spec.frequency, upper=Decimal("1.5") if code == "US_POLICY_RATE" else None,
                        effective=start if code in POLICY else None))
                day = src.month_shift(day, 1) if spec.frequency == "M" else day + timedelta(days=1)
        validate(rows, stop)
        self.assertEqual(store(self.db, rows), (len(rows), 0))
        self.assertEqual(store(self.db, rows), (0, 0))
        self.assertEqual(self.one("SELECT count(*) FROM macro.economic_indicators"), len(rows))
        self.assertEqual(self.one("SELECT count(*) FROM macro.indicator_revisions"), 0)

    def test_legacy_row_and_snapshot_without_zone(self):
        store(self.db, [self.cpi])
        first = self.one("SELECT collected_at FROM macro.economic_indicators")
        self.db.execute("ALTER TABLE macro.economic_indicators DROP COLUMN source_timezone")
        self.db.execute("""INSERT INTO macro.indicator_revisions
            (indicator_code, reference_date, prior_row)
            SELECT indicator_code, reference_date, to_jsonb(m) FROM macro.economic_indicators m""")
        self.db.execute("""UPDATE macro.economic_indicators
            SET actual_value = 104, collected_at = statement_timestamp()""")
        current = self.one("SELECT collected_at FROM macro.economic_indicators")
        self.assertEqual(store(self.db, [replace(self.cpi, value=Decimal(104))]), (0, 0))
        self.assertEqual(self.one("SELECT count(*) FROM macro.indicator_revisions"), 1)
        self.assertEqual(self.at(self.cpi, first), ("observed", self.cpi.value, None))
        self.assertEqual(self.db.execute("""SELECT collected_at, source_timezone
            FROM macro.economic_indicators""").fetchone(), (current, "America/New_York"))

    def test_daily_policy_and_monthly_reference_do_not_move_with_timezone(self):
        effective = date(2001, 7, 13)
        rate = src.Point("US_POLICY_RATE", date(2001, 7, 14), Decimal(0), "%", "Fed",
                         "https://example.org/rate", upper=Decimal("0.25"), effective=effective)
        decision = datetime.fromisoformat("2001-07-12T14:00:00-04:00")
        published = datetime.fromisoformat("2001-02-14T08:30:00-05:00")
        self.events.extend([(rate.code, effective, decision), (self.cpi.code, self.cpi.day, published)])
        self.assertEqual(store(self.db, [rate, self.cpi]), (2, 0))
        for zone in ("Asia/Seoul", "UTC", "America/New_York"):
            self.db.execute("SELECT set_config('TimeZone', %s, false)", (zone,))
            rows = self.db.execute("""SELECT reference_date, frequency, unit, source_timezone,
                status, actual_value, effective_from, released_at
                FROM macro.economic_indicators ORDER BY indicator_code""").fetchall()
            self.assertEqual(rows, [
                (self.cpi.day, "M", self.cpi.unit, "America/New_York",
                 "observed", self.cpi.value, None, published),
                (rate.day, "D", "%", "America/New_York", "in_effect", 0, effective, decision)])
        new_rate = replace(rate, upper=Decimal("0.50"))
        self.assertEqual(store(self.db, [new_rate]), (0, 1))
        self.assertEqual(store(self.db, [new_rate]), (0, 0))
        boundary = self.one("SELECT superseded_at FROM macro.indicator_revisions")
        self.assertEqual(self.at(rate, boundary - timedelta(microseconds=1)),
                         ("in_effect", 0, Decimal("0.25")))
        self.assertEqual(self.at(rate, boundary), ("in_effect", 0, Decimal("0.50")))
        # A different effective key cannot inherit the old decision time.
        self.assertEqual(store(self.db, [replace(new_rate, effective=rate.day)]), (0, 0))
        self.assertIsNone(self.one("SELECT released_at FROM macro.economic_indicators WHERE frequency='D'"))

    def test_incremental_gap_zero_and_unknown_release(self):
        raw = {"status": "REQUEST_SUCCEEDED", "Results": {"series": [
            {"seriesID": "CUUR0000SA0", "data": [
                {"period": "M01", "year": "2001", "value": "-"},
                {"period": "M02", "year": "2001", "value": "0"}]}]}}
        store(self.db, [])
        now = datetime(2001, 3, 18, tzinfo=incremental.KST)
        records = incremental.prepare(Mock(return_value=json.dumps(raw)), "US_CPI",
                                      date(2000, 12, 1), now, {("US_CPI", date(2001, 2, 1)): None})
        self.assertEqual(incremental.append(self.db, records), 2)
        self.assertEqual(incremental.append(self.db, records), 0)
        rows = self.db.execute("""SELECT status, actual_value, released_at, collected_at
            FROM macro.economic_indicators ORDER BY reference_date""").fetchall()
        self.assertEqual([row[:3] for row in rows], [("unavailable", None, None), ("observed", 0, None)])
        self.assertEqual(store(self.db, [replace(self.cpi, value=Decimal(0))]), (0, 1))
        self.assertEqual(self.at(self.cpi, rows[0][-1]), ("unavailable", None, None))
        boundary = self.one("SELECT superseded_at FROM macro.indicator_revisions")
        self.assertEqual(self.at(self.cpi, boundary), ("observed", 0, None))
        self.assertEqual(store(self.db, [replace(self.cpi, value=Decimal("0.0"))]), (0, 0))

    def test_repeat_revisions_and_cutoffs_in_one_outer_transaction(self):
        published = datetime.fromisoformat("2001-02-14T08:30:00-05:00")
        self.events.append((self.cpi.code, self.cpi.day, published))
        revised = replace(self.cpi, value=Decimal("101.01234567890123456789"))
        with self.db.transaction():
            self.assertEqual(store(self.db, [self.cpi]), (1, 0))
            first = self.one("SELECT collected_at FROM macro.economic_indicators")
            self.assertEqual(store(self.db, [self.cpi]), (0, 0))
            self.assertEqual(store(self.db, [revised]), (0, 1))
            self.assertEqual(store(self.db, [revised]), (0, 0))
            self.assertEqual(self.one("SELECT count(*) FROM macro.indicator_revisions"), 1)
            self.assertEqual(store(self.db, [self.cpi]), (0, 1))
        revisions = self.db.execute("""SELECT superseded_at, (prior_row->>'actual_value')::numeric,
                (prior_row->>'collected_at')::timestamptz
            FROM macro.indicator_revisions ORDER BY superseded_at""").fetchall()
        (t1, old, original), (t2, middle, _) = revisions
        self.assertEqual((old, middle, original), (self.cpi.value, revised.value, first))
        self.assertLess(first, t1)
        self.assertLess(t1, t2)
        self.assertEqual(self.at(self.cpi, published), ("unrecoverable", None, None))
        self.assertEqual(self.at(self.cpi, first), ("observed", old, None))
        self.assertEqual(self.at(self.cpi, t1), ("observed", middle, None))
        self.assertEqual(self.at(self.cpi, t2), ("observed", old, None))
        self.assertEqual(self.at(replace(self.cpi, day=date(2001, 3, 1)), t2),
                         ("unrecoverable", None, None))

    def test_release_enrichment_and_metadata_changes_are_not_measurements(self):
        store(self.db, [self.cpi])
        first = self.one("SELECT collected_at FROM macro.economic_indicators")
        stamp = datetime.fromisoformat("2001-02-14T08:30:00-05:00")
        self.events.append((self.cpi.code, self.cpi.day, stamp))
        with patch.object(releases, "read_events", return_value=self.events), self.db.transaction():
            self.assertEqual(releases.apply_releases(self.db), 1)
            self.assertEqual(releases.apply_releases(self.db), 0)
        corrected = stamp.replace(minute=31)
        self.events[0] = (self.cpi.code, self.cpi.day, corrected)
        self.assertEqual(store(self.db, [self.cpi]), (0, 0))
        self.events.clear()
        self.assertEqual(store(self.db, [replace(self.cpi, url="https://example.org/new")]), (0, 0))
        self.assertEqual(self.db.execute("""SELECT collected_at, released_at, source_url
            FROM macro.economic_indicators""").fetchone(), (first, corrected, "https://example.org/new"))
        self.assertEqual(self.one("SELECT count(*) FROM macro.indicator_revisions"), 0)

    def test_incremental_skips_old_key_then_range_cli_repairs_it_once(self):
        store(self.db, [self.cpi])
        march = date(2001, 3, 1)
        payload = {"status": "REQUEST_SUCCEEDED", "Results": {"series": [
            {"seriesID": "CUUR0000SA0", "data": [
                {"period": "M01", "year": "2001", "value": "102.75"},
                {"period": "M03", "year": "2001", "value": "103"}]}]}}
        fetch = Mock(return_value=json.dumps(payload))
        now = datetime(2001, 4, 15, tzinfo=incremental.KST)
        with (patch.object(incremental, "CODES", ("US_CPI",)),
              patch.object(incremental, "read_events", return_value=[]),
              patch.object(incremental, "find_time", return_value=None)):
            self.assertEqual(incremental.update(self.db, fetch, now), (1, 0))
            self.assertEqual(incremental.update(self.db, fetch, now), (0, 0))
        self.assertEqual(self.one("SELECT min(actual_value) FROM macro.economic_indicators"), 103)
        self.assertEqual(self.one("SELECT count(*) FROM macro.indicator_revisions"), 0)
        payload["Results"]["series"][0]["data"].extend([
            {"period": "M02", "year": "2001", "value": "-"},
            {"period": "M04", "year": "2001", "value": "999"}])
        fetch.return_value = json.dumps(payload)
        argv = ["macro.reconcile", "--code", "US_CPI", "--start", "2001-01-01", "--end", "2001-05-01"]
        with (patch("sys.argv", argv), patch.object(reconcile, "database", return_value=nullcontext(self.db)),
              patch.object(reconcile, "fetcher", return_value=fetch), patch("builtins.print") as output):
            reconcile.main()
            output.assert_called_once_with("US_CPI: inserted 1, revised 1.")
            reconcile.main()
            output.assert_called_with("US_CPI: inserted 0, revised 0.")
        self.assertEqual(self.db.execute("""SELECT reference_date, actual_value
            FROM macro.economic_indicators ORDER BY reference_date""").fetchall(),
            [(self.cpi.day, Decimal("102.75")), (date(2001, 2, 1), None), (march, 103)])
        self.assertEqual(self.one("SELECT count(*) FROM macro.indicator_revisions"), 1)
        self.assertEqual(self.one("SELECT (prior_row->>'actual_value')::numeric FROM macro.indicator_revisions"),
                         self.cpi.value)

    def test_missing_or_duplicate_policy_change_cannot_rewrite_daily_levels(self):
        first, change, end = date(2001, 1, 1), date(2001, 1, 3), date(2001, 1, 6)
        code = "KR_BASE_RATE"
        points = list(src.policy(code, "BOK", src.BOK,
                                 [(first, Decimal(2), None), (change, Decimal(3), None)], first, end))
        store(self.db, points)

        def feed(*rows):
            data = "".join(f"<tr><td>2001</td><td>1월 {day}일</td><td>{level}</td></tr>"
                           for day, level in rows)
            return Mock(return_value=f"<table>{data}</table>".encode())

        with self.assertRaisesRegex(ValueError, "effective"):
            reconcile.reconcile(self.db, feed((1, 2)), code, first, end)
        with self.assertRaisesRegex(ValueError, "duplicate"):
            reconcile.reconcile(self.db, feed((1, 2), (3, 3), (3, 4)), code, first, end)
        with (patch.object(incremental, "CODES", (code,)), patch.object(incremental, "read_events", return_value=[]),
              self.assertLogs("macro", level="ERROR")):
            result = incremental.update(self.db, feed((1, 2)), datetime(2001, 1, 8, tzinfo=incremental.KST))
            self.assertEqual(result, (0, 1))
        self.assertEqual(self.db.execute("""SELECT actual_value, effective_from
            FROM macro.economic_indicators ORDER BY reference_date""").fetchall(),
            [(2, first)] * 2 + [(3, change)] * 3)
        self.assertEqual(self.one("SELECT count(*) FROM macro.indicator_revisions"), 0)
        # A correction to the value of an existing decision is still valid.
        self.assertEqual(reconcile.reconcile(self.db, feed((1, 2), (3, 4)), code, first, end), (0, 3))
        self.assertEqual(reconcile.reconcile(self.db, feed((1, 2), (3, 4)), code, first, end), (0, 0))

    def test_full_import_serializes_fetch_and_releases_lock_on_network_error(self):
        store(self.db, [self.cpi])
        peer = self.enterContext(psycopg.connect(**self.connection, autocommit=True))
        peer.execute("SET statement_timeout = '3s'")
        fetch = Mock(return_value=json.dumps({"status": "REQUEST_SUCCEEDED", "Results": {
            "series": [{"seriesID": "CUUR0000SA0", "data": [
                {"period": "M01", "year": "2001", "value": "102.75"}]}]}}))

        def attempt_replay():
            return reconcile.reconcile(peer, fetch, self.cpi.code, self.cpi.day, date(2001, 2, 1))

        def slow_collect(client, stop):
            yield self.cpi
            with self.assertRaisesRegex(RuntimeError, "active"):
                attempt_replay()
            self.assertEqual(incremental.update(peer, fetch, datetime.now(incremental.KST)), (0, 0))
            fetch.assert_not_called()
            raise OSError("interrupted synthetic response")

        with (patch.object(full, "database", return_value=nullcontext(self.db)),
              patch.object(full, "collect", side_effect=slow_collect),
              patch("sys.argv", ["macro"]), self.assertRaisesRegex(OSError, "interrupted")):
            full.main()
        self.assertEqual(attempt_replay(), (0, 1))
        self.assertEqual(self.one("SELECT actual_value FROM macro.economic_indicators"), Decimal("102.75"))
        self.assertEqual(self.one("SELECT count(*) FROM macro.indicator_revisions"), 1)

    def test_omitted_keys_abort_and_release_lock(self):
        store(self.db, [self.cpi, replace(self.cpi, day=date(2001, 2, 1))])
        with (patch.object(reconcile, "historical_points", return_value=[replace(self.cpi, value=Decimal(0))]),
              self.assertRaisesRegex(ValueError, "omitted")):
            reconcile.reconcile(self.db, Mock(), "US_CPI", self.cpi.day, date(2001, 3, 1))
        self.assertEqual(self.one("SELECT min(actual_value) FROM macro.economic_indicators"), self.cpi.value)
        self.assertEqual(self.one("SELECT count(*) FROM macro.indicator_revisions"), 0)
        self.assertEqual(self.one("""SELECT count(*) FROM pg_locks
            WHERE pid=pg_backend_pid() AND locktype='advisory'"""), 0)

    def test_older_export_bulletin_cannot_reverse_a_revision(self):
        p = src.Point("KR_CHIP_EXPORTS", self.cpi.day, Decimal(1234), "USD million",
                      "MOTIR", "https://example.org/export", "M", report=date(2001, 3, 1))
        store(self.db, [p])
        older = replace(p, report=date(2001, 2, 1), value=Decimal(1000))
        self.assertEqual(store(self.db, [older]), (0, 0))
        self.assertEqual(self.one("SELECT actual_value FROM macro.economic_indicators"), p.value)
        self.assertEqual(self.one("SELECT count(*) FROM macro.indicator_revisions"), 0)

    def test_failure_after_history_insert_rolls_back_both_tables(self):
        store(self.db, [self.cpi])
        self.db.execute("""CREATE FUNCTION macro.fail_update() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF EXISTS (SELECT FROM macro.indicator_revisions) THEN
                    RAISE EXCEPTION 'simulated failure after snapshot';
                END IF;
                RETURN NEW;
            END $$;
            CREATE TRIGGER fail_update BEFORE UPDATE ON macro.economic_indicators
            FOR EACH ROW EXECUTE FUNCTION macro.fail_update()""")
        with self.assertRaisesRegex(psycopg.errors.RaiseException, "simulated failure"):
            store(self.db, [replace(self.cpi, value=Decimal(99))])
        self.assertEqual(self.one("SELECT count(*) FROM macro.indicator_revisions"), 0)
        self.assertEqual(self.one("SELECT actual_value FROM macro.economic_indicators"), self.cpi.value)

    def test_unit_conflicts_do_not_become_numeric_revisions(self):
        store(self.db, [self.cpi])
        with self.assertRaisesRegex(ValueError, "unit"):
            store(self.db, [replace(self.cpi, unit="%")])
        self.db.execute("UPDATE macro.economic_indicators SET unit = 'unknown'")
        with self.assertRaisesRegex(ValueError, "mismatch"):
            store(self.db, [replace(self.cpi, value=Decimal(99))])
        self.assertEqual(self.one("SELECT count(*) FROM macro.indicator_revisions"), 0)
        self.assertEqual(self.one("SELECT actual_value FROM macro.economic_indicators"), self.cpi.value)
