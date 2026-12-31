"""At-least-once relay. No Kafka dependency is imported by the collectors."""

import argparse
import json
import os
from dataclasses import dataclass
from threading import TIMEOUT_MAX, Event, Thread
from time import monotonic

import psycopg
from kafka import KafkaProducer
from kafka.errors import KafkaError
from psycopg.pq import TransactionStatus

DELIVERY_TIMEOUT_S = 30
RETRY_DELAY_S = 5
SHUTDOWN_GRACE_S = 2
MAX_BATCH_SIZE = 256


@dataclass(frozen=True)
class ModeSettings:
    batch_size: int
    min_idle_s: float
    max_idle_s: float


DEFAULTS = {
    'REALTIME': ModeSettings(batch_size=8, min_idle_s=0.5, max_idle_s=1.0),
    'BACKFILL': ModeSettings(batch_size=32, min_idle_s=0.5, max_idle_s=3.0),
}
MODES = tuple(DEFAULTS)


def _idle_seconds(name, default):
    try:
        seconds = float(os.environ.get(name, default))
    except ValueError:
        raise SystemExit(f'Invalid {name}') from None
    if not 0 < seconds <= TIMEOUT_MAX:
        raise SystemExit(f'{name} must be positive and within the system timeout range')
    return seconds


def _mode_settings(mode):
    defaults = DEFAULTS[mode]
    prefix = f'PUBLISHER_{mode}_'
    name = prefix + 'BATCH_SIZE'
    if name not in os.environ and 'PUBLISHER_BATCH_SIZE' in os.environ:
        name = 'PUBLISHER_BATCH_SIZE'
    try:
        size = int(os.environ.get(name, defaults.batch_size))
    except ValueError:
        raise SystemExit(f'Invalid {name}') from None
    if not 1 <= size <= MAX_BATCH_SIZE:
        raise SystemExit(f'{name} must be between 1 and {MAX_BATCH_SIZE}')

    maximum = _idle_seconds(prefix + 'MAX_IDLE_S', defaults.max_idle_s)
    minimum = _idle_seconds(prefix + 'MIN_IDLE_S', min(defaults.min_idle_s, maximum))
    if minimum > maximum:
        raise SystemExit(f'{prefix}MIN_IDLE_S must not exceed {prefix}MAX_IDLE_S')
    return ModeSettings(size, minimum, maximum)


def publish_batch(db, producer, limit, mode):
    """Queue bounded sends while retaining the row locks until the acknowledgements."""
    if not 1 <= limit <= MAX_BATCH_SIZE:
        raise ValueError(f'batch size must be between 1 and {MAX_BATCH_SIZE}')
    # Only --once can claim across both topics.
    if mode is None and limit != 1:
        raise ValueError('a batch requires a processing mode')
    mode_filter = 'AND processing_mode = %s' if mode is not None else ''
    params = (mode, limit) if mode is not None else (limit,)
    error = None
    with db.transaction():
        rows = db.execute(
            f"""SELECT event_id,processing_mode,source,document_id,payload
                FROM pipeline.outbox WHERE published_at IS NULL {mode_filter}
                ORDER BY created_at,event_id LIMIT %s FOR UPDATE SKIP LOCKED""",
            params,
        ).fetchall()
        pending = []
        for event_id, route, source, doc, payload in rows:
            try:
                future = producer.send(
                    'documents.collected.' + route.lower(),
                    key=f'{source}:{doc}'.encode(),
                    value=json.dumps(payload, separators=(',', ':')).encode(),
                )
            except (KafkaError, TimeoutError) as exc:
                # A synchronous failure can already cost max_block_ms. Leave
                # unsent rows pending and settle the sends already in flight.
                error = exc
                break
            pending.append((event_id, future))

        confirmed = []
        for event_id, future in pending:
            try:
                future.get(timeout=None)  # Wait for delivery_timeout_ms, not a second timer.
            except (KafkaError, TimeoutError) as exc:
                error = exc
            else:
                confirmed.append(event_id)
        if not confirmed:
            if error is not None:
                raise error  # No successful sends to commit. Roll back this attempt.
            return 0
        db.execute(
            """UPDATE pipeline.outbox SET published_at=clock_timestamp()
               WHERE event_id=ANY(%s::uuid[])""",
            (confirmed,),
        )
    # Signal the retry delay only after the successful subset has committed.
    if error is not None:
        raise error
    return len(confirmed)


def publish_one(db, producer, mode=None):
    return bool(publish_batch(db, producer, 1, mode))


def _new_producer(mode):
    return KafkaProducer(
        bootstrap_servers=os.environ['KAFKA_BOOTSTRAP_SERVERS'].split(','),
        client_id=f'collected-{mode.lower()}',
        acks='all',
        max_block_ms=10000,
        delivery_timeout_ms=DELIVERY_TIMEOUT_S * 1000,
    )


def _close_producer(producer, mode):
    try:
        producer.close(timeout=0)
        return True
    except Exception as exc:  # noqa: BLE001 - Any failed close may leave a sender alive.
        print(mode, type(exc).__name__, 'closing producer', flush=True)
        return False


def _publish_mode(producer, mode, stop, connections, settings):
    # A connection attempt can't be cancelled through the registry yet.
    with psycopg.connect(
        os.environ['NEWS_DATABASE_URL'], autocommit=True, connect_timeout=3,
    ) as db:
        connections[mode] = db
        try:
            idle = settings.min_idle_s
            while not stop.is_set():
                if publish_batch(db, producer, settings.batch_size, mode):
                    idle = settings.min_idle_s
                else:
                    stop.wait(idle)
                    idle = min(settings.max_idle_s, idle * 2)
        finally:
            connections[mode] = None


def _run_mode(mode, stop, connections, settings):
    # Bootstrap, send, retry and close all belong to this mode's thread.
    producer = None
    try:
        while not stop.is_set():
            try:
                if producer is None:
                    producer = _new_producer(mode)
                if not stop.is_set():
                    _publish_mode(producer, mode, stop, connections, settings)
            except Exception as exc:  # noqa: BLE001 - Isolate worker faults, not interrupts.
                if stop.is_set():
                    return
                # Keep the sender across ordinary outages and lost acknowledgements.
                # On unexpected failures restart only this mode, after a clean close.
                reuse = isinstance(exc, (KafkaError, TimeoutError, psycopg.Error))
                if producer is not None and not reuse and _close_producer(producer, mode):
                    producer = None
                print(mode, type(exc).__name__, f'retrying in {RETRY_DELAY_S}s', flush=True)
                stop.wait(RETRY_DELAY_S)
    finally:
        if producer is not None:
            _close_producer(producer, mode)


def _cancel_query(db):
    # Cancellation is best effort. Even a successful request may get no response.
    for _ in range(2):
        if db.info.transaction_status != TransactionStatus.ACTIVE:
            return
        try:
            db.cancel_safe(timeout=1)
            return
        except psycopg.OperationalError:
            continue


def _publish_pending(stop):
    # Validate both configurations before starting either producer.
    settings = {mode: _mode_settings(mode) for mode in MODES}
    connections = dict.fromkeys(MODES)
    workers = []
    # Only an explicit stop or process interrupt shuts down both modes.
    # Daemon workers keep a stalled backend from blocking interpreter exit.
    try:
        for mode in MODES:
            thread = Thread(
                target=_run_mode, args=(mode, stop, connections, settings[mode]),
                name=f'publisher-{mode}', daemon=True,
            )
            thread.start()
            workers.append(thread)
        stop.wait()
    finally:
        if not stop.is_set():
            stop.set()
            # The cancel request itself can block. Give all workers one shared
            # grace period, then let process exit roll back any open transactions.
            for db in connections.values():
                if db is not None:
                    Thread(target=_cancel_query, args=(db,), daemon=True).start()
        deadline = monotonic() + SHUTDOWN_GRACE_S
        for thread in workers:
            thread.join(timeout=max(0, deadline - monotonic()))


def run(once):
    # Shared configuration errors cannot recover in either worker.
    for name in ('KAFKA_BOOTSTRAP_SERVERS', 'NEWS_DATABASE_URL'):
        if not os.environ.get(name, '').strip():
            raise SystemExit(f'Missing {name}')
    if not once:
        return _publish_pending(Event())

    producer = _new_producer('once')
    try:
        with psycopg.connect(os.environ['NEWS_DATABASE_URL'], autocommit=True) as db:
            publish_one(db, producer)
    finally:
        producer.close(timeout=DELIVERY_TIMEOUT_S + 5)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--once', action='store_true')
    args = parser.parse_args()
    try:
        run(args.once)
    except (KafkaError, TimeoutError, psycopg.OperationalError) as exc:
        raise SystemExit(type(exc).__name__) from None


if __name__ == '__main__':
    main()
