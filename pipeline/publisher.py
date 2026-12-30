"""At-least-once relay. No Kafka dependency is imported by the collectors."""

import argparse
import json
import os
from threading import Event, Thread
from time import monotonic

import psycopg
from kafka import KafkaProducer
from kafka.errors import KafkaError
from psycopg.pq import TransactionStatus

DELIVERY_TIMEOUT_S = 30
RETRY_DELAY_S = 5
SHUTDOWN_GRACE_S = 2
MODES = ('REALTIME', 'BACKFILL')


def publish_one(db, producer, mode=None):
    # --once still claims the oldest event across both topics.
    mode_filter = 'AND processing_mode = %s' if mode is not None else ''
    with db.transaction():
        row = db.execute(
            f"""SELECT event_id,processing_mode,source,document_id,payload
                FROM pipeline.outbox WHERE published_at IS NULL {mode_filter}
                ORDER BY created_at,event_id LIMIT 1 FOR UPDATE SKIP LOCKED""",
            (mode,) if mode is not None else (),
        ).fetchone()
        if row is None:
            return False
        event_id, route, source, doc, payload = row
        # Let delivery_timeout_ms finish the batch. A get() timeout leaves it sending.
        producer.send(
            'documents.collected.' + route.lower(),
            key=f'{source}:{doc}'.encode(),
            value=json.dumps(payload, separators=(',', ':')).encode(),
        ).get(timeout=None)
        db.execute(
            """UPDATE pipeline.outbox SET published_at=clock_timestamp()
                      WHERE event_id=%s""",
            (event_id,),
        )
    return True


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


def _publish_mode(producer, mode, stop, connections):
    # A connection attempt can't be cancelled through the registry yet.
    with psycopg.connect(
        os.environ['NEWS_DATABASE_URL'], autocommit=True, connect_timeout=3,
    ) as db:
        connections[mode] = db
        try:
            while not stop.is_set():
                if not publish_one(db, producer, mode):
                    stop.wait(1)
        finally:
            connections[mode] = None


def _run_mode(mode, stop, connections):
    # Bootstrap, send, retry and close all belong to this mode's thread.
    producer = None
    try:
        while not stop.is_set():
            try:
                if producer is None:
                    producer = _new_producer(mode)
                if not stop.is_set():
                    _publish_mode(producer, mode, stop, connections)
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
    connections = dict.fromkeys(MODES)
    workers = []
    # Only an explicit stop or process interrupt shuts down both modes.
    # Daemon workers keep a stalled backend from blocking interpreter exit.
    try:
        for mode in MODES:
            thread = Thread(
                target=_run_mode, args=(mode, stop, connections),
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
    except (KafkaError, psycopg.OperationalError) as exc:
        raise SystemExit(type(exc).__name__) from None


if __name__ == '__main__':
    main()
