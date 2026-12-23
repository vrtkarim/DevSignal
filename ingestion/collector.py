import asyncio
import json
import logging
import os
import signal
import sqlite3
from contextlib import closing
from xml.etree.ElementTree import ParseError

import httpx
from confluent_kafka import KafkaException, Producer

from sources import hacker_news, pypi, stack_overflow

LOG = logging.getLogger("collector")
BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")


async def pause(stop, seconds):
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except TimeoutError:
        pass


def send(producer, topic, body):
    receipts = []
    producer.produce(
        "data.raw", key=topic, value=body,
        on_delivery=lambda error, message: receipts.append(error),
    )
    if producer.flush(18) or receipts != [None]:
        raise RuntimeError("Kafka did not acknowledge the record")


async def run(db):
    with db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS outbox (
                event_id TEXT PRIMARY KEY, topic TEXT NOT NULL, body TEXT NOT NULL,
                delivered INTEGER NOT NULL DEFAULT 0
            )
        """)
        db.execute("CREATE INDEX IF NOT EXISTS pending ON outbox(delivered) WHERE delivered = 0")
    producer = Producer({
        "bootstrap.servers": BROKER, "enable.idempotence": True,
        "acks": "all", "message.timeout.ms": 15000,
    })
    stop = asyncio.Event()
    for signo in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(signo, stop.set)

    def known(event_id):
        return db.execute("SELECT 1 FROM outbox WHERE event_id = ?", (event_id,)).fetchone() is not None

    async with httpx.AsyncClient(timeout=12, headers={"User-Agent": "DevSignal/1.0"}) as client:
        async def collect(name, source, every):
            while not stop.is_set():
                wait = every
                try:
                    events, backoff = await source(client, known)
                    with db:
                        db.executemany("""
                            INSERT OR IGNORE INTO outbox (event_id, topic, body) VALUES (?, ?, ?)
                        """, [(e["event_id"], e["topic"], json.dumps(e, ensure_ascii=False)) for e in events])
                    LOG.info("%s queued %d events", name, len(events))
                    wait = max(wait, backoff)
                except (httpx.HTTPError, ParseError, ValueError, KeyError) as error:
                    LOG.warning("%s failed: %s", name, error)
                await pause(stop, wait)

        async def deliver():
            while not stop.is_set():
                events = db.execute("""
                    SELECT event_id, topic, body FROM outbox WHERE delivered = 0 ORDER BY rowid LIMIT 500
                """).fetchall()
                for event_id, topic, body in events:
                    if stop.is_set():
                        break
                    try:
                        await asyncio.to_thread(send, producer, topic, body)
                    except (RuntimeError, KafkaException, BufferError) as error:
                        LOG.warning("event %s remains pending: %s", event_id, error)
                        break
                    with db:
                        db.execute("UPDATE outbox SET delivered = 1 WHERE event_id = ?", (event_id,))
                await pause(stop, 3)

        async with asyncio.TaskGroup() as tasks:
            collectors = [
                tasks.create_task(collect("pypi", pypi, max(60, int(os.getenv("PYPI_POLL_SECONDS", "60"))))),
                tasks.create_task(collect("hacker_news", hacker_news, max(60, int(os.getenv("HN_POLL_SECONDS", "60"))))),
                tasks.create_task(collect("stackoverflow", stack_overflow, max(300, int(os.getenv("STACKOVERFLOW_POLL_SECONDS", "600"))))),
            ]
            tasks.create_task(deliver())
            await stop.wait()
            for task in collectors:
                task.cancel()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    with closing(sqlite3.connect("/data/observations.sqlite")) as db:
        db.execute("PRAGMA journal_mode=WAL")
        asyncio.run(run(db))
