"""Prove the CDC path works, end to end on the real stack.

    python scripts/verify_cdc.py

1. Snapshot: every row that existed when the connector started arrives once as op "r".
2. Live changes: insert a marker claim, adjudicate it, void it - the claims topic must carry
   exactly c -> u -> d for that key, in commit order (LSN going up), with the right
   before/after images and the version the database assigned.

Run it right after the connector is registered and before anything else writes, so the
snapshot counts can be compared with the tables.
"""

import json
import os
import sys
import time
import uuid

import psycopg
from confluent_kafka import Consumer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TABLES = ["members", "providers", "claims"]
TOPIC = "cdc.claims_app.{}".format


def pg() -> psycopg.Connection:
    return psycopg.connect(
        host=os.getenv("PGHOST", "localhost"),
        port=int(os.getenv("PGPORT", "5432")),
        dbname=os.getenv("PGDATABASE", "claims"),
        user=os.getenv("PGUSER", "claims"),
        password=os.getenv("PGPASSWORD", "claims"),
        autocommit=True,
    )


def read_topics(topics: list[str], until, timeout_s: float = 60.0) -> list[dict]:
    """Read from the beginning until `until(events)` is true or the timeout hits."""
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"verify-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe(topics)
    events: list[dict] = []
    deadline = time.monotonic() + timeout_s
    try:
        while time.monotonic() < deadline and not until(events):
            msg = consumer.poll(1.0)
            if msg is None or msg.error() or msg.value() is None:
                continue
            events.append(
                {
                    "topic": msg.topic(),
                    "partition": msg.partition(),
                    "key": json.loads(msg.key()),
                    "value": json.loads(msg.value()),
                }
            )
    finally:
        consumer.close()
    return events


def check(condition: bool, message: str) -> None:
    print(("ok   " if condition else "FAIL ") + message)
    if not condition:
        sys.exit(1)


def verify_snapshot(conn) -> None:
    with conn.cursor() as cur:
        expected = {}
        for t in TABLES:
            cur.execute(f"SELECT count(*) FROM claims_app.{t}")
            expected[TOPIC(t)] = cur.fetchone()[0]

    def done(events):
        got = {t: 0 for t in expected}
        for e in events:
            if e["value"]["op"] == "r":
                got[e["topic"]] += 1
        return got == expected

    events = read_topics(list(expected), done)
    for topic, n in expected.items():
        snap = [e for e in events if e["topic"] == topic and e["value"]["op"] == "r"]
        keys = {json.dumps(e["key"], sort_keys=True) for e in snap}
        check(len(snap) == n, f"{topic}: {len(snap)} snapshot events for {n} rows")
        check(len(keys) == n, f"{topic}: each row snapshotted exactly once")


def verify_live_changes(conn) -> None:
    marker = f"CDC.{uuid.uuid4().hex[:6]}"
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO claims_app.claims (member_id, provider_id, service_date, diagnosis_code, procedure_code, billed_amount)
            VALUES (1, 1, CURRENT_DATE, %s, '99213', 250.00) RETURNING claim_id
            """,
            (marker,),
        )
        claim_id = cur.fetchone()[0]
        cur.execute(
            "UPDATE claims_app.claims SET status = 'ADJUDICATED', allowed_amount = 150.00 WHERE claim_id = %s", (claim_id,)
        )
        cur.execute("DELETE FROM claims_app.claims WHERE claim_id = %s", (claim_id,))
    print(f"made changes for claim_id={claim_id} ({marker})")

    def mine(events):
        return [e for e in events if e["key"].get("claim_id") == claim_id]

    events = mine(read_topics([TOPIC("claims")], lambda ev: len(mine(ev)) >= 3))
    ops = [e["value"]["op"] for e in events]
    check(ops == ["c", "u", "d"], f"ops in order: {ops}")

    partitions = {e["partition"] for e in events}
    check(len(partitions) == 1, "all changes for one key land in one partition (keeps their order)")

    lsns = [e["value"]["source"]["lsn"] for e in events]
    check(lsns == sorted(lsns) and len(set(lsns)) == 3, f"LSN increases: {lsns}")

    create, update, delete = (e["value"] for e in events)
    check(create["before"] is None and create["after"]["status"] == "SUBMITTED", "insert: no before, after is SUBMITTED")
    check(create["after"]["diagnosis_code"] == marker, "insert: after carries the row's values")
    check(
        update["before"]["status"] == "SUBMITTED" and update["after"]["status"] == "ADJUDICATED",
        "update: before SUBMITTED -> after ADJUDICATED (full before image)",
    )
    check(update["after"]["version"] == 2 and update["after"]["allowed_amount"] == "150.00", "update: version 2, allowed 150.00")
    check(delete["after"] is None and delete["before"]["version"] == 2, "delete: no after, before is the last version")
    check(delete["before"]["member_id"] == 1, "delete: before still says which member (REPLICA IDENTITY FULL)")


def main() -> None:
    with pg() as conn:
        verify_snapshot(conn)
        verify_live_changes(conn)
    print("CDC verified")


if __name__ == "__main__":
    main()
