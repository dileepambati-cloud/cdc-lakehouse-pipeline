"""Keep the source claims app busy so there are changes to capture.

    python generator/change_generator.py --duration 60 --rate 5

Each tick picks one action, weighted roughly like a real claims system:
    new claim (SUBMITTED)                      45%
    move a claim along SUBMITTED -> ADJUDICATED -> PAID / DENIED   35%
    member changes address                     12%
    new member enrolls                          5%
    a submitted claim is voided (deleted)       3%

Connects with PG* environment variables or the local docker defaults.
"""

import argparse
import os
import random
import time
from collections import Counter

import psycopg

ACTIONS = [("new_claim", 45), ("advance_claim", 35), ("move_member", 12), ("new_member", 5), ("void_claim", 3)]

DIAGNOSES = ["E11.9", "I10", "J06.9", "M54.5", "F41.1", "Z00.00", "K21.9"]
PROCEDURES = ["99213", "99214", "80053", "85025", "93000", "97110"]
CITIES = [("Chicago", "IL"), ("Memphis", "TN"), ("Austin", "TX"), ("Atlanta", "GA"), ("Albany", "NY")]
FIRST = ["James", "Mary", "Robert", "Patricia", "Wei", "Priya", "Carlos", "Aisha", "Daniel", "Sarah"]
LAST = ["Smith", "Garcia", "Patel", "Nguyen", "Johnson", "Lee", "Brown", "Davis"]


def connect() -> psycopg.Connection:
    return psycopg.connect(
        host=os.getenv("PGHOST", "localhost"),
        port=int(os.getenv("PGPORT", "5432")),
        dbname=os.getenv("PGDATABASE", "claims"),
        user=os.getenv("PGUSER", "claims"),
        password=os.getenv("PGPASSWORD", "claims"),
        autocommit=True,
    )


def new_claim(cur, rng):
    cur.execute(
        """
        INSERT INTO claims_app.claims (member_id, provider_id, service_date, diagnosis_code, procedure_code, billed_amount)
        SELECT (SELECT member_id FROM claims_app.members ORDER BY random() LIMIT 1),
               (SELECT provider_id FROM claims_app.providers ORDER BY random() LIMIT 1),
               CURRENT_DATE - %s, %s, %s, %s
        """,
        (rng.randint(0, 30), rng.choice(DIAGNOSES), rng.choice(PROCEDURES), round(rng.uniform(40, 4000), 2)),
    )


def advance_claim(cur, rng):
    # SUBMITTED -> ADJUDICATED sets allowed; ADJUDICATED -> PAID/DENIED sets paid
    if rng.random() < 0.5:
        cur.execute(
            """
            UPDATE claims_app.claims SET status = 'ADJUDICATED', allowed_amount = ROUND(billed_amount * 0.6, 2)
            WHERE claim_id = (SELECT claim_id FROM claims_app.claims WHERE status = 'SUBMITTED' ORDER BY random() LIMIT 1)
            """
        )
    else:
        denied = rng.random() < 0.1
        cur.execute(
            """
            UPDATE claims_app.claims
               SET status = %s, paid_amount = CASE WHEN %s THEN 0 ELSE ROUND(allowed_amount * 0.85, 2) END
            WHERE claim_id = (SELECT claim_id FROM claims_app.claims WHERE status = 'ADJUDICATED' ORDER BY random() LIMIT 1)
            """,
            ("DENIED" if denied else "PAID", denied),
        )


def move_member(cur, rng):
    city, state = rng.choice(CITIES)
    cur.execute(
        """
        UPDATE claims_app.members SET address_line = %s, city = %s, state = %s, zip_code = %s
        WHERE member_id = (SELECT member_id FROM claims_app.members ORDER BY random() LIMIT 1)
        """,
        (f"{rng.randint(1, 9999)} {rng.choice(['Oak', 'Elm', 'Lake', 'Park'])} Ave", city, state, f"{rng.randint(10000, 99999)}"),
    )


def new_member(cur, rng):
    city, state = rng.choice(CITIES)
    cur.execute(
        """
        INSERT INTO claims_app.members
            (first_name, last_name, date_of_birth, line_of_business, address_line, city, state, zip_code)
        VALUES (%s, %s, DATE '1950-01-01' + %s, %s, %s, %s, %s, %s)
        """,
        (
            rng.choice(FIRST),
            rng.choice(LAST),
            rng.randint(0, 25000),
            rng.choice(["COMMERCIAL", "MEDICARE", "MEDICAID"]),
            f"{rng.randint(1, 9999)} Main St",
            city,
            state,
            f"{rng.randint(10000, 99999)}",
        ),
    )


def void_claim(cur, rng):
    cur.execute(
        """
        DELETE FROM claims_app.claims
        WHERE claim_id = (SELECT claim_id FROM claims_app.claims WHERE status = 'SUBMITTED' ORDER BY random() LIMIT 1)
        """
    )


HANDLERS = {f.__name__: f for f in (new_claim, advance_claim, move_member, new_member, void_claim)}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=float, default=60, help="seconds to run (0 = forever)")
    parser.add_argument("--rate", type=float, default=5, help="changes per second")
    parser.add_argument("--seed", type=int, default=None, help="make the run repeatable")
    args = parser.parse_args()

    rng = random.Random(args.seed)
    names, weights = zip(*ACTIONS, strict=True)
    done = Counter()
    stop_at = time.monotonic() + args.duration if args.duration else None

    with connect() as conn, conn.cursor() as cur:
        while stop_at is None or time.monotonic() < stop_at:
            action = rng.choices(names, weights)[0]
            HANDLERS[action](cur, rng)
            done[action] += cur.rowcount if cur.rowcount > 0 else 0
            time.sleep(1 / args.rate)

    print("changes made:", dict(done), "total:", sum(done.values()))


if __name__ == "__main__":
    main()
