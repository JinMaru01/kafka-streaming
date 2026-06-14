"""
Insert data into PostgreSQL  ->  auto-synced to Oracle via Debezium CDC.

This writes rows into the source table `customers` in Postgres. The Debezium
`postgres-source` connector captures the change from the WAL, streams it to the
Kafka topic `src.public.customers`, and the `oracle-sink` connector upserts it
into Oracle's CUSTOMERS table. You don't touch Kafka or Oracle here at all --
just insert into Postgres and the data shows up in Oracle a moment later.

Usage:
    pip install -r requirements.txt
    python insert_postgres.py                  # insert 5 random rows
    python insert_postgres.py --count 20       # insert 20 rows
    python insert_postgres.py --count 50 --interval 1   # stream ~1 row/sec
    python insert_postgres.py --update          # also update + delete a row (demo)
"""
import argparse
import random
import time

import psycopg2

DSN = dict(host="localhost", port=5432, dbname="sourcedb",
           user="postgres", password="postgres")

FIRST_NAMES = ["Ada", "Alan", "Grace", "Linus", "Margaret", "Dennis",
               "Barbara", "Ken", "Katherine", "Tim", "Radia", "Leslie"]
LAST_NAMES = ["Lovelace", "Turing", "Hopper", "Torvalds", "Hamilton",
              "Ritchie", "Liskov", "Thompson", "Johnson", "Perlman", "Lamport"]


def next_id(cur) -> int:
    cur.execute("SELECT COALESCE(MAX(id), 5000) + 1 FROM customers;")
    return cur.fetchone()[0]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--count", type=int, default=5, help="number of rows to insert")
    ap.add_argument("--interval", type=float, default=0.0,
                    help="seconds between inserts (streaming demo)")
    ap.add_argument("--update", action="store_true",
                    help="after inserting, update one row and delete another (CDC demo)")
    args = ap.parse_args()

    conn = psycopg2.connect(**DSN)
    conn.autocommit = True  # commit each statement so CDC emits it immediately
    cur = conn.cursor()

    start = next_id(cur)
    print(f"Inserting {args.count} row(s) into Postgres customers (starting id={start}) ...")

    inserted_ids = []
    for i in range(args.count):
        rid = start + i
        fn = random.choice(FIRST_NAMES)
        ln = random.choice(LAST_NAMES)
        email = f"{fn.lower()}.{ln.lower()}{rid}@example.com"
        cur.execute(
            "INSERT INTO customers (id, first_name, last_name, email) "
            "VALUES (%s, %s, %s, %s)",
            (rid, fn, ln, email),
        )
        inserted_ids.append(rid)
        print(f"  INSERT id={rid:<5} {fn} {ln} <{email}>")
        if args.interval:
            time.sleep(args.interval)

    if args.update and inserted_ids:
        upd, dele = inserted_ids[0], inserted_ids[-1]
        cur.execute("UPDATE customers SET email=%s WHERE id=%s",
                    (f"updated.{upd}@example.com", upd))
        print(f"  UPDATE id={upd} -> new email")
        cur.execute("DELETE FROM customers WHERE id=%s", (dele,))
        print(f"  DELETE id={dele}")

    cur.close()
    conn.close()
    print("Done. Debezium will stream these to Oracle CUSTOMERS within a second or two.")


if __name__ == "__main__":
    main()
