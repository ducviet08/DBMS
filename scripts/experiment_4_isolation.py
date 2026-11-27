
import csv
import os
import threading
import time
from datetime import datetime

import mysql.connector
from pymongo import MongoClient
from pymongo.read_concern import ReadConcern


# =========================
# CONFIGURATION
# =========================

MONGO_URI = "mongodb://127.0.0.1:27017/?replicaSet=rs0"
DATABASE_NAME = "dbms_experiment"

MYSQL_CONFIG = {
    "host": "127.0.0.1",
    "user": "root",
    "password": None,
    "database": DATABASE_NAME,
}

ACCOUNT_A = "A"
ACCOUNT_B = "B"

INITIAL_A = 10000
INITIAL_B = 5000
TRANSFER_AMOUNT = 500

REPEATS = 5

OUTPUT_FILE = os.path.join(
    "results", "raw", "experiment_4_isolation.csv"
)


# =========================
# COMMON HELPERS
# =========================

def reset_mongodb():
    client = MongoClient(MONGO_URI)
    db = client[DATABASE_NAME]

    db.accounts.update_one(
        {"account_id": ACCOUNT_A},
        {"$set": {"balance": INITIAL_A}},
        upsert=True,
    )
    db.accounts.update_one(
        {"account_id": ACCOUNT_B},
        {"$set": {"balance": INITIAL_B}},
        upsert=True,
    )

    client.close()


def reset_mysql(password):
    conn = mysql.connector.connect(
        host=MYSQL_CONFIG["host"],
        user=MYSQL_CONFIG["user"],
        password=password,
        database=DATABASE_NAME,
    )

    cursor = conn.cursor()
    cursor.execute(
        "UPDATE accounts SET balance = %s WHERE account_id = %s",
        (INITIAL_A, ACCOUNT_A),
    )
    cursor.execute(
        "UPDATE accounts SET balance = %s WHERE account_id = %s",
        (INITIAL_B, ACCOUNT_B),
    )

    if cursor.rowcount < 0:
        raise RuntimeError("Unexpected MySQL update result.")

    conn.commit()
    cursor.close()
    conn.close()


def evaluate_result(reader_a, reader_b):
    reader_total = reader_a + reader_b
    passed = (
        reader_a == INITIAL_A
        and reader_b == INITIAL_B
        and reader_total == INITIAL_A + INITIAL_B
    )
    return reader_total, passed


# =========================
# MONGODB EXPERIMENT
# =========================

def run_mongodb(repeat):
    reset_mongodb()

    writer_done_debit = threading.Event()
    reader_done = threading.Event()

    result = {}
    errors = []

    def writer():
        client = MongoClient(MONGO_URI)
        session = client.start_session()

        try:
            session.start_transaction()

            client[DATABASE_NAME].accounts.update_one(
                {"account_id": ACCOUNT_A},
                {"$inc": {"balance": -TRANSFER_AMOUNT}},
                session=session,
            )

            writer_done_debit.set()

            if not reader_done.wait(timeout=15):
                raise TimeoutError("Reader did not finish in time.")

            client[DATABASE_NAME].accounts.update_one(
                {"account_id": ACCOUNT_B},
                {"$inc": {"balance": TRANSFER_AMOUNT}},
                session=session,
            )

            session.commit_transaction()

        except Exception as exc:
            errors.append(f"MongoDB writer: {exc}")
            if session.in_transaction:
                session.abort_transaction()
        finally:
            session.end_session()
            client.close()

    def reader():
        if not writer_done_debit.wait(timeout=15):
            errors.append("MongoDB reader: writer timeout.")
            reader_done.set()
            return

        client = MongoClient(MONGO_URI)
        session = client.start_session()

        try:
            session.start_transaction(
                read_concern=ReadConcern("snapshot")
            )

            a = client[DATABASE_NAME].accounts.find_one(
                {"account_id": ACCOUNT_A},
                session=session,
            )
            b = client[DATABASE_NAME].accounts.find_one(
                {"account_id": ACCOUNT_B},
                session=session,
            )

            result["reader_a"] = a["balance"]
            result["reader_b"] = b["balance"]

            session.commit_transaction()

        except Exception as exc:
            errors.append(f"MongoDB reader: {exc}")
            if session.in_transaction:
                session.abort_transaction()
        finally:
            session.end_session()
            client.close()
            reader_done.set()

    start = time.perf_counter()

    t1 = threading.Thread(target=writer)
    t2 = threading.Thread(target=reader)

    t1.start()
    t2.start()

    t1.join(timeout=20)
    t2.join(timeout=20)

    elapsed_ms = (time.perf_counter() - start) * 1000

    if t1.is_alive() or t2.is_alive():
        errors.append("MongoDB thread timeout.")

    return build_record(
        "MongoDB", repeat, result, errors, elapsed_ms
    )


# =========================
# MYSQL EXPERIMENT
# =========================

def run_mysql(repeat, password):
    reset_mysql(password)

    writer_done_debit = threading.Event()
    reader_done = threading.Event()

    result = {}
    errors = []

    def writer():
        conn = mysql.connector.connect(
            host=MYSQL_CONFIG["host"],
            user=MYSQL_CONFIG["user"],
            password=password,
            database=DATABASE_NAME,
        )
        cursor = conn.cursor()

        try:
            conn.start_transaction()

            cursor.execute(
                "UPDATE accounts SET balance = balance - %s "
                "WHERE account_id = %s",
                (TRANSFER_AMOUNT, ACCOUNT_A),
            )

            writer_done_debit.set()

            if not reader_done.wait(timeout=15):
                raise TimeoutError("Reader did not finish in time.")

            cursor.execute(
                "UPDATE accounts SET balance = balance + %s "
                "WHERE account_id = %s",
                (TRANSFER_AMOUNT, ACCOUNT_B),
            )

            conn.commit()

        except Exception as exc:
            errors.append(f"MySQL writer: {exc}")
            conn.rollback()
        finally:
            cursor.close()
            conn.close()

    def reader():
        if not writer_done_debit.wait(timeout=15):
            errors.append("MySQL reader: writer timeout.")
            reader_done.set()
            return

        conn = mysql.connector.connect(
            host=MYSQL_CONFIG["host"],
            user=MYSQL_CONFIG["user"],
            password=password,
            database=DATABASE_NAME,
        )
        cursor = conn.cursor()

        try:
            conn.start_transaction(
                isolation_level="REPEATABLE READ"
            )

            cursor.execute(
                "SELECT balance FROM accounts WHERE account_id = %s",
                (ACCOUNT_A,),
            )
            a = cursor.fetchone()[0]

            cursor.execute(
                "SELECT balance FROM accounts WHERE account_id = %s",
                (ACCOUNT_B,),
            )
            b = cursor.fetchone()[0]

            result["reader_a"] = a
            result["reader_b"] = b

            conn.commit()

        except Exception as exc:
            errors.append(f"MySQL reader: {exc}")
            conn.rollback()
        finally:
            cursor.close()
            conn.close()
            reader_done.set()

    start = time.perf_counter()

    t1 = threading.Thread(target=writer)
    t2 = threading.Thread(target=reader)

    t1.start()
    t2.start()

    t1.join(timeout=20)
    t2.join(timeout=20)

    elapsed_ms = (time.perf_counter() - start) * 1000

    if t1.is_alive() or t2.is_alive():
        errors.append("MySQL thread timeout.")

    return build_record(
        "MySQL", repeat, result, errors, elapsed_ms
    )


# =========================
# RESULT HANDLING
# =========================

def build_record(dbms, repeat, result, errors, elapsed_ms):
    reader_a = result.get("reader_a")
    reader_b = result.get("reader_b")

    if reader_a is not None and reader_b is not None:
        reader_total, passed = evaluate_result(
            reader_a, reader_b
        )
    else:
        reader_total = None
        passed = False

    return {
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "dbms": dbms,
        "repeat": repeat,
        "reader_a": reader_a,
        "reader_b": reader_b,
        "reader_total": reader_total,
        "expected_a": INITIAL_A,
        "expected_b": INITIAL_B,
        "elapsed_ms": round(elapsed_ms, 3),
        "passed": passed and not errors,
        "errors": " | ".join(errors),
    }


def main():
    password = input("Enter MySQL root password: ")

    os.makedirs(os.path.dirname(OUTPUT_FILE), exist_ok=True)

    records = []

    print("=== EXPERIMENT 4: DIRTY READ PREVENTION ===")
    print(f"Repeats per DBMS: {REPEATS}")

    for repeat in range(1, REPEATS + 1):
        for runner, args in [
            (run_mongodb, (repeat,)),
            (run_mysql, (repeat, password)),
        ]:
            record = runner(*args)
            records.append(record)

            print(
                f"{record['dbms']} | Run {repeat} | "
                f"A={record['reader_a']} | "
                f"B={record['reader_b']} | "
                f"Total={record['reader_total']} | "
                f"Passed={record['passed']}"
            )

            if record["errors"]:
                print("Errors:", record["errors"])

    with open(
        OUTPUT_FILE, "w", newline="", encoding="utf-8"
    ) as file:
        writer = csv.DictWriter(
            file, fieldnames=records[0].keys()
        )
        writer.writeheader()
        writer.writerows(records)

    passed = sum(record["passed"] for record in records)

    print("\n=== SUMMARY ===")
    print(f"Total runs: {len(records)}")
    print(f"Passed: {passed}")
    print(f"Failed: {len(records) - passed}")
    print(f"CSV saved to: {OUTPUT_FILE}")


if __name__ == "__main__":
    main()
