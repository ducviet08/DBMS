from pathlib import Path
from datetime import datetime
from decimal import Decimal
from getpass import getpass
import csv
import time

from pymongo import MongoClient
import mysql.connector


BASE_DIR = Path(__file__).resolve().parent.parent
OUTPUT_FILE = BASE_DIR / "results" / "raw" / "experiment_1_atomicity.csv"

MONGO_URI = "mongodb://127.0.0.1:27017/?replicaSet=rs0"
DATABASE = "dbms_experiment"

INITIAL_A = 10000
INITIAL_B = 5000
TRANSFER = 500
REPEATS = 5


def reset_mongodb(collection):
    collection.delete_many({})
    collection.insert_many([
        {"account_id": "A", "balance": INITIAL_A},
        {"account_id": "B", "balance": INITIAL_B},
    ])


def reset_mysql(connection):
    cursor = connection.cursor()
    cursor.execute("DELETE FROM accounts")
    cursor.executemany(
        "INSERT INTO accounts (account_id, balance) VALUES (%s, %s)",
        [("A", INITIAL_A), ("B", INITIAL_B)]
    )
    connection.commit()
    cursor.close()


def read_mongodb(collection):
    docs = {
        doc["account_id"]: doc["balance"]
        for doc in collection.find({})
    }
    return docs.get("A"), docs.get("B")


def read_mysql(connection):
    cursor = connection.cursor()
    cursor.execute(
        "SELECT account_id, balance FROM accounts"
    )
    docs = dict(cursor.fetchall())
    cursor.close()
    return float(docs["A"]), float(docs["B"])


def run_mongodb(collection, scenario):
    reset_mongodb(collection)
    client = collection.database.client
    started = time.perf_counter()
    status = "UNKNOWN"
    error = ""

    with client.start_session() as session:
        try:
            session.start_transaction()

            collection.update_one(
                {"account_id": "A"},
                {"$inc": {"balance": -TRANSFER}},
                session=session
            )

            if scenario == "ABORT":
                raise RuntimeError("Injected failure after debit")

            collection.update_one(
                {"account_id": "B"},
                {"$inc": {"balance": TRANSFER}},
                session=session
            )

            session.commit_transaction()
            status = "COMMITTED"

        except Exception as exc:
            if session.in_transaction:
                session.abort_transaction()
            status = "ABORTED"
            error = str(exc)

    elapsed = (time.perf_counter() - started) * 1000
    balance_a, balance_b = read_mongodb(collection)

    return balance_a, balance_b, elapsed, status, error


def run_mysql(connection, scenario):
    reset_mysql(connection)
    started = time.perf_counter()
    status = "UNKNOWN"
    error = ""
    cursor = connection.cursor()

    try:
        connection.start_transaction()

        cursor.execute(
            "UPDATE accounts SET balance = balance - %s "
            "WHERE account_id = 'A'",
            (TRANSFER,)
        )

        if scenario == "ABORT":
            raise RuntimeError("Injected failure after debit")

        cursor.execute(
            "UPDATE accounts SET balance = balance + %s "
            "WHERE account_id = 'B'",
            (TRANSFER,)
        )

        connection.commit()
        status = "COMMITTED"

    except Exception as exc:
        connection.rollback()
        status = "ROLLED_BACK"
        error = str(exc)

    finally:
        cursor.close()

    elapsed = (time.perf_counter() - started) * 1000
    balance_a, balance_b = read_mysql(connection)

    return balance_a, balance_b, elapsed, status, error


def make_record(dbms, scenario, repeat, result):
    balance_a, balance_b, elapsed, status, error = result
    total = balance_a + balance_b

    if scenario == "COMMIT":
        expected_a = INITIAL_A - TRANSFER
        expected_b = INITIAL_B + TRANSFER
        expected_status = "COMMITTED"
    else:
        expected_a = INITIAL_A
        expected_b = INITIAL_B
        expected_status = (
            "ABORTED" if dbms == "MongoDB" else "ROLLED_BACK"
        )

    invariant = (
        balance_a == expected_a
        and balance_b == expected_b
        and total == INITIAL_A + INITIAL_B
        and status == expected_status
    )

    return {
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "dbms": dbms,
        "scenario": scenario,
        "repeat": repeat,
        "balance_A": balance_a,
        "balance_B": balance_b,
        "total_balance": total,
        "elapsed_ms": round(elapsed, 3),
        "transaction_status": status,
        "invariant_passed": invariant,
        "error": error,
    }


def main():
    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

    print("=== EXPERIMENT 1: TRANSACTION ATOMICITY ===")
    print("MongoDB:", MONGO_URI)
    print("MySQL: 127.0.0.1:3306")
    print("Database:", DATABASE)

    password = getpass("Enter MySQL root password: ")

    mongo_client = MongoClient(
        MONGO_URI,
        serverSelectionTimeoutMS=5000
    )
    mongo_client.admin.command("ping")
    mongo_collection = mongo_client[DATABASE]["accounts"]

    mysql_connection = mysql.connector.connect(
        host="127.0.0.1",
        port=3306,
        user="root",
        password=password,
        database=DATABASE
    )

    rows = []

    try:
        for dbms, scenarios in [
            ("MongoDB", ["COMMIT", "ABORT"]),
            ("MySQL", ["COMMIT", "ROLLBACK"]),
        ]:
            for scenario in scenarios:
                normalized_scenario = (
                    "ABORT" if scenario in ("ABORT", "ROLLBACK") else "COMMIT"
                )

                print(f"\n{dbms} - {scenario}")

                for repeat in range(1, REPEATS + 1):
                    if dbms == "MongoDB":
                        result = run_mongodb(
                            mongo_collection,
                            normalized_scenario
                        )
                    else:
                        result = run_mysql(
                            mysql_connection,
                            normalized_scenario
                        )

                    record = make_record(
                        dbms,
                        normalized_scenario,
                        repeat,
                        result
                    )
                    rows.append(record)

                    print(
                        f"Run {repeat}: "
                        f"A={record['balance_A']}, "
                        f"B={record['balance_B']}, "
                        f"Total={record['total_balance']}, "
                        f"Status={record['transaction_status']}, "
                        f"PASS={record['invariant_passed']}"
                    )

    finally:
        mysql_connection.close()
        mongo_client.close()

    fieldnames = list(rows[0].keys())

    with OUTPUT_FILE.open(
        "w",
        newline="",
        encoding="utf-8-sig"
    ) as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    passed = sum(row["invariant_passed"] for row in rows)

    print("\n=== SUMMARY ===")
    print(f"Total runs: {len(rows)}")
    print(f"Passed: {passed}")
    print(f"Failed: {len(rows) - passed}")
    print(f"CSV saved to: {OUTPUT_FILE}")

    if passed != len(rows):
        raise SystemExit("Some experiment runs FAILED. Please inspect the CSV.")


if __name__ == "__main__":
    main()
