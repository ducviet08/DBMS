from pathlib import Path
from datetime import datetime
from decimal import Decimal
from getpass import getpass
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
import time
import threading
import statistics

from pymongo import MongoClient
import mysql.connector


BASE_DIR = Path(__file__).resolve().parent.parent
OUTPUT_FILE = BASE_DIR / "results" / "raw" / "experiment_3_concurrent_write.csv"

MONGO_URI = "mongodb://127.0.0.1:27017/?replicaSet=rs0"
DATABASE = "dbms_experiment"

ACCOUNT_ID = "A"
INITIAL_BALANCE = 10000
INCREMENT = 10
CLIENT_LEVELS = [2, 5, 10, 20, 50, 100]
REPEATS = 5

start_barrier = None


def reset_mongodb():
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        result = client[DATABASE]["accounts"].update_one(
            {"account_id": ACCOUNT_ID},
            {"$set": {"balance": INITIAL_BALANCE}}
        )
        if result.matched_count != 1:
            raise RuntimeError("MongoDB account A does not exist.")
    finally:
        client.close()


def reset_mysql(password):
    connection = mysql.connector.connect(
        host="127.0.0.1",
        port=3306,
        user="root",
        password=password,
        database=DATABASE,
        autocommit=True,
        connection_timeout=10
    )
    try:
        cursor = connection.cursor()
        cursor.execute(
            "UPDATE accounts SET balance = %s WHERE account_id = %s",
            (INITIAL_BALANCE, ACCOUNT_ID)
        )
        cursor.execute(
            "SELECT account_id FROM accounts WHERE account_id = %s",
            (ACCOUNT_ID,)
        )
        if cursor.fetchone() is None:
            raise RuntimeError("MySQL account A does not exist.")
        cursor.close()
    finally:
        connection.close()


def mongo_worker(worker_id):
    global start_barrier
    client = None

    try:
        client = MongoClient(
            MONGO_URI,
            serverSelectionTimeoutMS=10000,
            maxPoolSize=1
        )
        collection = client[DATABASE]["accounts"]

        # Ensure connection is established before synchronized start.
        client.admin.command("ping")
        start_barrier.wait()

        started = time.perf_counter()
        result = collection.update_one(
            {"account_id": ACCOUNT_ID},
            {"$inc": {"balance": INCREMENT}}
        )
        latency_ms = (time.perf_counter() - started) * 1000

        success = result.matched_count == 1 and result.modified_count == 1

        return {
            "worker_id": worker_id,
            "success": success,
            "latency_ms": latency_ms,
            "error": ""
        }

    except Exception as exc:
        return {
            "worker_id": worker_id,
            "success": False,
            "latency_ms": None,
            "error": repr(exc)
        }
    finally:
        if client is not None:
            client.close()


def mysql_worker(worker_id, password):
    global start_barrier
    connection = None

    try:
        connection = mysql.connector.connect(
            host="127.0.0.1",
            port=3306,
            user="root",
            password=password,
            database=DATABASE,
            autocommit=True,
            connection_timeout=10
        )
        cursor = connection.cursor()

        # Establish the connection before synchronized start.
        cursor.execute("SELECT 1")
        cursor.fetchone()
        start_barrier.wait()

        started = time.perf_counter()
        cursor.execute(
            """
            UPDATE accounts
            SET balance = balance + %s
            WHERE account_id = %s
            """,
            (INCREMENT, ACCOUNT_ID)
        )
        latency_ms = (time.perf_counter() - started) * 1000

        success = cursor.rowcount == 1

        return {
            "worker_id": worker_id,
            "success": success,
            "latency_ms": latency_ms,
            "error": ""
        }

    except Exception as exc:
        return {
            "worker_id": worker_id,
            "success": False,
            "latency_ms": None,
            "error": repr(exc)
        }
    finally:
        if connection is not None and connection.is_connected():
            connection.close()


def read_mongodb_balance():
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        doc = client[DATABASE]["accounts"].find_one(
            {"account_id": ACCOUNT_ID},
            {"_id": 0, "balance": 1}
        )
        return doc["balance"] if doc else None
    finally:
        client.close()


def read_mysql_balance(password):
    connection = mysql.connector.connect(
        host="127.0.0.1",
        port=3306,
        user="root",
        password=password,
        database=DATABASE
    )
    try:
        cursor = connection.cursor()
        cursor.execute(
            "SELECT balance FROM accounts WHERE account_id = %s",
            (ACCOUNT_ID,)
        )
        row = cursor.fetchone()
        cursor.close()
        return Decimal(row[0]) if row else None
    finally:
        connection.close()


def percentile_95(values):
    if not values:
        return None
    ordered = sorted(values)
    index = max(0, int(0.95 * len(ordered) + 0.999999) - 1)
    return ordered[index]


def run_round(dbms, clients, repeat, password):
    global start_barrier

    if dbms == "MongoDB":
        reset_mongodb()
    else:
        reset_mysql(password)

    # Main thread joins the barrier so timing starts only after
    # all workers have established their database connections.
    start_barrier = threading.Barrier(clients + 1, timeout=30)
    results = []

    with ThreadPoolExecutor(max_workers=clients) as executor:
        if dbms == "MongoDB":
            futures = [
                executor.submit(mongo_worker, i)
                for i in range(1, clients + 1)
            ]
        else:
            futures = [
                executor.submit(mysql_worker, i, password)
                for i in range(1, clients + 1)
            ]

        # Wait until all workers are ready, then start the timer.
        start_barrier.wait()
        started = time.perf_counter()

        for future in as_completed(futures):
            results.append(future.result())

    elapsed_ms = (time.perf_counter() - started) * 1000

    if dbms == "MongoDB":
        final_balance = read_mongodb_balance()
        expected_balance = INITIAL_BALANCE + clients * INCREMENT
        correct_balance = (
            final_balance == expected_balance
            if final_balance is not None else False
        )
    else:
        final_balance = read_mysql_balance(password)
        expected_balance = Decimal(INITIAL_BALANCE + clients * INCREMENT)
        correct_balance = (
            final_balance == expected_balance
            if final_balance is not None else False
        )

    latencies = [
        r["latency_ms"] for r in results
        if r["latency_ms"] is not None
    ]
    success_count = sum(r["success"] for r in results)
    error_count = sum(bool(r["error"]) for r in results)

    errors = " | ".join(
        f"worker {r['worker_id']}: {r['error']}"
        for r in results if r["error"]
    )

    passed = (
        success_count == clients
        and error_count == 0
        and correct_balance
    )

    return {
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "dbms": dbms,
        "clients": clients,
        "repeat": repeat,
        "initial_balance": INITIAL_BALANCE,
        "increment_per_client": INCREMENT,
        "success_count": success_count,
        "error_count": error_count,
        "final_balance": str(final_balance),
        "expected_balance": str(expected_balance),
        "correct_balance": correct_balance,
        "elapsed_ms": round(elapsed_ms, 3),
        "throughput_ops_per_sec": round(
            success_count / (elapsed_ms / 1000), 3
        ) if elapsed_ms > 0 else 0,
        "avg_latency_ms": round(statistics.mean(latencies), 3)
        if latencies else None,
        "p95_latency_ms": round(percentile_95(latencies), 3)
        if latencies else None,
        "passed": passed,
        "errors": errors
    }


def main():
    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

    print("=== EXPERIMENT 3: CONCURRENT WRITE CONTENTION ===")
    print(f"Database: {DATABASE}")
    print(f"Account: {ACCOUNT_ID}")
    print(f"Initial balance: {INITIAL_BALANCE}")
    print(f"Increment per client: {INCREMENT}")
    print(f"Client levels: {CLIENT_LEVELS}")
    print(f"Repeats per level: {REPEATS}")

    password = getpass("Enter MySQL root password: ")

    # Verify both target accounts exist before starting.
    mongo_client = MongoClient(
        MONGO_URI,
        serverSelectionTimeoutMS=5000
    )
    mongo_client.admin.command("ping")
    mongo_doc = mongo_client[DATABASE]["accounts"].find_one(
        {"account_id": ACCOUNT_ID}
    )
    mongo_client.close()

    mysql_connection = mysql.connector.connect(
        host="127.0.0.1",
        port=3306,
        user="root",
        password=password,
        database=DATABASE
    )
    mysql_cursor = mysql_connection.cursor()
    mysql_cursor.execute(
        "SELECT balance FROM accounts WHERE account_id = %s",
        (ACCOUNT_ID,)
    )
    mysql_row = mysql_cursor.fetchone()
    mysql_cursor.close()
    mysql_connection.close()

    if mongo_doc is None or mysql_row is None:
        raise RuntimeError("Account A must exist in both databases.")

    print(f"MongoDB current balance: {mongo_doc['balance']}")
    print(f"MySQL current balance: {mysql_row[0]}")

    rows = []

    for dbms in ("MongoDB", "MySQL"):
        print(f"\n=== {dbms} ===")

        for clients in CLIENT_LEVELS:
            for repeat in range(1, REPEATS + 1):
                result = run_round(dbms, clients, repeat, password)
                rows.append(result)

                print(
                    f"Clients={clients:3d}, Run={repeat}: "
                    f"Success={result['success_count']}, "
                    f"Errors={result['error_count']}, "
                    f"Final={result['final_balance']}, "
                    f"Time={result['elapsed_ms']} ms, "
                    f"Throughput={result['throughput_ops_per_sec']} ops/s, "
                    f"Avg latency={result['avg_latency_ms']} ms, "
                    f"P95={result['p95_latency_ms']} ms, "
                    f"PASS={result['passed']}"
                )

                if result["errors"]:
                    print("Errors:", result["errors"])

    fieldnames = list(rows[0].keys())
    with OUTPUT_FILE.open(
        "w",
        newline="",
        encoding="utf-8-sig"
    ) as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    passed = sum(row["passed"] for row in rows)

    print("\n=== SUMMARY ===")
    print(f"Total rounds: {len(rows)}")
    print(f"Passed: {passed}")
    print(f"Failed: {len(rows) - passed}")
    print(f"CSV saved to: {OUTPUT_FILE}")

    if passed != len(rows):
        raise SystemExit(
            "Some rounds FAILED. Inspect errors and CSV before conclusions."
        )


if __name__ == "__main__":
    main()

