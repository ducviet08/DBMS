from pathlib import Path
from datetime import datetime
from getpass import getpass
from concurrent.futures import ThreadPoolExecutor, as_completed
import csv
import time
import threading

from pymongo import MongoClient
import mysql.connector


BASE_DIR = Path(__file__).resolve().parent.parent
OUTPUT_FILE = BASE_DIR / "results" / "raw" / "experiment_2_concurrent_update.csv"

MONGO_URI = "mongodb://127.0.0.1:27017/?replicaSet=rs0"
DATABASE = "dbms_experiment"

PRODUCT_ID = 999999
INITIAL_STOCK = 10
CLIENTS = 20
REPEATS = 5
MAX_WORKERS = 20

# Barrier makes all worker threads begin their purchase attempt together.
start_barrier = None
barrier_lock = threading.Lock()


def reset_mongodb(collection):
    collection.update_one(
        {"product_id": PRODUCT_ID},
        {"$set": {"stock": INITIAL_STOCK}},
        upsert=True
    )


def reset_mysql(connection):
    cursor = connection.cursor()
    cursor.execute(
        """
        INSERT INTO products (product_id, stock)
        VALUES (%s, %s)
        ON DUPLICATE KEY UPDATE stock = VALUES(stock)
        """,
        (PRODUCT_ID, INITIAL_STOCK)
    )
    connection.commit()
    cursor.close()

def mongo_worker(worker_id):
    global start_barrier

    client = MongoClient(
        MONGO_URI,
        serverSelectionTimeoutMS=5000,
        maxPoolSize=MAX_WORKERS
    )

    try:
        collection = client[DATABASE]["products"]

        start_barrier.wait()

        result = collection.update_one(
            {
                "product_id": PRODUCT_ID,
                "stock": {"$gte": 1}
            },
            {
                "$inc": {"stock": -1}
            }
        )

        return {
            "worker_id": worker_id,
            "success": result.modified_count == 1,
            "error": ""
        }

    except Exception as exc:
        return {
            "worker_id": worker_id,
            "success": False,
            "error": str(exc)
        }

    finally:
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

        start_barrier.wait()

        cursor.execute(
            """
            UPDATE products
            SET stock = stock - 1
            WHERE product_id = %s
              AND stock >= 1
            """,
            (PRODUCT_ID,)
        )

        success = cursor.rowcount == 1
        cursor.close()

        return {
            "worker_id": worker_id,
            "success": success,
            "error": ""
        }

    except Exception as exc:
        return {
            "worker_id": worker_id,
            "success": False,
            "error": str(exc)
        }

    finally:
        if connection is not None and connection.is_connected():
            connection.close()


def read_mongodb_stock():
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        doc = client[DATABASE]["products"].find_one(
            {"product_id": PRODUCT_ID}
        )
        return doc["stock"] if doc else None
    finally:
        client.close()


def read_mysql_stock(password):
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
            "SELECT stock FROM products WHERE product_id = %s",
            (PRODUCT_ID,)
        )
        row = cursor.fetchone()
        cursor.close()
        return row[0] if row else None
    finally:
        connection.close()


def run_round(dbms, password=None):
    global start_barrier

    if dbms == "MongoDB":
        reset_client = MongoClient(MONGO_URI)
        try:
            collection = reset_client[DATABASE]["products"]
            reset_mongodb(collection)
        finally:
            reset_client.close()
    else:
        reset_connection = mysql.connector.connect(
            host="127.0.0.1",
            port=3306,
            user="root",
            password=password,
            database=DATABASE
        )
        try:
            reset_mysql(reset_connection)
        finally:
            reset_connection.close()

    start_barrier = threading.Barrier(CLIENTS, timeout=30)

    started = time.perf_counter()
    results = []

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        if dbms == "MongoDB":
            futures = [
                executor.submit(mongo_worker, i)
                for i in range(1, CLIENTS + 1)
            ]
        else:
            futures = [
                executor.submit(mysql_worker, i, password)
                for i in range(1, CLIENTS + 1)
            ]

        for future in as_completed(futures):
            results.append(future.result())

    elapsed_ms = (time.perf_counter() - started) * 1000

    if dbms == "MongoDB":
        final_stock = read_mongodb_stock()
    else:
        final_stock = read_mysql_stock(password)

    success_count = sum(r["success"] for r in results)
    failure_count = CLIENTS - success_count
    error_count = sum(bool(r["error"]) for r in results)

    # Correctness requires every request to be accounted for,
    # exactly 10 successful purchases, 10 out-of-stock failures,
    # and final stock equal to zero.
    passed = (
        success_count == INITIAL_STOCK
        and failure_count == CLIENTS - INITIAL_STOCK
        and final_stock == 0
        and error_count == 0
        and final_stock >= 0
    )

    errors = " | ".join(
        f"worker {r['worker_id']}: {r['error']}"
        for r in results if r["error"]
    )

    return {
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "dbms": dbms,
        "clients": CLIENTS,
        "initial_stock": INITIAL_STOCK,
        "success_count": success_count,
        "failure_count": failure_count,
        "error_count": error_count,
        "final_stock": final_stock,
        "elapsed_ms": round(elapsed_ms, 3),
        "throughput_requests_per_sec": round(
            CLIENTS / (elapsed_ms / 1000), 3
        ) if elapsed_ms > 0 else 0,
        "negative_stock": final_stock is not None and final_stock < 0,
        "passed": passed,
        "errors": errors
    }


def main():
    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

    print("=== EXPERIMENT 2: CONCURRENT UPDATE ===")
    print(f"Database: {DATABASE}")
    print(f"Product ID: {PRODUCT_ID}")
    print(f"Initial stock: {INITIAL_STOCK}")
    print(f"Concurrent clients: {CLIENTS}")
    print(f"Repeats per DBMS: {REPEATS}")

    password = getpass("Enter MySQL root password: ")

    # Verify both database connections and target records before testing.
    mongo_client = MongoClient(
        MONGO_URI,
        serverSelectionTimeoutMS=5000
    )
    mongo_client.admin.command("ping")
    mongo_doc = mongo_client[DATABASE]["products"].find_one(
        {"product_id": PRODUCT_ID}
    )
    mongo_client.close()

    if not mongo_doc:
        raise RuntimeError("MongoDB product does not exist.")

    mysql_connection = mysql.connector.connect(
        host="127.0.0.1",
        port=3306,
        user="root",
        password=password,
        database=DATABASE
    )
    mysql_cursor = mysql_connection.cursor()
    mysql_cursor.execute(
        "SELECT stock FROM products WHERE product_id = %s",
        (PRODUCT_ID,)
    )
    mysql_row = mysql_cursor.fetchone()
    mysql_cursor.close()
    mysql_connection.close()

    if mysql_row is None:
        raise RuntimeError("MySQL product does not exist.")

    print(f"MongoDB initial stock: {mongo_doc['stock']}")
    print(f"MySQL initial stock: {mysql_row[0]}")

    if mongo_doc["stock"] != INITIAL_STOCK or mysql_row[0] != INITIAL_STOCK:
        raise RuntimeError(
            "Initial stock must be 10 in both databases."
        )

    rows = []

    for dbms in ("MongoDB", "MySQL"):
        print(f"\n=== {dbms} ===")

        for repeat in range(1, REPEATS + 1):
            result = run_round(dbms, password)
            result["repeat"] = repeat
            rows.append(result)

            print(
                f"Run {repeat}: "
                f"Success={result['success_count']}, "
                f"Failure={result['failure_count']}, "
                f"Errors={result['error_count']}, "
                f"Final stock={result['final_stock']}, "
                f"Time={result['elapsed_ms']} ms, "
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
