import os
import csv
import time
import random
import threading
import statistics
from getpass import getpass
from datetime import datetime

from pymongo import MongoClient
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern
from pymongo.read_preferences import ReadPreference
from pymongo.errors import PyMongoError

import mysql.connector
from mysql.connector import Error as MySQLError


MONGO_URI = "mongodb://127.0.0.1:27017/?replicaSet=rs0"
MONGO_DB = "dbms_experiment"
MONGO_COLLECTION = "inventory_olist"

MYSQL_CONFIG = {
    "host": "127.0.0.1",
    "user": "root",
    "database": "dbms_write_skew"
}
MYSQL_TABLE = "inventory_olist"

TARGET_PRODUCT_ID = "00066f42aeeb9f3007548bb9d3f33c38"

INITIAL_STOCK = 10000
INCREMENT = 100

CONCURRENCY_LEVELS = [2, 5, 10, 20, 50, 100]
REPEATS = 5
MAX_RETRIES = 50
BARRIER_TIMEOUT = 120

RAW_DIR = os.path.join("results", "raw")
TRANSACTION_FILE = os.path.join(
    RAW_DIR, "experiment_5b_transactions.csv"
)
SUMMARY_FILE = os.path.join(
    RAW_DIR, "experiment_5b_summary.csv"
)



def backoff(retry_number):
    delay = min(0.005 * (2 ** min(retry_number, 6)), 0.2)
    time.sleep(random.uniform(0, delay))


def reset_mongodb(collection):
    result = collection.update_one(
        {"product_id": TARGET_PRODUCT_ID},
        {"$set": {"stock_quantity": INITIAL_STOCK}}
    )
    if result.matched_count != 1:
        raise RuntimeError("MongoDB target product not found.")


def reset_mysql(password):
    conn = mysql.connector.connect(
        **{**MYSQL_CONFIG, "password": password}
    )
    cursor = conn.cursor()

    try:
        cursor.execute(
            f"SELECT product_id FROM {MYSQL_TABLE} "
            "WHERE product_id = %s",
            (TARGET_PRODUCT_ID,)
        )

        if cursor.fetchone() is None:
            raise RuntimeError("MySQL target product not found.")

        cursor.execute(
            f"UPDATE {MYSQL_TABLE} "
            "SET stock_quantity = %s WHERE product_id = %s",
            (INITIAL_STOCK, TARGET_PRODUCT_ID)
        )

        conn.commit()

    finally:
        cursor.close()
        conn.close()


def mongo_worker(client, barrier, worker_id, concurrency, repeat):
    collection = client[MONGO_DB][MONGO_COLLECTION]

    attempts = 0
    aborts = 0
    retries = 0
    write_commit_ms = 0.0
    status = "ERROR"
    error_message = ""

    worker_start = time.perf_counter()

    try:
        with client.start_session() as session:

            while attempts <= MAX_RETRIES:
                attempts += 1

                try:
                    session.start_transaction(
                        read_concern=ReadConcern("snapshot"),
                        write_concern=WriteConcern("majority"),
                        read_preference=ReadPreference.PRIMARY
                    )

                    document = collection.find_one(
                        {"product_id": TARGET_PRODUCT_ID},
                        session=session
                    )

                    if document is None:
                        raise RuntimeError("Target product not found.")

                    if attempts == 1:
                        barrier.wait(timeout=BARRIER_TIMEOUT)

                    operation_start = time.perf_counter()

                    collection.update_one(
                        {"product_id": TARGET_PRODUCT_ID},
                        {"$inc": {"stock_quantity": INCREMENT}},
                        session=session
                    )

                    # Retry commit only for an unknown commit result.
                    commit_attempts = 0
                    while True:
                        commit_attempts += 1
                        try:
                            session.commit_transaction()
                            break
                        except PyMongoError as commit_error:
                            if (
                                commit_error.has_error_label(
                                    "UnknownTransactionCommitResult"
                                )
                                and commit_attempts < 10
                            ):
                                continue
                            raise

                    write_commit_ms += (
                        time.perf_counter() - operation_start
                    ) * 1000

                    status = "COMMIT"
                    break

                except PyMongoError as error:
                    try:
                        if session.in_transaction:
                            session.abort_transaction()
                    except PyMongoError:
                        pass

                    if error.has_error_label("TransientTransactionError"):
                        aborts += 1

                        if attempts <= MAX_RETRIES:
                            retries += 1
                            backoff(retries)
                            continue

                    error_message = str(error)
                    status = "ERROR"
                    break

                except Exception as error:
                    try:
                        if session.in_transaction:
                            session.abort_transaction()
                    except PyMongoError:
                        pass

                    error_message = str(error)
                    status = "ERROR"
                    break

    except Exception as error:
        error_message = str(error)
        status = "ERROR"

    return {
        "dbms": "MongoDB",
        "concurrency": concurrency,
        "repeat": repeat,
        "worker_id": worker_id,
        "status": status,
        "attempts": attempts,
        "aborts": aborts,
        "retries": retries,
        "write_commit_ms": write_commit_ms,
        "worker_elapsed_ms": (
            time.perf_counter() - worker_start
        ) * 1000,
        "error": error_message
    }


def mysql_worker(barrier, worker_id, concurrency, repeat, password):
    config = dict(MYSQL_CONFIG)
    config["password"] = password

    attempts = 0
    aborts = 0
    retries = 0
    write_commit_ms = 0.0
    status = "ERROR"
    error_message = ""

    worker_start = time.perf_counter()
    conn = None
    cursor = None

    try:
        conn = mysql.connector.connect(**config)
        conn.autocommit = False
        cursor = conn.cursor()

        while attempts <= MAX_RETRIES:
            attempts += 1

            try:
                conn.start_transaction(
                    isolation_level="REPEATABLE READ"
                )

                cursor.execute(
                    f"SELECT stock_quantity FROM {MYSQL_TABLE} "
                    "WHERE product_id = %s",
                    (TARGET_PRODUCT_ID,)
                )

                row = cursor.fetchone()
                if row is None:
                    raise RuntimeError("Target product not found.")

                if attempts == 1:
                    barrier.wait(timeout=BARRIER_TIMEOUT)

                operation_start = time.perf_counter()

                cursor.execute(
                    f"UPDATE {MYSQL_TABLE} "
                    "SET stock_quantity = stock_quantity + %s "
                    "WHERE product_id = %s",
                    (INCREMENT, TARGET_PRODUCT_ID)
                )

                conn.commit()

                write_commit_ms += (
                    time.perf_counter() - operation_start
                ) * 1000

                status = "COMMIT"
                break

            except MySQLError as error:
                conn.rollback()
                aborts += 1

                # InnoDB deadlock and lock-wait timeout.
                if (
                    error.errno in (1205, 1213)
                    and attempts <= MAX_RETRIES
                ):
                    retries += 1
                    backoff(retries)
                    continue

                error_message = str(error)
                status = "ERROR"
                break

            except Exception as error:
                conn.rollback()
                error_message = str(error)
                status = "ERROR"
                break

    except Exception as error:
        error_message = str(error)
        status = "ERROR"

    finally:
        if cursor is not None:
            cursor.close()
        if conn is not None:
            conn.close()

    return {
        "dbms": "MySQL",
        "concurrency": concurrency,
        "repeat": repeat,
        "worker_id": worker_id,
        "status": status,
        "attempts": attempts,
        "aborts": aborts,
        "retries": retries,
        "write_commit_ms": write_commit_ms,
        "worker_elapsed_ms": (
            time.perf_counter() - worker_start
        ) * 1000,
        "error": error_message
    }


def run_workload(dbms, concurrency, repeat, client=None,
                 password=None, verbose=True):

    if dbms == "MongoDB":
        collection = client[MONGO_DB][MONGO_COLLECTION]
        reset_mongodb(collection)
    else:
        reset_mysql(password)

    barrier = threading.Barrier(concurrency)
    results = []
    results_lock = threading.Lock()
    threads = []

    def run_worker(worker_id):
        if dbms == "MongoDB":
            result = mongo_worker(
                client, barrier, worker_id, concurrency, repeat
            )
        else:
            result = mysql_worker(
                barrier, worker_id, concurrency, repeat, password
            )

        with results_lock:
            results.append(result)

    workload_start = time.perf_counter()

    for worker_id in range(concurrency):
        thread = threading.Thread(
            target=run_worker,
            args=(worker_id,)
        )
        threads.append(thread)
        thread.start()

    for thread in threads:
        thread.join()

    wall_ms = (time.perf_counter() - workload_start) * 1000

    if dbms == "MongoDB":
        final_document = collection.find_one(
            {"product_id": TARGET_PRODUCT_ID},
            {"_id": 0, "stock_quantity": 1}
        )
        final_stock = final_document["stock_quantity"]
    else:
        conn = mysql.connector.connect(
            **{**MYSQL_CONFIG, "password": password}
        )
        cursor = conn.cursor()
        cursor.execute(
            f"SELECT stock_quantity FROM {MYSQL_TABLE} "
            "WHERE product_id = %s",
            (TARGET_PRODUCT_ID,)
        )
        final_stock = cursor.fetchone()[0]
        cursor.close()
        conn.close()

    commits = sum(r["status"] == "COMMIT" for r in results)
    aborts = sum(r["aborts"] for r in results)
    retries = sum(r["retries"] for r in results)

    expected_stock = INITIAL_STOCK + concurrency * INCREMENT
    correct = (
        len(results) == concurrency
        and commits == concurrency
        and final_stock == expected_stock
    )

    successful_latencies = [
        r["write_commit_ms"]
        for r in results
        if r["status"] == "COMMIT"
    ]

    median_latency = (
        statistics.median(successful_latencies)
        if successful_latencies else 0
    )

    summary = {
        "dbms": dbms,
        "concurrency": concurrency,
        "repeat": repeat,
        "transactions": len(results),
        "commits": commits,
        "aborts": aborts,
        "retries": retries,
        "expected_stock": expected_stock,
        "final_stock": final_stock,
        "correct": correct,
        "median_write_commit_ms": median_latency,
        "workload_wall_ms": wall_ms
    }

    for result in results:
        result["expected_stock"] = expected_stock
        result["final_stock"] = final_stock
        result["correct"] = correct

    if verbose:
        print(
            f"{dbms} | Clients={concurrency} | Run={repeat}/{REPEATS} "
            f"| commits={commits}/{concurrency} "
            f"| aborts={aborts} | retries={retries} "
            f"| stock={final_stock}/{expected_stock} "
            f"| correct={correct} "
            f"| median_write_commit={median_latency:.3f} ms "
            f"| wall={wall_ms:.3f} ms"
        )

    errors = [r["error"] for r in results if r["error"]]
    for error in errors[:3]:
        print("  ERROR:", error[:500])

    return results, summary


def main():
    os.makedirs(RAW_DIR, exist_ok=True)
    password = getpass("MySQL password: ")

    client = MongoClient(MONGO_URI)
    client.admin.command("ping")

    transaction_rows = []
    summary_rows = []

    try:
        for concurrency in CONCURRENCY_LEVELS:
            for repeat in range(1, REPEATS + 1):

                for dbms in ("MongoDB", "MySQL"):
                    results, summary = run_workload(
                        dbms,
                        concurrency,
                        repeat,
                        client=client,
                        password=password
                    )

                    transaction_rows.extend(results)
                    summary_rows.append(summary)

    finally:
        client.close()

    transaction_fields = [
        "dbms", "concurrency", "repeat", "worker_id",
        "status", "attempts", "aborts", "retries",
        "write_commit_ms", "worker_elapsed_ms",
        "expected_stock", "final_stock", "correct", "error"
    ]

    summary_fields = [
        "dbms", "concurrency", "repeat", "transactions",
        "commits", "aborts", "retries", "expected_stock",
        "final_stock", "correct", "median_write_commit_ms",
        "workload_wall_ms"
    ]

    with open(TRANSACTION_FILE, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=transaction_fields)
        writer.writeheader()
        writer.writerows(transaction_rows)

    with open(SUMMARY_FILE, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=summary_fields)
        writer.writeheader()
        writer.writerows(summary_rows)

    print("\n=== EXPERIMENT 5B COMPLETED ===")
    print("Transaction results:", TRANSACTION_FILE)
    print("Run summaries:", SUMMARY_FILE)
    print("Total transaction records:", len(transaction_rows))
    print("Total workload runs:", len(summary_rows))


if __name__ == "__main__":
    main()
