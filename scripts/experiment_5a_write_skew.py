
import csv
import getpass
import statistics
import threading
import time
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

import mysql.connector
from pymongo import MongoClient
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern
from pymongo.read_preferences import ReadPreference
from pymongo.errors import PyMongoError


ROOT = Path(__file__).resolve().parent.parent
RESULT_DIR = ROOT / "results" / "raw"
RESULT_FILE = RESULT_DIR / "experiment_5a_write_skew.csv"

MONGO_URI = "mongodb://127.0.0.1:27017/?replicaSet=rs0"
MONGO_DB = "dbms_experiment"
MONGO_COLLECTION = "write_skew_doctors"

MYSQL_CONFIG = {
    "host": "127.0.0.1",
    "port": 3306,
    "user": "root",
    "database": "dbms_write_skew",
    "connection_timeout": 10,
}

REPEATS = 20
BARRIER_TIMEOUT = 20


def reset_mongodb(client):
    collection = client[MONGO_DB][MONGO_COLLECTION]

    collection.update_many(
        {},
        {"$set": {"on_duty": True}}
    )

    count = collection.count_documents({})

    if count != 2:
        raise RuntimeError(
            f"MongoDB must contain exactly 2 doctors, found {count}"
        )


def reset_mysql(password):
    conn = mysql.connector.connect(
        **MYSQL_CONFIG,
        password=password,
        autocommit=True
    )

    try:
        cursor = conn.cursor()
        cursor.execute(
            "UPDATE doctors SET on_duty = TRUE"
        )

        cursor.execute("SELECT COUNT(*) FROM doctors")
        count = cursor.fetchone()[0]

        if count != 2:
            raise RuntimeError(
                f"MySQL must contain exactly 2 doctors, found {count}"
            )
    finally:
        conn.close()


def read_mongodb_final_state(client):
    collection = client[MONGO_DB][MONGO_COLLECTION]

    docs = list(
        collection.find(
            {},
            {"_id": 0, "doctor_id": 1, "on_duty": 1}
        ).sort("doctor_id", 1)
    )

    return sum(1 for doc in docs if doc["on_duty"])


def read_mysql_final_state(password):
    conn = mysql.connector.connect(
        **MYSQL_CONFIG,
        password=password
    )

    try:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT COUNT(*) FROM doctors WHERE on_duty = TRUE"
        )
        return cursor.fetchone()[0]
    finally:
        conn.close()


def run_mongodb_transaction(
    client,
    doctor_id,
    barrier,
    results,
    result_lock
):
    started = time.perf_counter()
    session = client.start_session()

    status = "ABORT"
    error_message = ""

    try:
        session.start_transaction(
            read_concern=ReadConcern("snapshot"),
            write_concern=WriteConcern("majority"),
            read_preference=ReadPreference.PRIMARY
        )

        collection = client[MONGO_DB][MONGO_COLLECTION]

        doctors = list(
            collection.find(
                {},
                {"doctor_id": 1, "on_duty": 1},
                session=session
            )
        )

        active_count = sum(
            1 for doctor in doctors if doctor["on_duty"]
        )

        if active_count <= 1:
            raise RuntimeError(
                "Invariant guard: cannot remove the last doctor"
            )

        barrier.wait(timeout=BARRIER_TIMEOUT)

        result = collection.update_one(
            {
                "doctor_id": doctor_id,
                "on_duty": True
            },
            {
                "$set": {"on_duty": False}
            },
            session=session
        )

        if result.modified_count != 1:
            raise RuntimeError(
                f"Expected to update doctor {doctor_id}"
            )

        session.commit_transaction()
        status = "COMMIT"

    except Exception as exc:
        error_message = str(exc)

        try:
            if session.in_transaction:
                session.abort_transaction()
        except Exception:
            pass

        if isinstance(exc, PyMongoError):
            status = "ABORT"
        elif isinstance(exc, threading.BrokenBarrierError):
            status = "ABORT"

    finally:
        latency_ms = (time.perf_counter() - started) * 1000
        session.end_session()

        with result_lock:
            results.append({
                "transaction": doctor_id,
                "status": status,
                "latency_ms": latency_ms,
                "error": error_message
            })


def run_mysql_transaction(
    doctor_id,
    password,
    barrier,
    results,
    result_lock
):
    started = time.perf_counter()

    conn = None
    status = "ABORT"
    error_message = ""

    try:
        conn = mysql.connector.connect(
            **MYSQL_CONFIG,
            password=password,
            autocommit=False
        )

        conn.start_transaction(
            isolation_level="REPEATABLE READ"
        )

        cursor = conn.cursor()

        cursor.execute(
            """
            SELECT doctor_id, on_duty
            FROM doctors
            ORDER BY doctor_id
            """
        )

        doctors = cursor.fetchall()

        active_count = sum(
            1 for _, on_duty in doctors if on_duty
        )

        if active_count <= 1:
            raise RuntimeError(
                "Invariant guard: cannot remove the last doctor"
            )

        barrier.wait(timeout=BARRIER_TIMEOUT)

        cursor.execute(
            """
            UPDATE doctors
            SET on_duty = FALSE
            WHERE doctor_id = %s AND on_duty = TRUE
            """,
            (doctor_id,)
        )

        if cursor.rowcount != 1:
            raise RuntimeError(
                f"Expected to update doctor {doctor_id}"
            )

        conn.commit()
        status = "COMMIT"

    except Exception as exc:
        error_message = str(exc)

        if conn is not None:
            try:
                conn.rollback()
            except Exception:
                pass

        status = "ABORT"

    finally:
        latency_ms = (time.perf_counter() - started) * 1000

        if conn is not None:
            conn.close()

        with result_lock:
            results.append({
                "transaction": doctor_id,
                "status": status,
                "latency_ms": latency_ms,
                "error": error_message
            })


def run_one_mongodb_round(client):
    reset_mongodb(client)

    barrier = threading.Barrier(2)
    results = []
    result_lock = threading.Lock()

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [
            executor.submit(
                run_mongodb_transaction,
                client,
                "A",
                barrier,
                results,
                result_lock
            ),
            executor.submit(
                run_mongodb_transaction,
                client,
                "B",
                barrier,
                results,
                result_lock
            )
        ]

        for future in futures:
            future.result()

    final_on_duty = read_mongodb_final_state(client)

    return results, final_on_duty


def run_one_mysql_round(password):
    reset_mysql(password)

    barrier = threading.Barrier(2)
    results = []
    result_lock = threading.Lock()

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [
            executor.submit(
                run_mysql_transaction,
                "A",
                password,
                barrier,
                results,
                result_lock
            ),
            executor.submit(
                run_mysql_transaction,
                "B",
                password,
                barrier,
                results,
                result_lock
            )
        ]

        for future in futures:
            future.result()

    final_on_duty = read_mysql_final_state(password)

    return results, final_on_duty


def summarize(dbms, all_rows):
    total_transactions = len(all_rows)

    commits = sum(
        row["status"] == "COMMIT" for row in all_rows
    )
    aborts = total_transactions - commits

    latencies = [
        row["latency_ms"] for row in all_rows
    ]

    print(f"\n===== {dbms} SUMMARY =====")
    print(f"Transactions : {total_transactions}")
    print(f"Commits      : {commits}")
    print(f"Aborts       : {aborts}")

    if latencies:
        print(f"Median (ms)  : {statistics.median(latencies):.3f}")
        print(f"Min (ms)     : {min(latencies):.3f}")
        print(f"Max (ms)     : {max(latencies):.3f}")


def main():
    RESULT_DIR.mkdir(parents=True, exist_ok=True)

    mysql_password = getpass.getpass(
        "MySQL root password: "
    )

    mongo_client = MongoClient(
        MONGO_URI,
        serverSelectionTimeoutMS=10000,
        maxPoolSize=10
    )

    try:
        mongo_client.admin.command("ping")

        print("MongoDB connection: OK")
        print("MySQL connection: checking...")

        test_conn = mysql.connector.connect(
            **MYSQL_CONFIG,
            password=mysql_password
        )
        test_conn.close()

        print("MySQL connection: OK")

        all_rows = []

        for dbms in ("MongoDB", "MySQL"):
            print(f"\nRunning {dbms}...")

            for repeat in range(1, REPEATS + 1):
                if dbms == "MongoDB":
                    results, final_on_duty = (
                        run_one_mongodb_round(mongo_client)
                    )
                else:
                    results, final_on_duty = (
                        run_one_mysql_round(mysql_password)
                    )

                commits = sum(
                    row["status"] == "COMMIT"
                    for row in results
                )

                violated = final_on_duty == 0

                print(
                    f"{dbms} | Run {repeat:02d}/{REPEATS} "
                    f"| commits={commits}/2 "
                    f"| final_on_duty={final_on_duty} "
                    f"| invariant_violated={violated}"
                )

                for row in results:
                    all_rows.append({
                        "dbms": dbms,
                        "repeat": repeat,
                        "transaction": row["transaction"],
                        "status": row["status"],
                        "latency_ms": round(
                            row["latency_ms"], 4
                        ),
                        "final_on_duty": final_on_duty,
                        "invariant_violated": violated,
                        "error": row["error"]
                    })

            summarize(
                dbms,
                [
                    row for row in all_rows
                    if row["dbms"] == dbms
                ]
            )

        with RESULT_FILE.open(
            "w",
            newline="",
            encoding="utf-8-sig"
        ) as file:
            writer = csv.DictWriter(
                file,
                fieldnames=[
                    "dbms",
                    "repeat",
                    "transaction",
                    "status",
                    "latency_ms",
                    "final_on_duty",
                    "invariant_violated",
                    "error"
                ]
            )
            writer.writeheader()
            writer.writerows(all_rows)

        print("\n===== EXPERIMENT COMPLETED =====")
        print(f"CSV saved to: {RESULT_FILE}")

    finally:
        mongo_client.close()


if __name__ == "__main__":
    main()
