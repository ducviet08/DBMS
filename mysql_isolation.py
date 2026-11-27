"""Compare le même calendrier write skew à quatre niveaux InnoDB."""
import csv
import getpass
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import mysql.connector

CONFIG = {'host':'127.0.0.1', 'user':'root', 'database':'dbms_research_demo', 'connection_timeout':10}


def run(level, password):
    def connect():
        return mysql.connector.connect(**CONFIG, password=password)
    conn = connect()
    cur = conn.cursor()
    cur.execute('UPDATE doctors SET on_duty=1')
    conn.commit()
    cur.close()
    conn.close()
    barrier = threading.Barrier(2, timeout=10)

    def worker(doctor):
        start = time.perf_counter()
        cn = connect()
        cursor = cn.cursor()
        try:
            cn.start_transaction(isolation_level=level)
            cursor.execute('SELECT doctor_id, on_duty FROM doctors ORDER BY doctor_id')
            active = sum(bool(row[1]) for row in cursor.fetchall())
            if active != 2:
                raise RuntimeError('Khong doc duoc hai bac si dang truc')
            barrier.wait()
            cursor.execute('UPDATE doctors SET on_duty=0 WHERE doctor_id=%s AND on_duty=1', (doctor,))
            if cursor.rowcount != 1:
                raise RuntimeError('Khong cap nhat dung mot bac si')
            cn.commit()
            return {'doctor':doctor, 'status':'COMMIT', 'error_code':'', 'error':'', 'latency_ms':round((time.perf_counter()-start)*1000, 3)}
        except Exception as exc:
            cn.rollback()
            return {'doctor':doctor, 'status':'ABORT', 'error_code':getattr(exc, 'errno', ''), 'error':str(exc), 'latency_ms':round((time.perf_counter()-start)*1000, 3)}
        finally:
            cursor.close()
            cn.close()
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(worker, ('A', 'B')))
    conn = connect()
    cur = conn.cursor()
    cur.execute('SELECT COUNT(*) FROM doctors WHERE on_duty=1')
    final = cur.fetchone()[0]
    cur.close()
    conn.close()
    return results, final


def main():
    if len(sys.argv) != 2:
        raise SystemExit('Usage: python mysql_isolation.py <new-output.csv>')
    output = Path(sys.argv[1])
    password = getpass.getpass('MySQL root password: ')
    rows = []
    for level in ('READ UNCOMMITTED', 'READ COMMITTED', 'REPEATABLE READ', 'SERIALIZABLE'):
        for repeat in range(1, 6):
            results, final = run(level, password)
            for result in results:
                rows.append({'isolation':level, 'repeat':repeat, **result, 'final_on_duty':final, 'invariant_violated':final == 0})
            print(level, repeat, [r['status'] for r in results], 'on_duty=', final, flush=True)
    with output.open('x', newline='', encoding='utf-8-sig') as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


if __name__ == '__main__':
    main()
