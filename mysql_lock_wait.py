"""Lịch khóa có điều khiển; thời gian chờ bao gồm 200 ms giữ khóa có chủ ý."""
import csv
import getpass
import sys
import threading
import time
from pathlib import Path
import mysql.connector


def main():
    if len(sys.argv) != 2:
        raise SystemExit('Usage: python mysql_lock_wait.py <new-output.csv>')
    password = getpass.getpass('MySQL root password: ')
    def connect():
        return mysql.connector.connect(host='127.0.0.1', user='root', password=password, database='dbms_research_demo')
    rows = []
    for repeat in range(1, 6):
        holder = connect()
        cur = holder.cursor()
        cur.execute("UPDATE accounts SET balance=10000 WHERE account_id='A'")
        holder.commit()
        holder.start_transaction()
        cur.execute("UPDATE accounts SET balance=balance+1 WHERE account_id='A'")
        started = threading.Event()
        finished = threading.Event()
        result = {}
        def waiter():
            conn = connect()
            cursor = conn.cursor()
            try:
                conn.start_transaction()
                started.set()
                begin = time.perf_counter()
                cursor.execute("UPDATE accounts SET balance=balance+1 WHERE account_id='A'")
                result['update_wait_ms'] = round((time.perf_counter()-begin)*1000, 3)
                conn.commit()
                result['status'] = 'COMMIT'
            except Exception as exc:
                conn.rollback()
                result['status'], result['error'] = 'ABORT', str(exc)
            finally:
                finished.set()
                cursor.close()
                conn.close()
        thread = threading.Thread(target=waiter)
        thread.start()
        if not started.wait(10):
            holder.rollback()
            thread.join(timeout=10)
            raise RuntimeError('Worker did not start')
        time.sleep(.2)
        blocked_before_release = not finished.is_set()
        holder.commit()
        thread.join(timeout=10)
        if thread.is_alive():
            raise RuntimeError('Worker did not finish')
        cur.execute("SELECT balance FROM accounts WHERE account_id='A'")
        final = int(cur.fetchone()[0])
        rows.append({'repeat':repeat, 'blocked_before_release':blocked_before_release,
                     'status':result.get('status'), 'update_wait_ms':result.get('update_wait_ms'),
                     'final_balance':final, 'correct':final == 10002, 'error':result.get('error','')})
        print(rows[-1], flush=True)
        cur.close()
        holder.close()
    with Path(sys.argv[1]).open('x', newline='', encoding='utf-8-sig') as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


if __name__ == '__main__':
    main()
