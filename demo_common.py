"""Các hàm hỗ trợ các file demo độc lập; không ghi CSV hoặc log."""
import getpass
import importlib
import sys
import threading
import time
from pathlib import Path

import mysql.connector
from pymongo import MongoClient

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / 'scripts'))
DB = 'dbms_research_demo'
URI = 'mongodb://127.0.0.1:27017/?replicaSet=rs0'


def load(name):
    module = importlib.import_module(name)
    if hasattr(module, 'DATABASE'):
        module.DATABASE = DB
    if hasattr(module, 'DATABASE_NAME'):
        module.DATABASE_NAME = DB
    if hasattr(module, 'MONGO_DB'):
        module.MONGO_DB = DB
    if hasattr(module, 'MYSQL_CONFIG'):
        module.MYSQL_CONFIG['database'] = DB
    return module


def timed(label, callback):
    print(f'\n[{label}] Đang thực hiện...', flush=True)
    start = time.perf_counter()
    result = callback()
    elapsed = (time.perf_counter() - start) * 1000
    print(f'[{label}] Hoàn tất trong {elapsed:.2f} ms.', flush=True)
    return result


def run(case):
    if hasattr(sys.stdout, 'reconfigure'):
        sys.stdout.reconfigure(encoding='utf-8', line_buffering=True)
    print(f'=== {case.upper()} ===', flush=True)
    password = getpass.getpass('Mật khẩu MySQL root: ')
    mongo = MongoClient(URI, serverSelectionTimeoutMS=5000)
    connection = None
    try:
        hello = mongo.admin.command('hello')
        if hello.get('setName') != 'rs0' or not hello.get('isWritablePrimary'):
            raise RuntimeError('MongoDB rs0 chưa có primary.')
        connection = mysql.connector.connect(host='127.0.0.1', user='root', password=password, database=DB, connection_timeout=10)
        print('Đã kết nối MongoDB và MySQL.', flush=True)
        if case == 'atomicity':
            mod = load('experiment_1_atomicity')
            print('Ban đầu A=10000, B=5000. Chuyển 500; ABORT gây lỗi sau debit.', flush=True)
            for system in ('MongoDB', 'MySQL'):
                for scenario in ('COMMIT', 'ABORT'):
                    def operation():
                        result = mod.run_mongodb(mongo[DB].accounts, scenario) if system == 'MongoDB' else mod.run_mysql(connection, scenario)
                        return mod.make_record(system, scenario, 1, result)
                    r = timed(f'{system} {scenario}', operation)
                    print(f"A={r['balance_A']}, B={r['balance_B']}, tổng={r['total_balance']}, trạng thái={r['transaction_status']}, đúng={r['invariant_passed']}", flush=True)
        elif case == 'ton_kho':
            mod = load('experiment_2_concurrent_update')
            print('20 client cùng mua; kỳ vọng 10 thành công và tồn kho cuối 0.', flush=True)
            for system in ('MongoDB', 'MySQL'):
                r = timed(system, lambda: mod.run_round(system, password))
                print(f"thành công={r['success_count']}, không thành công={r['failure_count']}, lỗi={r['error_count']}, tồn kho={r['final_stock']}, đúng={r['passed']}", flush=True)
                if r['errors']:
                    print('Lỗi:', r['errors'], flush=True)
        elif case == 'tang_dong_thoi':
            mod = load('experiment_3_concurrent_write')
            print('Ban đầu 10000; mỗi client cộng 10.', flush=True)
            for n in (2, 5, 10, 20, 50, 100):
                print(f'\n--- {n} client ---', flush=True)
                for system in ('MongoDB', 'MySQL'):
                    r = timed(system, lambda: mod.run_round(system, n, 1, password))
                    print(f"thực tế={r['final_balance']}, kỳ vọng={r['expected_balance']}, thành công={r['success_count']}, lỗi={r['error_count']}, đúng={r['passed']}; thời gian lô={r['elapsed_ms']} ms", flush=True)
        elif case == 'doc_chua_commit':
            mod = load('experiment_4_isolation')
            print('Writer trừ A và chờ; reader đọc trước khi writer commit.', flush=True)
            for system, fn, args in (('MongoDB', mod.run_mongodb, (1,)), ('MySQL', mod.run_mysql, (1, password))):
                r = timed(system, lambda: fn(*args))
                print(f"reader thấy A={r['reader_a']}, B={r['reader_b']}, đúng={r['passed']}, lỗi={r['errors']}", flush=True)
        elif case == 'write_skew':
            mod = load('experiment_5a_write_skew')
            print('T1 và T2 đọc hai bác sĩ đang trực, rồi mỗi transaction cho một người khác nhau nghỉ.', flush=True)
            for system in ('MongoDB', 'MySQL'):
                rows, final = timed(system, lambda: mod.run_one_mongodb_round(mongo) if system == 'MongoDB' else mod.run_one_mysql_round(password))
                for r in rows:
                    print(f"  {r['transaction']}: {r['status']}; latency={r['latency_ms']:.2f} ms; lỗi={r['error']}", flush=True)
                print(f'Còn {final} bác sĩ trực; vi phạm bất biến={final == 0}', flush=True)
        elif case == 'isolation_mysql':
            mod = importlib.import_module('mysql_isolation')
            print('Chạy một lượt lịch hai bác sĩ ở từng mức cô lập.', flush=True)
            for level in ('READ UNCOMMITTED', 'READ COMMITTED', 'REPEATABLE READ', 'SERIALIZABLE'):
                rows, final = timed(level, lambda: mod.run(level, password))
                detail = ', '.join(f"{r['doctor']}={r['status']} (mã {r['error_code'] or '-'})" for r in rows)
                print(f'{detail}; còn trực={final}; vi phạm={final == 0}', flush=True)
        elif case == 'write_conflict':
            mod = load('experiment_5b_write_conflict')
            mod.REPEATS = 1
            print('Cùng đọc rồi tăng một record. Abort đếm theo lần thử, không phải thất bại cuối.', flush=True)
            for n in (2, 5, 10, 20, 50, 100):
                print(f'\n--- {n} client ---', flush=True)
                for system in ('MongoDB', 'MySQL'):
                    _, r = timed(system, lambda: mod.run_workload(system, n, 1, client=mongo, password=password, verbose=False))
                    print(f"commit={r['commits']}/{r['transactions']}, abort={r['aborts']}, retry={r['retries']}, tồn kho={r['final_stock']}/{r['expected_stock']}, đúng={r['correct']}, thời gian lô={r['workload_wall_ms']:.2f} ms", flush=True)
        elif case == 'cho_khoa_mysql':
            lock_demo(password)
        else:
            raise ValueError('Kịch bản không hợp lệ')
    except Exception as exc:
        print(f'Không hoàn thành demo: {exc}', file=sys.stderr, flush=True)
        print('Kiểm tra dịch vụ, replica set và chạy setup_demo.py một lần nếu thiếu dữ liệu.', file=sys.stderr, flush=True)
        raise SystemExit(1) from exc
    finally:
        if connection:
            connection.close()
        mongo.close()


def lock_demo(password):
    def connect():
        return mysql.connector.connect(host='127.0.0.1', user='root', password=password, database=DB, connection_timeout=10)
    holder = connect()
    cur = holder.cursor()
    started, finished = threading.Event(), threading.Event()
    result = {}
    thread = None
    try:
        cur.execute("UPDATE accounts SET balance=10000 WHERE account_id='A'")
        holder.commit()
        holder.start_transaction()
        cur.execute("UPDATE accounts SET balance=balance+1 WHERE account_id='A'")
        print('T1 đã cập nhật A và giữ khóa; T2 chuẩn bị cập nhật cùng hàng.', flush=True)
        def waiter():
            cn = None
            try:
                cn = connect()
                cursor = cn.cursor()
                cn.start_transaction()
                started.set()
                begin = time.perf_counter()
                cursor.execute("UPDATE accounts SET balance=balance+1 WHERE account_id='A'")
                result['ms'] = (time.perf_counter()-begin)*1000
                cn.commit()
                result['status'] = 'COMMIT'
                cursor.close()
            except Exception as exc:
                if cn:
                    cn.rollback()
                result['error'] = str(exc)
            finally:
                finished.set()
                if cn:
                    cn.close()
        thread = threading.Thread(target=waiter)
        thread.start()
        if not started.wait(10):
            raise TimeoutError('T2 không bắt đầu được.')
        time.sleep(.2)
        blocked = not finished.is_set()
        print(f'Sau 200 ms giữ khóa: T2 chưa hoàn thành={blocked}. T1 commit và nhả khóa.', flush=True)
        holder.commit()
        thread.join(timeout=10)
        if thread.is_alive():
            raise TimeoutError('T2 chưa kết thúc.')
        if 'error' in result:
            raise RuntimeError(result['error'])
        cur.execute("SELECT balance FROM accounts WHERE account_id='A'")
        final = int(cur.fetchone()[0])
        print(f"T2={result['status']}, thời gian UPDATE={result['ms']:.2f} ms, số dư cuối={final}, đúng={final == 10002}.", flush=True)
        print('Thời gian bao gồm khoảng 200 ms giữ khóa có chủ ý.', flush=True)
    finally:
        holder.rollback()
        cur.close()
        holder.close()
        if thread and thread.is_alive():
            thread.join(timeout=10)
