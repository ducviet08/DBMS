"""Demo từng lịch giao dịch trên database thí nghiệm riêng."""
import getpass
import importlib
import subprocess
import sys
from datetime import datetime
from pathlib import Path

from pymongo import MongoClient
from run_research import DB, URI, prepare
import mysql_isolation

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / 'scripts'))


def modules():
    e1 = importlib.import_module('experiment_1_atomicity')
    e2 = importlib.import_module('experiment_2_concurrent_update')
    e3 = importlib.import_module('experiment_3_concurrent_write')
    e4 = importlib.import_module('experiment_4_isolation')
    e5a = importlib.import_module('experiment_5a_write_skew')
    e5b = importlib.import_module('experiment_5b_write_conflict')
    e2.DATABASE = e3.DATABASE = e4.DATABASE_NAME = DB
    e4.MYSQL_CONFIG['database'] = DB
    e5a.MONGO_DB = e5b.MONGO_DB = DB
    e5a.MYSQL_CONFIG['database'] = e5b.MYSQL_CONFIG['database'] = DB
    e5b.REPEATS = 1
    return e1, e2, e3, e4, e5a, e5b


def main():
    if hasattr(sys.stdout, 'reconfigure'):
        sys.stdout.reconfigure(encoding='utf-8')
    print('Các kịch bản đặt lại dữ liệu trong database riêng dbms_research_demo.')
    password = getpass.getpass('Mật khẩu MySQL root: ')
    mongo = MongoClient(URI, serverSelectionTimeoutMS=5000)
    hello = mongo.admin.command('hello')
    if hello.get('setName') != 'rs0' or not hello.get('isWritablePrimary'):
        raise RuntimeError('MongoDB replica set rs0 chưa có primary.')
    connection, _, _ = prepare(mongo, password)
    e1, e2, e3, e4, e5a, e5b = modules()
    try:
        while True:
            print('\n=== MENU DEMO ===')
            print('1. Commit và rollback chuyển tiền')
            print('2. Mua hàng đồng thời: 20 client, tồn kho 10')
            print('3. Tăng đồng thời một tài khoản')
            print('4. Đọc khi transaction khác chưa commit')
            print('5. Write skew: hai bác sĩ')
            print('6. Write skew ở bốn mức cô lập MySQL')
            print('7. Tranh chấp ghi và retry theo số client')
            print('8. Lịch chờ khóa MySQL (5 lượt)')
            print('0. Thoát')
            choice = input('Chọn kịch bản: ').strip()
            if choice == '0':
                break
            if choice == '1':
                print('\nBan đầu: A=10000, B=5000. Chuyển 500; sau đó thử lỗi giữa hai bước.')
                for system in ('MongoDB', 'MySQL'):
                    for scenario in ('COMMIT', 'ABORT'):
                        result = e1.run_mongodb(mongo[DB].accounts, scenario) if system == 'MongoDB' else e1.run_mysql(connection, scenario)
                        record = e1.make_record(system, scenario, 1, result)
                        print(f"{system} {scenario}: A={record['balance_A']}, B={record['balance_B']}, "
                              f"tổng={record['total_balance']}, trạng thái={record['transaction_status']}, đúng={record['invariant_passed']}")
            elif choice == '2':
                print('\n20 client cùng mua; kỳ vọng 10 thành công, tồn kho cuối 0.')
                for system in ('MongoDB', 'MySQL'):
                    r = e2.run_round(system, password)
                    print(f"{system}: thành công={r['success_count']}, không thành công={r['failure_count']}, lỗi={r['error_count']}, tồn kho={r['final_stock']}, đúng={r['passed']}")
                    if r['errors']:
                        print('Lỗi:', r['errors'])
            elif choice == '3':
                value = input('Số client (1–100): ').strip()
                if not value.isdigit() or not 1 <= int(value) <= 100:
                    print('Số client phải từ 1 đến 100.')
                    continue
                clients = int(value)
                print(f'Ban đầu 10000; {clients} client, mỗi client cộng 10.')
                for system in ('MongoDB', 'MySQL'):
                    r = e3.run_round(system, clients, 1, password)
                    print(f"{system}: thực tế={r['final_balance']}, kỳ vọng={r['expected_balance']}, lỗi={r['error_count']}, đúng={r['passed']}, thời gian={r['elapsed_ms']} ms")
            elif choice == '4':
                print('\nWriter trừ A và chờ; reader đọc trước khi writer commit.')
                for system, fn, args in (('MongoDB', e4.run_mongodb, (1,)), ('MySQL', e4.run_mysql, (1, password))):
                    r = fn(*args)
                    print(f"{system}: reader thấy A={r['reader_a']}, B={r['reader_b']}, đúng={r['passed']}, lỗi={r['errors']}")
            elif choice == '5':
                print('\nHai giao dịch đọc hai bác sĩ đang trực; mỗi giao dịch cho một người khác nhau nghỉ.')
                for system in ('MongoDB', 'MySQL'):
                    rows, final = e5a.run_one_mongodb_round(mongo) if system == 'MongoDB' else e5a.run_one_mysql_round(password)
                    print(f"{system}: " + ', '.join(f"{r['transaction']}={r['status']}" for r in rows) + f'; còn trực={final}; vi phạm={final == 0}')
                    for row in rows:
                        if row['error']:
                            print('  Lỗi:', row['error'])
            elif choice == '6':
                print('\nCùng lịch hai bác sĩ, mỗi mức isolation MySQL chạy một lần.')
                for level in ('READ UNCOMMITTED', 'READ COMMITTED', 'REPEATABLE READ', 'SERIALIZABLE'):
                    rows, final = mysql_isolation.run(level, password)
                    detail = ', '.join(f"{r['doctor']}={r['status']}" + (f" (mã {r['error_code']})" if r['error_code'] else '') for r in rows)
                    print(f'{level}: {detail}; còn trực={final}; vi phạm={final == 0}')
            elif choice == '7':
                value = input('Số client (2–100): ').strip()
                if not value.isdigit() or not 2 <= int(value) <= 100:
                    print('Số client phải từ 2 đến 100.')
                    continue
                clients = int(value)
                print('\nCác client cùng đọc rồi tăng một record; abort là số lần thử, không phải số giao dịch thất bại cuối.')
                for system in ('MongoDB', 'MySQL'):
                    _, r = e5b.run_workload(system, clients, 1, client=mongo, password=password)
                    print(f"{system}: commit={r['commits']}/{r['transactions']}, abort={r['aborts']}, retry={r['retries']}, tồn kho={r['final_stock']}/{r['expected_stock']}, đúng={r['correct']}")
            elif choice == '8':
                print('\nChủ động giữ khóa khoảng 200 ms; script sẽ hỏi lại mật khẩu và lưu CSV riêng.')
                out = ROOT / 'results' / ('demo_lock_' + datetime.now().strftime('%Y%m%d_%H%M%S_%f') + '.csv')
                out.parent.mkdir(parents=True, exist_ok=True)
                result = subprocess.run([sys.executable, str(ROOT / 'mysql_lock_wait.py'), str(out)], cwd=ROOT, check=False)
                if result.returncode == 0:
                    print('Kết quả lưu tại:', out)
                else:
                    print('Kịch bản lỗi, mã thoát:', result.returncode)
            else:
                print('Vui lòng chọn số trong menu.')
    finally:
        connection.close()
        mongo.close()


if __name__ == '__main__':
    main()
