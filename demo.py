"""Demo nhanh write skew; chỉ thay đổi hai bản ghi thí nghiệm bác sĩ."""
import getpass
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / 'scripts'))
import experiment_5a_write_skew as experiment
import mysql.connector
from pymongo import MongoClient

experiment.MONGO_DB = 'dbms_research_demo'
experiment.MYSQL_CONFIG['database'] = 'dbms_research_demo'


def main():
    password = getpass.getpass('Mat khau MySQL root: ')
    client = MongoClient(experiment.MONGO_URI, serverSelectionTimeoutMS=5000)
    conn = mysql.connector.connect(**experiment.MYSQL_CONFIG, password=password)
    try:
        hello = client.admin.command('hello')
        if hello.get('setName') != 'rs0' or not hello.get('isWritablePrimary'):
            raise RuntimeError('MongoDB rs0 chua san sang voi primary')
        docs = list(client[experiment.MONGO_DB][experiment.MONGO_COLLECTION].find({}, {'doctor_id': 1}))
        cursor = conn.cursor()
        cursor.execute('SELECT doctor_id FROM doctors')
        mysql_ids = [row[0] for row in cursor.fetchall()]
        cursor.close()
        if sorted(d.get('doctor_id') for d in docs) != ['A', 'B'] or sorted(mysql_ids) != ['A', 'B']:
            raise RuntimeError('Can dung hai bac si A, B trong moi database thi nghiem')
        print('\nKich ban: A va B deu truc; moi giao dich doc 2 nguoi truc.')
        print('Hai giao dich doi nhau doc xong, roi moi giao dich cho mot bac si khac nhau nghi.')
        print('Rang buoc: phai con it nhat mot bac si truc.\n')
        for label, run in [('MongoDB snapshot + majority', lambda: experiment.run_one_mongodb_round(client)),
                           ('MySQL REPEATABLE READ', lambda: experiment.run_one_mysql_round(password))]:
            rows, final = run()
            print(label)
            for row in sorted(rows, key=lambda x: x['transaction']):
                print(f"  Bac si {row['transaction']}: {row['status']} ({row['latency_ms']:.2f} ms) {row['error']}")
            print(f"  Con {final} bac si truc; vi pham rang buoc: {'CO' if final == 0 else 'KHONG'}\n")
        print('Ket qua phu thuoc lich chay; neu gap loi hoac abort, doc thong bao va thu lai.')
    finally:
        conn.close()
        client.close()


if __name__ == '__main__':
    main()
