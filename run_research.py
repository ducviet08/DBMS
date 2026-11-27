"""Chạy bộ nghiên cứu trong database riêng, lưu mỗi lần chạy vào thư mục mới."""
import csv
import getpass
import importlib
import json
import platform
import sys
from datetime import datetime
from pathlib import Path

import mysql.connector
from pymongo import MongoClient

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / 'scripts'))
DB = 'dbms_research_demo'
URI = 'mongodb://127.0.0.1:27017/?replicaSet=rs0'


def write_csv(path, rows):
    with path.open('x', newline='', encoding='utf-8-sig') as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def prepare(mongo, password):
    connection = mysql.connector.connect(host='127.0.0.1', user='root', password=password)
    cur = connection.cursor()
    cur.execute('CREATE DATABASE IF NOT EXISTS dbms_research_demo')
    cur.execute('USE dbms_research_demo')
    cur.execute('CREATE TABLE IF NOT EXISTS accounts (account_id VARCHAR(10) PRIMARY KEY, balance DECIMAL(15,2) NOT NULL) ENGINE=InnoDB')
    cur.execute('CREATE TABLE IF NOT EXISTS products (product_id INT PRIMARY KEY, stock INT NOT NULL) ENGINE=InnoDB')
    cur.execute('CREATE TABLE IF NOT EXISTS doctors (doctor_id VARCHAR(10) PRIMARY KEY, on_duty BOOLEAN NOT NULL) ENGINE=InnoDB')
    cur.execute('CREATE TABLE IF NOT EXISTS inventory_olist (product_id VARCHAR(50) PRIMARY KEY, stock_quantity INT NOT NULL) ENGINE=InnoDB')
    cur.execute("INSERT INTO accounts VALUES ('A',10000),('B',5000) ON DUPLICATE KEY UPDATE balance=VALUES(balance)")
    cur.execute('INSERT INTO products VALUES (999999,10) ON DUPLICATE KEY UPDATE stock=VALUES(stock)')
    cur.execute("INSERT INTO doctors VALUES ('A',1),('B',1) ON DUPLICATE KEY UPDATE on_duty=VALUES(on_duty)")
    cur.execute("INSERT INTO inventory_olist VALUES ('00066f42aeeb9f3007548bb9d3f33c38',10000) ON DUPLICATE KEY UPDATE stock_quantity=VALUES(stock_quantity)")
    connection.commit()
    cur.execute('SELECT doctor_id FROM doctors ORDER BY doctor_id')
    if [x[0] for x in cur.fetchall()] != ['A', 'B']:
        raise RuntimeError('Bang doctors phai chi gom A va B')
    cur.execute('SELECT VERSION(), @@transaction_isolation, @@innodb_flush_log_at_trx_commit, @@sync_binlog, @@log_bin')
    mysql_config = cur.fetchone()
    cur.execute("SELECT TABLE_NAME, ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA='dbms_research_demo' ORDER BY TABLE_NAME")
    engines = cur.fetchall()
    cur.close()
    db = mongo[DB]
    db.accounts.update_one({'account_id':'A'}, {'$set':{'balance':10000}}, upsert=True)
    db.accounts.update_one({'account_id':'B'}, {'$set':{'balance':5000}}, upsert=True)
    db.products.update_one({'product_id':999999}, {'$set':{'stock':10}}, upsert=True)
    for doctor in ('A', 'B'):
        db.write_skew_doctors.update_one({'doctor_id':doctor}, {'$set':{'on_duty':True}}, upsert=True)
    ids = sorted(d['doctor_id'] for d in db.write_skew_doctors.find({}, {'doctor_id':1}))
    if ids != ['A', 'B'] or db.accounts.count_documents({}) != 2:
        raise RuntimeError('Collection thi nghiem co du lieu khong mong doi')
    db.inventory_olist.update_one({'product_id':'00066f42aeeb9f3007548bb9d3f33c38'}, {'$set':{'stock_quantity':10000}}, upsert=True)
    db.inventory_olist.create_index('product_id', unique=True)
    return connection, mysql_config, engines


def main():
    password = getpass.getpass('MySQL root password: ')
    mongo = MongoClient(URI, serverSelectionTimeoutMS=5000)
    hello = mongo.admin.command('hello')
    if hello.get('setName') != 'rs0' or not hello.get('isWritablePrimary'):
        raise RuntimeError('MongoDB rs0 primary chua san sang')
    connection, mysql_info, engines = prepare(mongo, password)
    out = ROOT / 'results' / ('run_' + datetime.now().strftime('%Y%m%d_%H%M%S_%f'))
    out.mkdir(parents=True, exist_ok=False)
    metadata = {'timestamp_local': datetime.now().isoformat(), 'host': platform.platform(),
                'mongodb_version': mongo.server_info()['version'], 'replica_set': hello['setName'],
                'members': hello.get('hosts'), 'mysql_version_isolation_flush_sync_logbin': mysql_info,
                'mysql_engines': engines, 'database': DB, 'notes': 'E5A/E5B snapshot+majority; MySQL RR; one-node replica set; original E5B workload'}
    (out / 'environment.json').write_text(json.dumps(metadata, ensure_ascii=False, indent=2), encoding='utf-8')
    try:
        e1 = importlib.import_module('experiment_1_atomicity')
        rows = []
        for system in ('MongoDB', 'MySQL'):
            for scenario in ('COMMIT', 'ABORT'):
                for repeat in range(1, 6):
                    result = e1.run_mongodb(mongo[DB].accounts, scenario) if system == 'MongoDB' else e1.run_mysql(connection, scenario)
                    rows.append(e1.make_record(system, scenario, repeat, result))
        write_csv(out / 'atomicity.csv', rows)
        print('Atomicity:', sum(r['invariant_passed'] for r in rows), '/', len(rows), flush=True)
        all_passed = all(r['invariant_passed'] for r in rows)

        e2 = importlib.import_module('experiment_2_concurrent_update')
        e2.DATABASE = DB
        rows = []
        for system in ('MongoDB', 'MySQL'):
            for repeat in range(1, 6):
                record = e2.run_round(system, password)
                record['repeat'] = repeat
                rows.append(record)
        write_csv(out / 'concurrent_stock.csv', rows)
        all_passed = all_passed and all(r['passed'] for r in rows)
        print('Concurrent stock:', sum(r['passed'] for r in rows), '/', len(rows), flush=True)

        e3 = importlib.import_module('experiment_3_concurrent_write')
        e3.DATABASE = DB
        rows = [e3.run_round(system, clients, repeat, password)
                for system in ('MongoDB', 'MySQL') for clients in (2, 5, 10, 20, 50, 100)
                for repeat in range(1, 6)]
        write_csv(out / 'concurrent_increment.csv', rows)
        all_passed = all_passed and all(r['passed'] for r in rows)
        print('Concurrent increment:', sum(r['passed'] for r in rows), '/', len(rows), flush=True)

        e4 = importlib.import_module('experiment_4_isolation')
        e4.DATABASE_NAME = DB
        e4.MYSQL_CONFIG['database'] = DB
        rows = [runner(i, *args) for i in range(1, 6) for runner, args in ((e4.run_mongodb, ()), (e4.run_mysql, (password,)))]
        write_csv(out / 'dirty_read.csv', rows)
        all_passed = all_passed and all(r['passed'] for r in rows)
        print('Dirty read:', sum(r['passed'] for r in rows), '/', len(rows), flush=True)

        e5a = importlib.import_module('experiment_5a_write_skew')
        e5a.MONGO_DB = DB
        e5a.MYSQL_CONFIG['database'] = DB
        rows = []
        for system in ('MongoDB', 'MySQL'):
            for repeat in range(1, 21):
                results, final = e5a.run_one_mongodb_round(mongo) if system == 'MongoDB' else e5a.run_one_mysql_round(password)
                for r in results:
                    rows.append({'dbms':system, 'repeat':repeat, **r, 'final_on_duty':final, 'invariant_violated':final == 0})
        write_csv(out / 'write_skew.csv', rows)
        print('Write skew rows:', len(rows), flush=True)

        e5b = importlib.import_module('experiment_5b_write_conflict')
        e5b.MONGO_DB = DB
        e5b.MYSQL_CONFIG['database'] = DB
        transactions, summaries = [], []
        for level in (2, 5, 10, 20, 50, 100):
            for repeat in range(1, 6):
                for system in ('MongoDB', 'MySQL'):
                    details, summary = e5b.run_workload(system, level, repeat, client=mongo, password=password)
                    transactions.extend(details)
                    summaries.append(summary)
        write_csv(out / 'write_conflict_transactions.csv', transactions)
        write_csv(out / 'write_conflict_summary.csv', summaries)
        print('Output:', out, flush=True)
        if not all_passed or not all(r['correct'] for r in summaries):
            raise SystemExit('Co vong that bai: xem CSV')
    finally:
        connection.close()
        mongo.close()


if __name__ == '__main__':
    main()
