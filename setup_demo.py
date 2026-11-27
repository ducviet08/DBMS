"""Chuẩn bị dữ liệu demo mà không chạy toàn bộ benchmark."""
import getpass
from pymongo import MongoClient
from run_research import URI, prepare


def main():
    password = getpass.getpass('MySQL root password: ')
    mongo = MongoClient(URI, serverSelectionTimeoutMS=5000)
    try:
        hello = mongo.admin.command('hello')
        if hello.get('setName') != 'rs0' or not hello.get('isWritablePrimary'):
            raise RuntimeError('MongoDB rs0 primary chua san sang')
        connection, _, _ = prepare(mongo, password)
        connection.close()
        print('Da chuan bi dbms_research_demo tren ca hai DBMS.')
    finally:
        mongo.close()


if __name__ == '__main__':
    main()
