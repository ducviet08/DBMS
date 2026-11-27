# MongoDB and MySQL: Transaction Management & Concurrency Control

Nghiên cứu và thực nghiệm cơ chế quản lý giao dịch, kiểm soát đồng thời của **MongoDB WiredTiger** và **MySQL InnoDB**. Dự án là bài tập lớn học phần Hệ quản trị cơ sở dữ liệu, không phải ứng dụng quản lý hoàn chỉnh.

**Nhóm 18 — Trường Đại học Công nghệ, Đại học Quốc gia Hà Nội**  
**Giảng viên:** ThS Nguyễn Thị Cẩm Vân  
**Thành viên:** Nguyễn Văn Toán — 24020324; Lê Đức Việt — 24020360

## Mục tiêu

- Tìm hiểu tính nguyên tử của thao tác trên một document và giao dịch nhiều document trong MongoDB.
- Phân tích MVCC, locking, optimistic concurrency control, snapshot, write conflict và retry; đối chiếu với MySQL InnoDB.
- Tạo các lịch giao dịch có đồng bộ để quan sát tính đúng đắn, write skew và tranh chấp khi tăng số client.
- Ghi nhận commit, abort, retry, thời gian và trạng thái dữ liệu cuối; giải thích kết quả theo phạm vi phép thử.

## Cấu trúc

```text
.
├── README.md                         # Tổng quan dự án
├── HUONG_DAN.md                      # Hướng dẫn chi tiết và kết quả
├── requirements.txt                  # Phiên bản các thư viện Python
├── setup_demo.py                     # Tạo và đặt lại dữ liệu thí nghiệm
├── demo_menu.py                      # Chọn từng kịch bản để demo
├── demo.py                           # Demo write skew trên hai DBMS
├── run_research.py                   # Chạy bộ kịch bản chính
├── mysql_isolation.py                # Write skew với bốn mức isolation
├── mysql_lock_wait.py                # Quan sát một lịch chờ khóa
├── tong_hop.py                       # Tổng hợp CSV và tạo biểu đồ
├── scripts/                          # Script thực nghiệm được tái sử dụng
└── results/
    ├── reproduced/                   # Một lần chạy lại trước đó
    └── run_20261127_140014_274030/   # Kết quả dùng trong báo cáo
```

## Yêu cầu môi trường

Môi trường đã kiểm thử ngày 27/11/2026: Windows 11, Python 3.14, MongoDB 9.0.8 và MySQL 8.0.46. MongoDB chạy tại `127.0.0.1:27017` dưới dạng replica set `rs0` có primary; MySQL chạy tại `127.0.0.1:3306`. Các bảng thí nghiệm sử dụng InnoDB. Tài khoản MySQL được cấu hình là `root` và cần quyền tạo database, bảng và thao tác dữ liệu.

MongoDB và MySQL cần được cài đặt và khởi động trước. Dự án **không tự cài dịch vụ hoặc cấu hình replica set**. Có thể kiểm tra `rs.status()` hoặc `db.hello()` trong `mongosh`. MongoDB chạy standalone không đáp ứng cấu hình transaction được dùng ở đây.

Trên Windows, tại thư mục dự án, tạo môi trường Python và cài thư viện:

```powershell
py -3.14 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Nếu máy đã có môi trường phù hợp, có thể dùng đường dẫn Python của môi trường đó thay cho `.\.venv\Scripts\python.exe` trong các lệnh dưới đây.

## Demo từng kịch bản

Trên máy đã cài đủ thư viện và khởi động hai DBMS, chạy:

```powershell
.\.venv\Scripts\python.exe .\demo_menu.py
```

Nhập mật khẩu MySQL khi được hỏi. Chọn các mục 1–8 để lần lượt chạy commit/rollback, tồn kho, tăng đồng thời, đọc trước commit, write skew, bốn mức isolation MySQL, tranh chấp ghi/retry và chờ khóa MySQL. Nhập `0` để thoát. Mỗi lần chọn là một lần demo riêng; mục 8 chạy 5 lượt và hỏi lại mật khẩu. Menu tự chuẩn bị dữ liệu thí nghiệm khi khởi động, nên chỉ sử dụng database `dbms_research_demo` cho mục đích này.

## Demo riêng write skew

```powershell
.\.venv\Scripts\python.exe .\setup_demo.py
.\.venv\Scripts\python.exe .\demo.py
```

Nhập mật khẩu MySQL khi được hỏi; chương trình nhập ẩn và không lưu mật khẩu trong mã. Demo sử dụng database riêng `dbms_research_demo` trên cả hai hệ. `setup_demo.py` tạo hoặc đặt lại dữ liệu thí nghiệm; `demo.py` đặt hai bác sĩ A và B về trạng thái đang trực trước mỗi lượt và để lại trạng thái cuối sau khi chạy.

**Lịch demo:** hai bác sĩ cùng trực. Hai transaction đều đọc thấy có hai người trực; sau khi cả hai đọc xong, mỗi transaction cho một bác sĩ khác nhau nghỉ. Nếu cả hai commit, không còn ai trực, vi phạm quy tắc “còn ít nhất một bác sĩ trực”. Kết quả phụ thuộc lịch chạy; không có nghĩa mọi workload đều gặp write skew.

## Chạy thực nghiệm

```powershell
.\.venv\Scripts\python.exe .\run_research.py
```

Chương trình chạy các kịch bản commit/abort, cập nhật tồn kho, tăng đồng thời, đọc khi giao dịch khác chưa commit, write skew và write conflict. Mỗi lần chạy tạo thư mục `results/run_...` mới với metadata và CSV kết quả. Không chạy đồng thời nhiều phiên trên cùng database thí nghiệm.

Các phép thử bổ sung dùng tên CSV mới để không ghi đè dữ liệu đã lưu:

```powershell
.\.venv\Scripts\python.exe .\mysql_isolation.py .\results\isolation_moi.csv
.\.venv\Scripts\python.exe .\mysql_lock_wait.py .\results\lock_wait_moi.csv
```

Tạo lại bảng tổng hợp và biểu đồ cho một lần chạy:

```powershell
.\.venv\Scripts\python.exe .\tong_hop.py .\results\run_20261127_140014_274030
```

Lệnh tổng hợp ghi lại `summary_grouped.csv` và `aborts_per_transaction.png` trong thư mục kết quả được chọn; các CSV thô không bị ghi đè.

> **Phạm vi dữ liệu:** Các script đặt lại dữ liệu trong `dbms_research_demo`; script chính xóa nội dung collection `accounts` MongoDB trong database này. Chỉ dùng database đó cho thí nghiệm. Dữ liệu Olist và các database thí nghiệm cũ không phải mục tiêu của bộ chạy mới.

## Kết quả thực nghiệm

Kết quả dưới đây thuộc lần chạy trong `results/run_20261127_140014_274030`, không phải kết quả được đảm bảo cho mọi môi trường.

| Kịch bản | Kết quả quan sát |
|---|---|
| Commit / abort | 20/20 lượt có trạng thái và số dư đúng |
| Cập nhật tồn kho đồng thời | 10/10 lượt đạt bất biến tồn kho |
| Atomic increment | 60/60 lượt có giá trị cuối đúng ở 1–100 client |
| Reader khi writer chưa commit | 10/10 lượt đọc giá trị cũ theo lịch thử |
| Write skew | MongoDB snapshot + majority và MySQL REPEATABLE READ: mỗi hệ vi phạm ở 20/20 vòng |
| Write conflict | 60/60 workload có giá trị cuối đúng; 1.870/1.870 giao dịch logic commit sau retry |
| MySQL isolation | RU, RC và RR: mỗi mức vi phạm ở 5/5 vòng; SERIALIZABLE: 0/5 vòng vi phạm, mỗi vòng có một abort deadlock 1213 |
| MySQL chờ khóa | 5/5 lượt worker chưa hoàn thành trước khi khóa được nhả; thời gian đo khoảng 204–208 ms, bao gồm 200 ms giữ khóa có chủ ý |

Ở mức 100 client, MongoDB ghi nhận **4.971 lần abort trên 500 giao dịch logic**, tương đương 9,942 lần thử bị hủy trên mỗi giao dịch; MySQL ghi nhận 0 abort trong workload này. Tất cả giao dịch logic cuối cùng đều commit. Một giao dịch có thể bị abort nhiều lần, nên không chuyển con số 9,942 thành tỷ lệ giao dịch thất bại.

## Giới hạn và cách đọc kết quả

- Replica set chỉ có một node. `writeConcern: majority` trong cấu hình này không chứng minh khả năng chịu lỗi khi mất node hoặc khả năng nhân bản nhiều máy.
- Read concern MongoDB và isolation level MySQL có phạm vi bảo đảm khác nhau, không nên coi hai nhãn là tương đương hoàn toàn.
- E5B cố ý tập trung tranh chấp vào một record; số vòng lặp nhỏ và cách quản lý kết nối của hai DBMS khác nhau. Không dùng các thời gian này để kết luận hệ nào nhanh hơn nói chung.
- `worker_elapsed_ms` gồm cả chờ và retry, cùng chi phí kết nối MySQL; `write_commit_ms` chỉ tính pha ghi/commit thành công. Retry commit khi kết quả commit chưa xác định không nằm trong số retry transaction.
- Script đếm lỗi MongoDB theo nhãn lỗi tạm thời và chưa lưu mã chi tiết cho từng lần abort. Vì vậy không thể khẳng định tất cả abort được ghi nhận đều có cùng nguyên nhân write conflict.
- Lịch dirty read chỉ kiểm tra reader trong lúc writer chưa commit, không khảo sát toàn bộ hiện tượng ở mọi mức isolation. Không có phép thử mất điện hoặc failover.

## Tài liệu tham khảo

- [MongoDB — Transactions](https://www.mongodb.com/docs/manual/core/transactions/)
- [MongoDB — FAQ: Concurrency](https://www.mongodb.com/docs/manual/faq/concurrency/)
- [MongoDB — Atomicity and Transactions](https://www.mongodb.com/docs/manual/core/write-operations-atomicity/)
- [MySQL 8.0 — InnoDB Transaction Isolation Levels](https://dev.mysql.com/doc/refman/8.0/en/innodb-transaction-isolation-levels.html)
- [MySQL 8.0 — InnoDB Multi-Versioning](https://dev.mysql.com/doc/refman/8.0/en/innodb-multi-versioning.html)
