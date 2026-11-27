# Hướng dẫn chạy thực nghiệm và demo

## Chuẩn bị

Mở các dịch vụ Windows MongoDB và MySQL. MongoDB phải có primary trong replica set `rs0` tại `127.0.0.1:27017`; MySQL tại `127.0.0.1:3306`. Bộ này dùng tài khoản MySQL `root`, hỏi mật khẩu ẩn khi chạy và không ghi mật khẩu vào kết quả. Phải có quyền tạo database và bảng.

Mở PowerShell tại thư mục chứa tài liệu này. Trên máy hiện tại, môi trường Python của dự án cũ đã có các thư viện cần thiết. Đường dẫn sau chỉ đúng trên máy đó:

```powershell
$python = 'C:\Users\ADMIN\Documents\dbms-transaction-concurrency\.venv\Scripts\python.exe'
& $python .\run_research.py
```

Trên máy khác, cài Python và các thư viện trong `requirements.txt`, thay `$python` bằng đường dẫn Python tương ứng. Khởi tạo replica set và các dịch vụ MongoDB/MySQL theo hướng dẫn chính thức; bộ này không tự cấu hình server hoặc cài dịch vụ. Phiên bản đã kiểm thử: Python 3.14, MongoDB 9.0.8, MySQL 8.0.46.

`run_research.py` tạo database `dbms_research_demo` trên mỗi hệ, tạo và đặt lại các bảng/collection thí nghiệm trong đó. Chỉ dùng database này cho thí nghiệm: script sẽ xóa nội dung collection `accounts` trong MongoDB và đặt lại giá trị của các bản ghi thí nghiệm. Không chạy đồng thời nhiều phiên. Database Olist và các database thí nghiệm cũ không bị bộ chạy mới sửa. Mỗi lần chạy tạo thư mục `results/run_...` mới; các file CSV được ghi độc quyền và không ghi đè kết quả lần trước.

Script chạy commit/abort, cập nhật tồn kho, tăng đồng thời, đọc trong khi giao dịch khác chưa commit, write skew và write conflict. Các script gốc được tái sử dụng từ `scripts/`. Xem thông báo lỗi và CSV nếu một lượt thất bại; không coi việc tiến trình kết thúc là bằng chứng mọi transaction đều đúng nếu chưa xem từng kết quả.

## Demo từng kịch bản

Mở PowerShell tại thư mục bộ thực nghiệm và dùng đường dẫn Python trong phần chuẩn bị:

```powershell
& $python .\demo_menu.py
```

Nhập mật khẩu MySQL khi được hỏi; chọn một mục bằng số rồi nhấn Enter. Menu gồm: 1 commit/rollback, 2 tồn kho, 3 tăng đồng thời, 4 đọc trước commit, 5 write skew, 6 bốn mức isolation MySQL, 7 tranh chấp ghi/retry và 8 chờ khóa. Chọn `0` để thoát. Mỗi mục chạy riêng; mục 8 chạy 5 lượt và hỏi lại mật khẩu. Menu tự chuẩn bị và đặt lại dữ liệu trong `dbms_research_demo`, không sửa dữ liệu Olist. Không chạy đồng thời các phiên demo trên cùng database.

## Demo trực tiếp: write skew (2–3 phút)

Chuẩn bị dữ liệu demo (thao tác này cũng đặt lại các bản ghi thí nghiệm trong `dbms_research_demo`):

```powershell
& $python .\setup_demo.py
```

Sau đó chạy:

```powershell
& $python .\demo.py
```

Nhập mật khẩu khi được hỏi. Demo chỉ dùng database `dbms_research_demo`: MongoDB collection `write_skew_doctors` và MySQL table `doctors`. Hai nơi phải có đúng A và B. Demo đặt cả hai đang trực trước mỗi lượt và để lại trạng thái cuối sau khi chạy. Hãy thử trước giờ trình bày; nếu MongoDB chưa là primary hoặc MySQL không kết nối, kiểm tra dịch vụ và cấu hình. Nếu không thể demo, dùng CSV kèm theo làm phương án dự phòng.

Lời trình bày: “Ban đầu A và B đều trực. T1 và T2 cùng đọc thấy hai bác sĩ; sau khi cả hai đọc xong, T1 cho A nghỉ và T2 cho B nghỉ. Hai giao dịch ghi hai bản ghi khác nhau. Nếu cả hai commit, không còn ai trực: đó là write skew, dù từng giao dịch là nguyên tử.” Kết quả phụ thuộc lịch chạy; không nói mọi workload đều gặp hiện tượng này.

## Bốn mức cô lập và chờ khóa MySQL

Chạy từng script khi không có thí nghiệm nào khác chạy; chỉ định tên CSV mới để tránh ghi đè:

```powershell
& $python .\mysql_isolation.py .\results\isolation_moi.csv
& $python .\mysql_lock_wait.py .\results\lock_wait_moi.csv
```

Script đầu áp cùng một lịch bác sĩ với `READ UNCOMMITTED`, `READ COMMITTED`, `REPEATABLE READ`, `SERIALIZABLE`, mỗi mức 5 lần. Script thứ hai cố tình giữ khóa khoảng 200 ms rồi cho giao dịch chờ, do đó thời gian đo không phải latency tải thông thường. Cả hai thay đổi dữ liệu trong database thí nghiệm riêng.

Để tổng hợp và vẽ biểu đồ cho một lần chạy, truyền đường dẫn thư mục kết quả của lần đó:

```powershell
& $python .\tong_hop.py .\results\run_20261127_140014_274030
```

Lệnh này ghi lại `summary_grouped.csv` và `aborts_per_transaction.png` trong thư mục được chọn; không ảnh hưởng CSV gốc.

## Kết quả đã kiểm chứng

Kết quả mới nhất trong `results/run_20261127_140014_274030` được chạy trên Windows ngày 27/11/2026; `results/reproduced` là lần chạy lại trước đó. Metadata ghi MongoDB 9.0.8, rs0 một node, và MySQL 8.0.46, InnoDB, `REPEATABLE READ`, `innodb_flush_log_at_trx_commit=1`, `sync_binlog=1`, binary log bật.

| Lịch | Kết quả của lần chạy mới nhất |
|---|---|
| Atomicity commit/abort | 20/20 lượt đúng trạng thái từng tài khoản và tổng |
| Tồn kho đồng thời | 10/10 lượt đúng, mỗi lượt 20 client tranh 10 sản phẩm |
| Atomic increment | 60/60 lượt đúng, 1–100 client |
| Đọc khi writer chưa commit | 10/10 lượt đọc giá trị cũ đúng; đây không phải khảo sát toàn bộ isolation |
| Write skew | MongoDB snapshot+majority và MySQL RR: mỗi hệ 20/20 vòng có hai commit và vi phạm |
| Write conflict | 60/60 workload có giá trị cuối đúng; 1.870/1.870 giao dịch logic commit sau retry |
| MySQL bốn mức | RU, RC, RR: mỗi mức 5/5 vòng vi phạm; SERIALIZABLE 0/5 vòng vi phạm, 5 abort mã deadlock 1213 |
| Chờ khóa MySQL | 5/5 lần worker chưa hoàn thành trước khi nhả khóa; khoảng 204–208 ms, gồm 200 ms giữ khóa chủ ý |

Trong E5B, MongoDB ở 100 client có 4.971 abort/500 giao dịch logic, tức 9,942 abort/giao dịch; MySQL có 0 abort trong lịch này. Đây là số lần thử bị hủy, không phải 994,2% giao dịch thất bại. `worker_elapsed_ms` gồm retry và kết nối; `write_commit_ms` chỉ đo pha ghi/commit thành công. Retry commit khi kết quả commit chưa xác định không nằm trong số retry transaction. E5B dùng một MongoClient chung và kết nối MySQL riêng cho từng worker, nên không dùng số đo đó để xếp hạng hiệu năng. E5B không đo lock wait riêng; phép đo chờ khóa là lịch riêng nói trên. Lỗi MongoDB được đếm theo nhãn transient, không lưu mã lỗi để khẳng định tất cả đều là write conflict.

MongoDB E5A/E5B đặt transaction-level `snapshot` và `majority`; các script khác có thể dùng mặc định. `majority` trên replica set một node không chứng minh chịu lỗi mất node. Read concern không tương đương trực tiếp isolation level. Những kết quả này không chứng minh độ bền khi mất điện hoặc failover.

## Gợi ý 15 phút và nguồn

1. Mục tiêu, document/BSON, MongoDB và WiredTiger: 2 phút.
2. Atomicity, transaction, snapshot, read/write concern: 3 phút.
3. MVCC, locking, OCC và so sánh InnoDB: 2 phút.
4. Demo write skew và bốn mức MySQL: 3 phút.
5. Write conflict, abort/retry, lock wait và giới hạn đo: 3 phút.
6. Kết luận, tình huống áp dụng và hạn chế: 2 phút.

Nguồn chính: [MongoDB transactions](https://www.mongodb.com/docs/manual/core/transactions/), [MongoDB concurrency](https://www.mongodb.com/docs/manual/faq/concurrency/), [MySQL isolation levels](https://dev.mysql.com/doc/refman/8.0/en/innodb-transaction-isolation-levels.html). Các benchmark Olist đọc dữ liệu có thể để phụ lục; mô hình embedded và normalized khác nhau nên không thể suy ra DBMS nào nhanh hơn nói chung.
