# Demo từng kịch bản bằng file Python riêng

Mỗi lệnh dưới đây chạy **một kịch bản**, hiển thị bước đang thực hiện, kết quả và thời gian ngay trên PowerShell. Các file này không ghi log hoặc CSV. Chúng sử dụng chung `demo_common.py` và thư mục `scripts`, vì vậy hãy giữ nguyên toàn bộ bộ dự án khi sao chép hoặc tải lên GitHub.

## Chuẩn bị trước giờ học

1. Khởi động dịch vụ MongoDB và MySQL; MongoDB cần replica set `rs0` có primary.
2. Mở PowerShell tại thư mục chứa các file demo. Trên máy đã kiểm thử:

   ```powershell
   cd C:\Users\ADMIN\Documents\dbms-transaction-concurrency\research_complete
   $python = 'C:\Users\ADMIN\Documents\dbms-transaction-concurrency\.venv\Scripts\python.exe'
   ```

3. Chỉ khi chưa có dữ liệu demo, chạy một lần `& $python .\setup_demo.py`. Lệnh này tạo và đặt lại dữ liệu trong database riêng `dbms_research_demo`. Những file demo sau đó tự đặt lại các bản ghi mà kịch bản cần.
4. Khi mỗi file hỏi mật khẩu MySQL, nhập mật khẩu rồi nhấn Enter. Các ký tự không hiện trên màn hình.

Nếu đang dùng Command Prompt (dấu nhắc kết thúc bằng `>`), có thể gõ `powershell` rồi Enter trước khi chạy các lệnh PowerShell ở trên.

## Các kịch bản

| Lệnh PowerShell | Nội dung và điều cần quan sát |
|---|---|
| `& $python .\demo_01_atomicity.py` | Chuyển tiền commit và abort; so sánh số dư từng tài khoản trước/sau. |
| `& $python .\demo_02_ton_kho.py` | 20 client tranh 10 sản phẩm; xem số thành công, lỗi và tồn kho cuối. |
| `& $python .\demo_03_tang_dong_thoi.py` | Chạy lần lượt 2, 5, 10, 20, 50, 100 client; xem số dư thực tế và kỳ vọng. |
| `& $python .\demo_04_doc_chua_commit.py` | Reader đọc trong khi writer chưa commit; xem giá trị reader nhìn thấy. |
| `& $python .\demo_05_write_skew.py` | Hai bác sĩ cùng đọc rồi nghỉ; xem trạng thái từng transaction và số bác sĩ còn trực. |
| `& $python .\demo_06_isolation_mysql.py` | Chạy cùng lịch bác sĩ một lượt tại từng mức cô lập MySQL; xem commit, abort và mã lỗi. |
| `& $python .\demo_07_write_conflict.py` | Chạy lần lượt 2, 5, 10, 20, 50, 100 client; xem commit, abort theo lần thử, retry và tồn kho cuối. |
| `& $python .\demo_08_cho_khoa_mysql.py` | T1 cố ý giữ khóa khoảng 200 ms; quan sát T2 đợi, thời gian UPDATE và giá trị cuối. |

Các thời gian `[Đang thực hiện ... Hoàn tất]` là thời gian chạy hàm demo, có thể bao gồm đặt lại và đọc dữ liệu; không dùng trực tiếp để so sánh hiệu năng tổng quát. Số abort ở write conflict tính theo **lần thử**, không phải số giao dịch logic thất bại cuối cùng. Kết quả có thể khác nếu môi trường hoặc lịch chạy thay đổi.

**An toàn:** Các demo thay đổi dữ liệu trong `dbms_research_demo`; không dùng database đó để lưu dữ liệu cần giữ. Không chạy nhiều phiên demo cùng lúc. Mỗi file hỏi lại mật khẩu vì là tiến trình độc lập.
