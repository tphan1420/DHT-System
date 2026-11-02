# KadShare Web UI

Bản giao diện tĩnh HTML/CSS/JavaScript, không dùng framework hoặc dịch vụ bên ngoài.
File nằm trong Maven resources và được HTTP server Java phục vụ cùng origin với API.

## Xem trước

Tại thư mục gốc repository:

```sh
node scripts/preview-web.mjs
```

Mở `http://127.0.0.1:5173`. Có thể truyền port khác làm đối số đầu tiên.
Server này chỉ phục vụ file tĩnh, không phải HTTP API của node Java; Ctrl+C để dừng.

## Phạm vi hiện tại

- Điều hướng File / Tác vụ, responsive trên điện thoại; ẩn trang peer, thống kê, node card và bảng kho chưa tích hợp.
- Chọn hoặc kéo thả file, hiển thị tên/kích thước thật và bỏ chọn; giới hạn 1 GiB/file.
- Kiểm tra File ID 64 ký tự hex thường, chỉ kiểm cú pháp, không xác nhận file tồn tại.
- Phần download gọi HTTP API thật để tạo và theo dõi job, hủy/resume và xuất bản đã xác minh.
- Mục Tác vụ hiển thị snapshot từ node, không mô phỏng tiến độ. Trình duyệt giữ tối đa 50 Job ID để tra cứu lại sau reload; node lưu metadata job download để phục hồi cùng Job ID sau restart. Lượt dở chờ người dùng tiếp tục, không tự tải ngầm.
- Upload gửi byte gốc qua POST /api/uploads với tên percent-encoded và theo dõi GET job;
  hiển thị File ID, lưu local và kết quả DHT riêng. Reload bỏ danh sách upload đang theo dõi,
  không hủy job trên node. Danh sách download giữ tối đa 50 UUID trong localStorage.

## Dùng với node Java

Chạy `kadshare.app.NodeMain`, sau đó mở địa chỉ HTTP từ cấu hình node, mặc định `http://127.0.0.1:8080`.
Java phục vụ HTML/CSS/JavaScript từ resources cùng origin với API. Server preview ở cổng 5173 chỉ dành cho xem bố cục và không cung cấp API download.

Nhập File ID trong File, bấm Bắt đầu tải; xem tiến độ tại Tác vụ. Chỉ khi COMPLETE mới xuất hiện Lưu về máy. FAILED/CANCELLED có thể Tiếp tục tải; INVALID_MANIFEST/INTEGRITY_FAILED cần xử lý riêng, không resume thông thường. CANCEL_REQUESTED đang dọn worker nên nút hủy tạm khóa.

## Endpoint đang dùng và các phần còn chờ tích hợp

| Khu vực | Chức năng | Endpoint trong đặc tả |
|---|---|---|
| File | Upload byte gốc với tên percent-encoded, xuất bản đã xác minh, copy File ID | `POST /api/uploads`, `GET /api/files/{fileId}/content` |
| Tải từ mạng | Nhập File ID và tạo download job | `POST /api/downloads` |
| Tác vụ | Theo dõi byte đã xác minh, trạng thái, hủy và tiếp tục download đủ điều kiện | `GET /api/jobs/{jobId}`, `POST /api/jobs/{jobId}/cancel`, `POST /api/jobs/{jobId}/resume` |

Danh sách kho, thống kê và trạng thái peer không hiển thị trong giao diện hiện tại.
API upload/download/job/content đã nối; danh sách file và trạng thái/peer chưa tích hợp.
Chưa có endpoint liệt kê toàn bộ jobs trong đặc tả: UI sẽ theo dõi job ID trả về từ các thao tác mình tạo.
Không coi HTTP 202 là đã hoàn tất, không coi 100% chunk là đã xác minh toàn file.
Các chức năng xóa file/replicate có thể bổ sung sau; thao tác xóa cần xác nhận và chỉ xóa dữ liệu cục bộ.

Hợp đồng mạng: [protocol-design.md](../../../../../docs/protocol-design.md).

## Giải thích nhanh

- `selectFiles` nhận file do người dùng chọn, kiểm kích thước và trùng, giữ tham chiếu trong RAM rồi render metadata; không đọc nội dung hay gửi file.
- `renderSelectedFiles` dùng `textContent` để tên file không trở thành HTML; bỏ chọn chỉ xóa tham chiếu khỏi danh sách trình duyệt.
- `uploadSelectedFiles` chỉ POST file chưa gửi, khóa nút gửi lặp và dùng File làm body;
  browser tự đặt Content-Length. `followJob` theo dõi riêng kind UPLOAD, cho fileId null
  trước khi băm, dừng ở trạng thái cuối. Lỗi poll giữ job ID và cho kiểm tra lại bằng GET.
  Upload dùng fetch riêng để giữ X-File-Name và timeout dài; không dùng requestJob của
  download vì hàm đó gửi JSON và yêu cầu File ID có sẵn.
- Mục Tác vụ giữ hai nhóm upload/download; mỗi nhóm render vào container riêng và dùng
  chung số đếm trên thanh điều hướng. Không đổi cancel/resume của download sang upload.
- `showView` đối chiếu hash với hai trang File/Tác vụ cho phép rồi đổi trang và trạng thái điều hướng; không ghép hash tùy ý vào selector.
- Server preview chỉ đọc các asset trong danh sách cố định, trả 404 cho API; không đọc file theo đường dẫn tùy ý từ request.

Download dùng `requestJob` để kiểm response, `watchJob` để render/sắp poll, `pollJob` để đọc snapshot và `actOnJob` để hủy/resume. Revision loại response GET cũ khi có thao tác mới; không cho snapshot cũ đè trạng thái vừa nhận. Poll dùng setTimeout sau mỗi response nên không chồng request trong luồng bình thường; lỗi kết nối thử lại sau 3 giây, 404 dừng poll.

Vấn đáp: chọn file đã upload chưa? **Chưa, phải bấm Gửi lên node.** File ID đúng định dạng có chắc tải được không? **Không, phải có nguồn và xác minh thành công.** Đủ byte đã COMPLETE chưa? **Chưa, còn VERIFYING/commit.** Reload có tự tạo download job không? **Không, chỉ GET lại Job ID đã lưu.**

Để tự đọc phần ghép backend: ApiServer chọn POST upload trước khi đặt deadline điều
khiển 10 giây; UploadApiHandler tự nhận/kiểm body và dùng buffer nhỏ để staging.
findJob lấy tham chiếu dưới monitor ngắn rồi serialize snapshot ngoài khóa registry.
GET job tìm upload trước, nếu không có mới tra download. Cancel/resume upload trả 409;
không đưa UUID upload vào state machine download. close dừng HTTP trước khi dọn hai
registry, nên worker không đợi DHT đã bị đóng. Lỗi receive xóa staging/trả slot trong
finally; lỗi xử lý nền giữ dữ liệu chưa hoàn chỉnh cho storage recovery kiểm tra lại.

Câu hỏi ghép hai luồng: **Vì sao upload không dùng deadline 10 giây?** File lớn có thể
nhận lâu hơn; watchdog vẫn chặn body ngừng tiến triển. **Vì sao hai registry?** Giữ
state machine download/cancel/resume ổn định, đổi lại GET job phải dispatch theo UUID.
**Vì sao không có hai HTTP server?** Cả web và API dùng chung listener/cấu hình port.

Bài tập an toàn: đổi thông báo khi File ID sai, thử chuỗi ngắn và chuỗi 64 ký tự hex; không thay giới hạn giao thức.

## Theo dõi log upload/download

Chạy `docker compose logs -f` (hoặc thêm tên service `bootstrap`, `node1`, `node2`).
Logger chuẩn Java ghi thời gian và mức INFO/WARNING, kèm Job ID và File ID khi đã biết:

- Upload: RECEIVING → PROCESSING → VERIFIED → ANNOUNCE → FINISHED.
- Download: STARTED → các pha LOOKUP/MANIFEST/DOWNLOADING/VERIFYING khi có đổi pha
  → COMPLETE, FAILED hoặc CANCELLED cùng mã lỗi nếu có.
- Xuất file về trình duyệt: EXPORT STARTED → SENT (số byte đã ghi vào response) hoặc FAILED.
- Log VERIFIED chỉ xác nhận bản local; ANNOUNCE ghi riêng số peer nhận STORE thành công.
  FINISHED được ghi sau cleanup staging nên có thể báo FAILED nếu cleanup gặp lỗi.

Log đọc snapshot dưới khóa ngắn rồi in ngoài khóa; không log từng chunk hay nội dung/tên file.
Logger không tạo worker/socket hoặc thay đổi state machine, framing và JSON API.
Thứ tự log giữa các job có thể xen kẽ; dùng Job ID để theo dõi cùng một lượt tải.

Vấn đáp về log: Vì sao in ngoài khóa? Console I/O có thể chậm, không nên chặn cập nhật job.
Vì sao không in từng chunk? Tránh nhiều dòng trùng pha khi tải song song; tiến độ chi tiết vẫn lấy qua API.
VERIFIED khác ANNOUNCE? Một mốc xác minh bản local, một mốc công bố provider trên DHT.
Bài thực hành: đổi nội dung thông báo UPLOAD PROCESSING, build lại và kiểm tra đúng Job ID trong log.
