# KadShare Web UI

Bản giao diện tĩnh HTML/CSS/JavaScript, không dùng framework hoặc dịch vụ bên ngoài.
File nằm trong Maven resources và được HTTP server Java phục vụ cùng origin với API.

## Chạy cùng node Java

Trong VS Code, mở [NodeMain.java](../../java/kadshare/app/NodeMain.java) và chọn Run
trên hàm main. Với cấu hình mặc định, mở `http://127.0.0.1:8080/` để xem web;
`HTTP_BIND_ADDRESS` và `HTTP_PORT` được nạp qua NodeConfig.

Node phục vụ `/`, `/index.html`, `/styles.css`, `/app.js` từ classpath, chỉ nhận GET/HEAD.
API `/api/...` dùng chung listener. Giao diện hiện vẫn chỉ chọn file/kiểm cú pháp;
nút gửi upload chưa được nối API. Không cần chạy server preview để xem web trên node.

## Xem trước

Tại thư mục gốc repository:

```sh
node scripts/preview-web.mjs
```

Mở `http://127.0.0.1:5173`. Có thể truyền port khác làm đối số đầu tiên.
Server này chỉ phục vụ file tĩnh, không phải HTTP API của node Java; Ctrl+C để dừng.

## Phạm vi hiện tại

- Điều hướng File / Tác vụ / Mạng ngang hàng, responsive trên điện thoại.
- Chọn hoặc kéo thả file, hiển thị tên/kích thước thật và bỏ chọn; giới hạn 1 GiB/file.
- Kiểm tra File ID 64 ký tự hex thường, chỉ kiểm cú pháp, không xác nhận file tồn tại.
- Không gọi mạng, không ghi dữ liệu, không tạo job hoặc số liệu demo. Reload sẽ bỏ danh sách đã chọn.

## Chức năng đề xuất khi API sẵn sàng

| Khu vực | Chức năng | Endpoint trong đặc tả |
|---|---|---|
| File của tôi | Danh sách, upload byte gốc với tên percent-encoded, xuất bản đã xác minh, copy File ID | `GET /api/files`, `POST /api/uploads`, `GET /api/files/{fileId}/content` |
| Tải từ mạng | Nhập File ID và tạo download job | `POST /api/downloads` |
| Tác vụ | Theo dõi byte đã xác minh, trạng thái, hủy và tiếp tục download đủ điều kiện | `GET /api/jobs/{jobId}`, `POST /api/jobs/{jobId}/cancel`, `POST /api/jobs/{jobId}/resume` |
| Mạng | Node ID, DHT state và snapshot peer/bucket | `GET /api/status`, `GET /api/peers` |

Chưa chốt JSON response cho danh sách file/peer trong UI; cần đối chiếu implementation API trước khi tích hợp.
Chưa có endpoint liệt kê toàn bộ jobs trong đặc tả: UI sẽ theo dõi job ID trả về từ các thao tác mình tạo.
Không coi HTTP 202 là đã hoàn tất, không coi 100% chunk là đã xác minh toàn file.
Các chức năng xóa file/replicate có thể bổ sung sau; thao tác xóa cần xác nhận và chỉ xóa dữ liệu cục bộ.

Hợp đồng mạng: [protocol-design.md](../../../../../docs/protocol-design.md).

## Giải thích nhanh

- `selectFiles` nhận file do người dùng chọn, kiểm kích thước và trùng, giữ tham chiếu trong RAM rồi render metadata; không đọc nội dung hay gửi file.
- `renderSelectedFiles` dùng `textContent` để tên file không trở thành HTML; bỏ chọn chỉ xóa tham chiếu khỏi danh sách trình duyệt.
- `showView` đối chiếu hash với ba trang cho phép rồi đổi trang và trạng thái điều hướng; không ghép hash tùy ý vào selector.
- Server preview chỉ đọc các asset trong danh sách cố định, trả 404 cho API; không đọc file theo đường dẫn tùy ý từ request.
- `ApiServer.serveWeb` dùng cùng danh sách asset cố định nhưng đọc từ classpath `/web/`;
  nhánh `/api/` vẫn do API handler xử lý vì có prefix dài hơn `/`. GET trả bytes và MIME,
  HEAD chỉ trả header cùng kích thước. Stream tài nguyên và exchange được đóng bằng
  try-with-resources; asset thiếu trả 500, URL không có trong danh sách trả 404.

Câu hỏi về phục vụ web: **Vì sao không ghép URL thành đường dẫn đĩa?** Để không lộ file
storage/config qua URL. **Vì sao mở `/` không chặn `/api/uploads`?** HttpServer chọn context
có prefix khớp dài nhất. **Vì sao Node.js không cần chạy cùng node Java?** Tài nguyên đã
được Maven đóng gói vào classpath và Java tự phục vụ chúng.

Vấn đáp: chọn file đã upload chưa? **Chưa, chỉ có metadata trên trình duyệt.** File ID đúng định dạng có chắc tải được không? **Không, chưa lookup/xác minh.** Vì sao không giả lập tiến độ? **Chưa có job thật để đo byte đã xác minh.**

Bài tập an toàn: đổi thông báo khi File ID sai, thử chuỗi ngắn và chuỗi 64 ký tự hex; không thay giới hạn giao thức.
