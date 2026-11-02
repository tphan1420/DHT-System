# KadShare Web UI

Giao diện HTML/CSS/JavaScript, không dùng framework hoặc dịch vụ bên ngoài.
File nằm trong Maven resources và được HTTP server Java phục vụ cùng origin với API.

## Chạy cùng node Java

Trong VS Code, mở [NodeMain.java](../../java/kadshare/app/NodeMain.java) và chọn Run
trên hàm main. Với cấu hình mặc định, mở `http://127.0.0.1:8080/` để xem web;
`HTTP_BIND_ADDRESS` và `HTTP_PORT` được nạp qua NodeConfig.

Node phục vụ `/`, `/index.html`, `/styles.css`, `/app.js` từ classpath, chỉ nhận GET/HEAD.
API `/api/...` dùng chung listener. Chọn file, bấm **Gửi lên node**, mở **Tác vụ** để xem
kết quả lưu local, công bố DHT và File ID. Không cần chạy server preview để xem web trên node.

## Xem trước

Tại thư mục gốc repository:

```sh
node scripts/preview-web.mjs
```

Mở `http://127.0.0.1:5173`. Có thể truyền port khác làm đối số đầu tiên.
Server này chỉ phục vụ file tĩnh, không phải HTTP API của node Java; Ctrl+C để dừng.
Muốn upload thật phải mở giao diện từ node Java ở cổng 8080; preview 5173 không proxy API.

## Phạm vi hiện tại

- Điều hướng File / Tác vụ / Mạng ngang hàng, responsive trên điện thoại.
- Chọn hoặc kéo thả file, hiển thị tên/kích thước thật và bỏ chọn; giới hạn 1 GiB/file.
- Kiểm tra File ID 64 ký tự hex thường, chỉ kiểm cú pháp, không xác nhận file tồn tại.
- Upload byte gốc bằng POST `/api/uploads`, tên percent-encoded trong `X-File-Name`;
  browser tự đặt Content-Length. Sau 202, theo dõi GET `/api/jobs/{jobId}` mỗi giây.
- Hiển thị trạng thái thật, byte đã xác minh, File ID và kết quả announce riêng với lưu local;
  không suy ra đã đủ replica từ COMPLETE. Các job chỉ được theo dõi trong RAM của trang;
  reload bỏ danh sách nhưng không hủy job đang chạy trên node.
- Khi poll lỗi, giữ job ID và cho kiểm tra lại, không tự POST lại. Khi POST bị từ chối,
  bỏ chọn rồi chọn lại để gửi lại; nếu mất response do lỗi mạng, node có thể đã nhận file.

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
- `uploadSelectedFiles` chụp danh sách file chưa gửi, khóa nút để tránh bấm lặp và POST
  từng file bằng fetch. `uploadEntries` giữ kết quả độc lập với danh sách được chọn;
  bỏ chọn không xóa job và không hủy dữ liệu đã gửi. `finally` luôn mở lại nút khi gửi xong.
- `followJob` giới hạn một GET đang chờ cho mỗi job, chờ 1 giây sau mỗi response và dừng
  khi terminal. GET timeout sau 15 giây; lỗi giữ job và hiện nút kiểm tra lại. POST timeout
  sau 610 giây, không tự retry vì không biết node đã nhận job hay chưa khi mất response.
- `jobMessage` phân biệt lưu local, lỗi tác vụ và announce DHT; `renderUploadJobs` hiển thị
  bằng DOM/textContent, không ghép tên hoặc lỗi từ node thành HTML.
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

Vấn đáp: **202 đã lưu file hoàn chỉnh chưa?** Chưa, phải theo dõi job và localStored.
**Vì sao không tự gửi lại khi POST lỗi mạng?** Node có thể đã nhận tác vụ, gửi lại có thể
tạo job trùng. **Vì sao kiểm tra lại chỉ gọi GET?** Để lấy kết quả job đã có mà không
upload lại byte file. **Reload có hủy job không?** Không; job chạy ở node, trang chỉ theo dõi.

Bài tập an toàn: thêm nút copy File ID trong danh sách tác vụ; chỉ bật khi job có File ID
và báo lỗi nếu clipboard không dùng được, không thay đổi protocol.
