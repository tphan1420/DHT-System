# KadShare Node

Module Java 21/Maven của KadShare. Mỗi node vừa nhận vừa gửi yêu cầu DHT và truyền file;
trình duyệt chỉ là HTTP control client. Điểm khởi động: [NodeMain.java](src/main/java/kadshare/app/NodeMain.java).

| Giao diện | Mặc định | Vai trò |
|---|---|---|
| KDP/1 | UDP 4000 | Khám phá peer, tìm node/provider và STORE provider record |
| KTP/1 | TCP 4001 | GET/PUT Manifest, chunk và COMMIT_FILE |
| HTTP | TCP 8080 | Phục vụ Web UI, upload/download job và xuất file |

## Chạy bằng Docker

Chạy các lệnh sau từ **thư mục gốc repository**, nơi có [docker-compose.yml](../docker-compose.yml).
Cần Docker Desktop/Engine đang hoạt động.

```sh
docker compose up --build -d
docker compose ps
docker compose logs -f
```

Mở **http://localhost:8080**. Giao diện điều khiển node `bootstrap`, gồm **File** và **Tác vụ**.
Chọn file rồi bấm **Gửi lên node**, hoặc nhập File ID để tải; kết quả được theo dõi qua Job ID.

Compose tạo ba node `bootstrap`, `node1`, `node2`, mỗi container có IP và volume riêng.
Các node join qua `bootstrap:4000`, không dùng `localhost` để gọi container khác.
Chỉ HTTP của bootstrap được publish ra host; UDP/TCP giữa các peer dùng mạng Docker nội bộ.

```sh
docker compose logs -f bootstrap
docker compose logs -f node1
docker compose down
```

`down` dừng/xóa container và network, giữ named volumes. Thêm `-v` sẽ xóa dữ liệu trong volumes.
[Dockerfile](Dockerfile) build bằng Maven rồi chạy trên Java 21 JRE; build image bỏ qua tests.

## Cấu hình và dữ liệu

Xem [.env.example](../.env.example) để tùy chỉnh Compose qua file `.env` ở thư mục gốc.
Compose ánh xạ các biến `KADSHARE_*` sang biến node đọc qua
[NodeConfig.java](src/main/java/kadshare/config/NodeConfig.java).
Tiến trình Java chạy trực tiếp không tự nạp file `.env`.

| Biến node | Mặc định khi chạy Java trực tiếp |
|---|---|
| `NODE_MODE` | `create`; dùng `join` để tham gia mạng có sẵn |
| `NODE_BOOTSTRAP` | Bắt buộc khi join, dạng `host:port`, có thể phân tách nhiều địa chỉ bằng dấu phẩy |
| `NODE_BIND_ADDRESS` | `0.0.0.0` |
| `NODE_UDP_PORT` / `NODE_TCP_PORT` | `4000` / `4001` |
| `HTTP_BIND_ADDRESS` / `HTTP_PORT` | `127.0.0.1` / `8080` |
| `NODE_DATA_DIR` | `./data`, tính theo thư mục làm việc của tiến trình |
| `PROVIDER_TTL_SEC` / `PROVIDER_REPUBLISH_SEC` | `86400` / `43200`; chu kỳ republish phải nhỏ hơn TTL local |

Trong Docker, HTTP bind `0.0.0.0`, dữ liệu nằm ở `/data` trong volume riêng của mỗi node.
Đó không phải thư mục `server/data` trên host. Node ID, Manifest, chunk và metadata download job
được lưu trên đĩa; provider record chỉ ở RAM. Startup xác minh lại kho trước khi phục vụ.
Download job dở sau restart chờ người dùng tiếp tục, không tự tải ngầm.

Nếu chạy nhiều tiến trình Java trực tiếp trên một máy, đặt cổng UDP/TCP/HTTP và thư mục dữ liệu
riêng cho từng node để tránh xung đột.

## Kiểm thử và log

Cần JDK 21 và Maven trên máy để chạy bộ test, từ thư mục gốc repository:

```sh
mvn -f server/pom.xml test
```

Theo dõi `docker compose logs -f` để xem:

- `UPLOAD`: nhận file, xử lý, xác minh, kết quả announce và kết thúc/lỗi.
- `DOWNLOAD`: Job ID, File ID, các pha tải, số byte đã xác minh và trạng thái cuối.
- `EXPORT`: bắt đầu xuất file về client, ghi xong response hoặc lỗi kết nối/đọc dữ liệu.

Log dùng logger chuẩn Java với thời gian và mức INFO/WARNING. Dùng Job ID để phân biệt
các lượt tải đồng thời. File lưu local thành công và announce lên DHT là hai kết quả riêng.

`LOG_LEVEL=INFO` mặc định: giữ các mốc tác vụ, thêm RPC hết retry và một dòng tổng kết
mỗi lượt republish có file. Log dùng một dòng/sự kiện. Đặt `LOG_LEVEL=DEBUG` khi cần
xem retry, gói UDP sai/hết slot và lỗi connection TCP; trả về INFO sau khi kiểm tra.
Có thể dùng WARN/ERROR/OFF để lọc logger mạnh hơn; log khởi động/DHT dùng console trực tiếp
vẫn hiển thị. Compose áp dụng thay đổi môi trường khi tạo lại container.

## Cấu trúc mã và phạm vi

| Thư mục trong [kadshare/](src/main/java/kadshare/) | Nội dung |
|---|---|
| `app`, `config` | Khởi động, Node ID và cấu hình |
| `dht`, `protocol/udp` | Routing, RPC, lookup, provider TTL và republish |
| `protocol/tcp` | Codec, TCP server/client và xử lý KTP |
| `storage`, `model` | Manifest, chunk, xác minh và phục hồi dữ liệu |
| `transfer` | Upload/download, tải song song, job và công bố provider |
| `api` | HTTP API và phục vụ [Web UI](src/main/resources/web/README.md) |

Mỗi node chỉ phục vụ file đã được node đó xác minh và lưu cục bộ. File cần ít nhất một provider
đang phục vụ bản đầy đủ. Upload announce sau xác minh; file vừa download được worker công bố
ở lượt republish kế tiếp.

Hợp đồng giao tiếp: [protocol-design.md](../docs/protocol-design.md).
Thiết kế đồng thời: [architecture.md](../docs/architecture.md).
Bằng chứng kiểm thử và giới hạn đã kiểm tra: [testing-guide.md](../docs/testing-guide.md).
