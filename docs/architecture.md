# KadShare — System Architecture

> Tài liệu cho tiêu chí **A3 — Architecture & Concurrency Design**. KadShare là node P2P: DHT chỉ tìm provider qua UDP, còn Manifest/chunk truyền trực tiếp qua TCP. Trình duyệt điều khiển một node qua HTTP.

---

## 1. Concurrency Model

**Mô hình đã chọn:** một virtual thread nhận UDP; `RpcDispatcher` giao virtual thread cho từng task request/response; một platform thread `accept()` TCP; virtual thread Java 21 cho các kết nối TCP, HTTP và tác vụ I/O ngắn. Các tác vụ dài (upload, download, replication) chạy qua `JobRegistry`; `Semaphore` giới hạn rõ từng tài nguyên.

Mô hình này giữ code blocking đơn giản để dễ kiểm tra framing/cleanup, nhưng vẫn phục vụ nhiều peer. Virtual thread không thay thế giới hạn tài nguyên: `Semaphore` giới hạn inbound TCP mặc định 64, xử lý UDP 256 cho mỗi nhóm request/response độc lập, phục vụ chunk 8, download 4 chunk/file và 8 chunk/node. UDP hết slot thì bỏ gói. TCP hết slot phục vụ request hợp lệ thì trả `BUSY`; hết slot ngay lúc accept thì đóng socket. Bounded task queue chưa thuộc phạm vi M2, nhưng có thể thêm sau `JobRegistry` mà không đổi giao thức.

```mermaid
flowchart LR
    U[UDP receiver: receive/decode] --> D[RpcDispatcher: virtual thread per task]
    D --> C[RpcClient: response matching]
    D --> Q[RpcServer: create response]
    T[TCP acceptor] --> H[Virtual-thread TCP handler]
    W[Web browser] -->|HTTP| A[Virtual-thread API handler]
    A --> J[JobRegistry / scheduler]
    J --> X[Download / replication tasks]
    Q --> R[Routing table / provider store]
    H --> S[Local storage]
    X --> S
```

Không giữ lock, permit hoặc transaction trong lúc chờ socket, retry backoff hay I/O đĩa dài. Scheduler chỉ điều phối; không để cùng một tác vụ bảo trì chạy chồng nhau.

## 2. Components

| Component | Responsibility | Owner |
|-----------|----------------|-------|
| `NodeRuntime`, `Config` | Khởi động/dừng node, nạp và kiểm tra cấu hình | Cả hai |
| `UdpTransport`, `RpcDispatcher` | Package `protocol.udp`: nhận/gửi datagram, codec và điều phối request/response | Thành |
| `RpcClient`, `RpcServer`, `RoutingTable`, `LookupEngine`, `ProviderStore` | Package `dht`: outbound blocking RPC, inbound DHT request, routing và provider TTL | Thành |
| `TcpServer`, `ChunkClient` | KTP/TCP, framing, `GET`/`PUT`/`COMMIT`, giới hạn inbound | Hải |
| `ChunkStore`, `ManifestStore` | Staging, xử lý đầy đĩa, ghi an toàn, recovery, xác minh hash | Hải |
| `Downloader`, `DownloadScheduler`, `Replicator` | Chọn provider, retry, hủy/resume và tạo replica | Hải phối hợp Thành |
| `ApiServer`, Web UI | HTTP API, job view, upload/download/export | Hải |

`ApiServer` dùng một HTTP listener cho static web và API. Download chạy qua `JobRegistry`;
`UploadApiHandler` sở hữu staging/registry upload và gọi `UploadService → storage →
ProviderPublisher → DHT`. GET job tra cứu hai registry theo UUID. Hai loại tác vụ dùng
chung storage và DHT của `NodeMain`; chỉ file đã xác minh đầy đủ mới được announce.

```mermaid
flowchart TD
    UI[Browser Web UI] --> API[ApiServer]
    API --> TS[TransferService / JobRegistry]
    TS --> DHT[DhtService]
    TS --> TCP[ChunkClient / Replicator]
    TS --> ST[ChunkStore / ManifestStore]
    UDP[UdpTransport] --> DHT
    IN[TcpServer] --> ST
```

## 3. Shared State & Thread Safety

| Shared state | Accessed by | Protection |
|--------------|-------------|------------|
| Kademlia K-buckets | UDP handlers, lookup, maintenance | `ReentrantLock` riêng mỗi bucket; snapshot trước I/O |
| Provider records và capacity | UDP handlers, TTL cleanup, republish | Khóa ngắn khi kiểm tra giới hạn/cập nhật; expiration theo TTL |
| Pending UDP RPC | dispatcher response task, RPC caller, shutdown | Concurrent map; kiểm tra trước khi xóa entry có điều kiện; `finally` cleanup |
| Manifest/chunk và staging | TCP handlers, upload/download, recovery | File tạm riêng; khóa ngắn theo file khi chốt ghi; hash trước khi công bố |
| Download jobs | API, scheduler, worker, cancel/resume | Chuyển state đồng bộ; generation ID và cờ hủy |
| Upload jobs | HTTP handler, worker upload | Monitor ngắn cho registry/counter, snapshot đồng bộ riêng; không giữ khóa khi I/O |
| Provider in-flight count | downloader workers | Chọn nguồn và tăng count trong cùng vùng đồng bộ; giảm trong `finally` |

Không giới hạn tổng dung lượng bằng quota; ghi lỗi phải dọn dữ liệu tạm và không công nhận file hoàn tất. Mỗi node dùng thư mục dữ liệu riêng.

Upload đang nhận/xử lý giới hạn bởi MAX_INBOUND_TRANSFERS; registry giữ tối đa 1024 job
trong RAM. Handler nhận body có watchdog riêng, độc lập deadline request điều khiển.
Shutdown dừng HTTP và dọn worker upload/download trước khi đóng DHT. Job chưa bền vững
qua restart; crash có thể để lại staging, không coi staging là file sẵn sàng.

Download ưu tiên xác minh dữ liệu local, chỉ tìm peer khi thiếu dữ liệu. Timeout và giới hạn kết nối lấy từ biến môi trường.

Lock lồng nhau được tránh; nếu bắt buộc thì dùng một thứ tự cố định. Hủy hoặc thất bại sẽ ngừng cấp việc mới, đóng socket của worker, chờ dọn dẹp rồi mới resume/xóa. Worker hoàn thành muộn phải kiểm tra generation trước khi ghi trạng thái hoặc announce.

## 4. Connection Lifecycle

Republish dùng một virtual thread, chỉ chạy khi JOINED: lấy snapshot `LocalKeySource`,
lưu provider cục bộ, lookup rồi STORE tới tối đa k peer; lịch theo TTL thực được cấp.
Nguồn key chỉ gồm file đã xác minh; bỏ key thì ngừng gia hạn, xóa record cục bộ.
Worker không giữ khóa khi chờ mạng, cleanup record hết hạn mỗi 5 phút và dừng trước RPC/UDP.
Hiện `NodeMain` dùng nguồn key rỗng, chờ tích hợp storage/COMMIT_FILE; chưa công bố file thật.

KDP/UDP là RPC stateless: datagram sai bị bỏ; response chỉ ghép khi đúng `rpcId`, endpoint, sender và type. Timeout sau 2 giây, retry tối đa một lần; lỗi một RPC không xóa peer ngay.

API RPC blocking trả trực tiếp kết quả; tầng gọi tạo virtual thread và giới hạn lookup α=3. Pending chỉ giữ một future frame nội bộ để dispatcher đánh thức thread gọi. Hủy bằng interrupt, cleanup trong `finally`; shutdown đóng RPC client trước socket UDP và báo `IOException` cho pending. Khóa lifecycle chỉ bảo vệ đăng ký/đóng client, không bao quanh network I/O. Dispatcher có hai nhóm permit độc lập request/response, mỗi nhóm `DHT_MAX_HANDLERS` (mặc định 256), đầy thì bỏ gói; không có bounded task queue. Request handler chỉ tạo response trong bộ nhớ; permit được trả trước khi gửi response, không gọi RPC blocking trong handler. UDP transport chỉ start một lần, close đóng socket và ngừng dispatcher; gói/task chưa xử lý bị bỏ khi shutdown.

Lookup node/provider giới hạn α=3 RPC song song mỗi lượt, tiếp tục qua peer lỗi và có deadline mặc định 30 giây. Khi tìm thấy provider, ngừng gửi RPC mới và thu các phản hồi đang chờ, gộp provider theo Node ID. Chỉ cập nhật routing với peer trực tiếp trả lời hợp lệ. Khi hết hạn hoặc bị hủy, dừng các task và dọn pending RPC; timeout có thể kèm kết quả tạm.

KTP/TCP là một request/response cho mỗi connection. Handler đọc đủ header rồi body theo length prefix, kiểm tra length trước cấp phát, trả mã lỗi nếu frame hợp lệ nhưng payload sai, và đóng socket sau response. EOF/reset, timeout hoặc frame dở đều giải phóng permit và socket trong `finally`.

```mermaid
stateDiagram-v2
    [*] --> Accepted : TCP accept
    Accepted --> Reading : permit inbound
    Reading --> Serving : frame hợp lệ
    Reading --> Closed : EOF / timeout / frame lỗi
    Serving --> Responding : OK / error / BUSY
    Responding --> Closed : close socket, release permit
    Closed --> [*]
```

`DhtNode` điều phối sau khi UDP đã lắng nghe: mode `create` chuyển `STARTING → JOINED`; mode `join` chuyển `JOINING`, thử danh sách bootstrap `host:port` phân tách bằng dấu phẩy, PING khám phá ID rồi lookup Node ID của mình. Chỉ `JOINED` khi lookup có peer trả lời thành công. Hết danh sách mà chưa thành công thì `DISCONNECTED`, retry sau 2/4/8/16/30 giây trên virtual thread riêng; không tự đổi sang create. Khi dừng, chuyển `STOPPING`, interrupt và chờ worker join dọn RPC trước khi đóng RPC client/UDP. Trạng thái JOINED phản ánh join thành công, chưa có giám sát mất kết nối sau join hoặc HTTP API trạng thái.

Các phần lifecycle tiếp theo: ngừng job/lịch nền, lưu snapshot routing khi shutdown; sau SIGKILL, startup phải quét và xác minh lại dữ liệu trên đĩa.

## 5. Deployment

| Container/process | Image / language | Ports | Configuration |
|-------------------|------------------|-------|---------------|
| `bootstrap` | Java 21 node | 4000/UDP, 4001/TCP, 8080/HTTP | `NODE_MODE=create`, bind `0.0.0.0` |
| `node1`, `node2` | Java 21 node | 4000/UDP, 4001/TCP, 8080/HTTP (internal) | `NODE_MODE=join`, `NODE_BOOTSTRAP=bootstrap:4000` |
| Browser | User machine | HTTP host port 8080 | Điều khiển bootstrap, không tham gia DHT |

`docker compose up --build` tạo mạng bridge `kadshare`; mỗi node có named volume riêng. Chỉ HTTP của bootstrap được publish ra `127.0.0.1`; cổng DHT/TCP dùng nội bộ Compose. Địa chỉ, port và giới hạn lấy từ biến môi trường, không hard-code.

## 6. Design Decisions

| Decision | Alternatives considered | Why we chose this |
|----------|------------------------|-------------------|
| UDP cho KDP, TCP cho KTP | Chỉ TCP; tự làm reliable UDP | DHT là RPC nhỏ/độc lập, còn chunk cần thứ tự, retransmission và flow control của TCP |
| Length-prefixed binary frames | Delimiter/newline | Chunk có thể chứa mọi byte; length prefix đọc chính xác và có thể giới hạn allocation |
| Virtual threads + `Semaphore` | Thread-per-client không giới hạn; event loop thuần | Code blocking dễ giải thích, vẫn nhiều connection và có giới hạn socket/chunk rõ ràng |
| Job HTTP bất đồng bộ | Giữ HTTP request tới khi xong | Upload/download lâu; `202 + JobView` cho phép theo dõi, hủy và resume |
| Chỉ announce provider đã đủ file | Provider theo từng chunk | Đơn giản hóa lookup và tránh peer quảng bá dữ liệu chưa xác minh |
