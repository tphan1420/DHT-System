# Application Protocol Specification — KadShare v1

> Tài liệu này trình bày giao thức KadShare theo cấu trúc yêu cầu của Milestone M2 và là hợp đồng giao tiếp giữa các node P2P cùng giao diện điều khiển trên trình duyệt.

---

## 1. Overview

KadShare là hệ thống lưu trữ file P2P, không có server trung tâm. Mỗi node đồng thời nhận và gửi KDP/KTP; DHT chỉ lưu provider record, còn Manifest và nội dung file được truyền trực tiếp giữa các node. Trình duyệt dùng Web UI và HTTP API để điều khiển một node.

| Property | KDP/1 — DHT | KTP/1 — Transfer | HTTP API v1 |
|----------|-------------|------------------|-------------|
| **Transport** | UDP | TCP | HTTP/1.1 trên TCP |
| **Default port** | `4000/udp` | `4001/tcp` | `8080/tcp` |
| **Purpose** | `PING`, tìm node/provider, lưu provider record | Truyền Manifest, chunk và xác nhận replica | Web UI tạo và theo dõi tác vụ |
| **Framing** | Một datagram là một message | Header có độ dài payload | HTTP `Content-Length` |
| **Data format** | Nhị phân, big-endian | Nhị phân; Manifest là JSON UTF-8 | JSON UTF-8; upload/download là byte stream |
| **Session model** | Stateless theo từng RPC | Không có session gắn với connection; một request/response mỗi connection | Stateful theo tài nguyên và job, không có login session ở v1 |

Quy ước chung:

- `NodeId`, `FileId` và DHT `Key` đều dài 32 byte. `FileId = SHA-256(file bytes)` và `Key = FileId`.
- Số nguyên nhị phân là unsigned, big-endian. ID/hash trong JSON và URL là 64 ký tự hex thường.
- Chunk cố định 262144 byte; file từ 0 đến 1073741824 byte, tối đa 4096 chunk.
- `R=3` nghĩa là ba replica nội dung ngoài node upload. `k=20` là tham số routing/provider của Kademlia, không phải số replica.
- Trong Docker, listener bind `0.0.0.0`; địa chỉ/cổng và các giới hạn hoạt động lấy từ cấu hình, không hard-code trong mã nguồn.

---

## 2. Message Framing

### 2.1 KDP/1 — UDP

UDP giữ ranh giới datagram nên một datagram chứa đúng một message. Header dài 46 byte:

```text
+--------+---------+------+----------+-------------+---------------+---------+
| magic  | version | type | rpcId    | senderId    | payloadLength | payload |
| 2 B    | 1 B     | 1 B  | 8 B      | 32 B        | 2 B           | var     |
+--------+---------+------+----------+-------------+---------------+---------+
```

- `magic = 0x4B 0x44` (`KD`), `version = 1`.
- Datagram tối đa 1200 byte; payload tối đa 1154 byte.
- Response sao lại `rpcId`. Chỉ ghép response khi đúng RPC đang chờ, endpoint, sender nếu đã biết và response type. Bỏ message có sender bằng chính node nhận.
- Gói sai magic, thiếu header, quá 1200 byte hoặc length không khớp bị bỏ và log có rate limit.
- Gói có version không hỗ trợ hoặc type không biết bị bỏ; v1 chưa cam kết header chung giữa các version hay cách phân loại type tương lai. Request v1 có type đã biết nhưng payload sai (kể cả PING có payload) nhận `ERROR BAD_REQUEST` với cùng `rpcId`, không cập nhật routing. Response/ERROR sai payload bị bỏ, không kết thúc pending và không nhận ERROR đáp lại.
- Pending được đăng ký trước send. Timeout mặc định 2000 ms/lần, tối đa một retry, dùng lại cùng `rpcId`, request và endpoint. Response muộn không làm sống lại RPC đã kết thúc.
- API RPC là blocking: tầng gọi chạy lookup/tác vụ trên virtual thread, RPC gửi/chờ/retry ngay trên thread gọi và trả kết quả trực tiếp. Mỗi pending chỉ có một future frame nội bộ, không có future kết quả công khai hoặc callback caller. Không gọi RPC blocking trên receiver hoặc trong handler request; không giữ lock/permit khi gửi hoặc chờ mạng. Tầng lookup chịu trách nhiệm giới hạn α=3, không gọi các peer tuần tự nếu cần song song.
- Receiver dùng một virtual thread nhận/decode rồi giao `RpcDispatcher`; dispatcher chạy virtual thread per task, request đi tới request handler, response đi tới `RpcClient.onResponse`. Hai nhóm có bộ permit riêng, mỗi nhóm tối đa `DHT_MAX_HANDLERS` (mặc định 256); đầy thì bỏ gói, không dùng bounded task queue và không để request chiếm slot response. Handler tạo frame trong bộ nhớ rồi trả permit trước khi gửi response. Dispatcher chỉ dùng cho xử lý ngắn, không chạy lookup hoặc chờ RPC khác trong handler.
- Hủy tác vụ bằng interrupt thread gọi (ví dụ `Future.cancel(true)` từ `ExecutorService.submit`); RPC ném `InterruptedException` và dọn pending trong `finally`, không retry tiếp. `CompletableFuture.cancel(true)` không bảo đảm interrupt tác vụ. Datagram đang gửi/đã gửi không thể thu hồi. Shutdown đóng RPC client trước UDP transport, từ chối RPC mới và đánh thức lời gọi còn pending bằng `IOException`; response đã được nhận khỏi pending có thể hoàn tất đồng thời với shutdown.

### 2.2 KTP/1 — TCP

TCP là byte stream, vì vậy receiver phải đọc lặp đến đủ header rồi đủ payload; không giả định một `recv()` tương ứng một message.

```text
+--------+---------+------+----------+---------------+---------+
| magic  | version | type | reqId    | payloadLength | payload |
| 2 B    | 1 B     | 1 B  | 4 B      | 4 B           | var     |
+--------+---------+------+----------+---------------+---------+
```

- `magic = 0x4B 0x54` (`KT`), `version = 1`.
- Header dài 12 byte; payload toàn cục tối đa 1048576 byte.
- V1 dùng một request và một response trên mỗi connection rồi đóng; không pipeline hoặc multiplex.
- `payloadLength` phải được kiểm tra trước khi cấp phát. EOF trước khi đủ frame làm request thất bại và socket được đóng.
- Mỗi lệnh có giới hạn nhỏ hơn mức toàn cục; chunk được stream qua buffer hữu hạn thay vì đọc cả file vào heap.

### 2.3 HTTP API

HTTP dùng framing chuẩn HTTP/1.1. Upload bắt buộc có `Content-Length`; body là byte file gốc, không dùng multipart ở v1. Metadata request tối đa 16 KiB. Tác vụ dài trả `202 Accepted` cùng `JobView`, không giữ HTTP request chờ toàn bộ tác vụ P2P hoàn thành.

---

## 3. Message Format

### 3.1 Kiểu dữ liệu KDP

| Type | Cấu trúc | Kích thước |
|------|----------|-----------:|
| `Contact` | `nodeId(32) + ip(4) + udpPort(2)` | 38 byte |
| `ProviderEntry` | `nodeId(32) + ip(4) + tcpPort(2)` | 38 byte |
| `status` | Mã trạng thái ở §5 | 1 byte |

Một response chứa tối đa `min(k,30)` contact/provider để luôn nhỏ hơn 1200 byte.

### 3.2 Manifest JSON

Manifest tối đa 524288 byte UTF-8 và có đúng sáu trường:

```json
{
  "version": 1,
  "fileId": "64-lowercase-hex-characters",
  "fileSize": 123456,
  "chunkSize": 262144,
  "chunkHashes": ["64-lowercase-hex-characters"],
  "fileName": "report.pdf"
}
```

- `chunkHashes.length = ceil(fileSize / 262144)`; file rỗng có mảng rỗng.
- `fileName` dài 1–255 byte UTF-8 và không được chứa NUL, ký tự điều khiển, `/`, `\`, `.` hoặc `..`.
- Manifest không cần canonical JSON vì File ID băm nội dung file, không băm Manifest.
- Mọi chunk được kiểm tra kích thước/hash; toàn file phải được băm lại và khớp File ID trước khi trở thành provider.

### 3.3 HTTP/JSON

Response lỗi có dạng thống nhất:

```json
{
  "status": 409,
  "error": "INVALID_TRANSFER_STATE",
  "message": "Lượt tải cần bắt đầu lại với Manifest mới."
}
```

Ví dụ trạng thái job:

```json
{
  "jobId": "c9d9d953-e789-4640-8c2b-246228ad41ed",
  "kind": "DOWNLOAD",
  "fileId": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
  "state": "COMPLETE",
  "fileSize": 0,
  "verifiedBytes": 0,
  "chunksDone": 0,
  "chunksTotal": 0,
  "error": null
}
```

Các enum/state và field chi tiết của từng loại job tuân theo bản đặc tả đầy đủ.

---

## 4. Command Reference

### 4.1 KDP/1

| Type | Command | Payload | Response | Description |
|:----:|---------|---------|----------|-------------|
| `0x01` | `PING` | Rỗng | `PONG` (`0x02`) | Kiểm tra node còn phản hồi |
| `0x03` | `FIND_NODE` | `target(32)` | `FIND_NODE_RESP` (`0x04`) | Trả các contact gần target |
| `0x05` | `FIND_VALUE` | `key(32)` | `FIND_VALUE_RESP` (`0x06`) | Trả provider hoặc contact gần key |
| `0x07` | `STORE` | `key(32), tcpPort(2), ttl(4)` | `STORE_RESP` (`0x08`) | Tự công bố provider record |
| `0x7F` | `ERROR` | `status(1)` | — | Lỗi request KDP hợp lệ về framing |

`FIND_NODE` có payload `target(32)`. Payload `FIND_NODE_RESP` gồm `status(1)`; khi
`status = OK`, theo sau là `count(1)` và `Contact × count`. Mỗi `Contact` là
`nodeId(32) + ip(4) + udpPort(2)`; `count` tối đa `min(k, 30)`. Khi status khác
`OK`, payload response chỉ chứa status.

`FIND_VALUE` có payload `key(32)`. Payload `FIND_VALUE_RESP` gồm `status(1)`; khi
`status = OK`, theo sau là `kind(1)`, `count(1)` và entry × count. `kind = 0` là
`ProviderEntry` (`nodeId(32) + ip(4) + tcpPort(2)`), `kind = 1` là `Contact`.
Khi có provider còn hạn, response trả kind provider; nếu không có thì trả kind contact,
kể cả khi count bằng 0. `count` tối đa `min(k, 30)`.

`STORE` lấy IP từ datagram nguồn và chỉ cho sender tự công bố. Provider record có TTL, được republish và chỉ được tạo sau khi node giữ bản đầy đủ đã xác minh.

Chi tiết wire format của `STORE`: request là `key(32) + tcpPort(2) + requestedTtlSeconds(4)`;
TTL là số nguyên unsigned big-endian và phải lớn hơn 0. Node nhận chỉ tự công bố cho sender:
provider được tạo từ `senderId`, IP của datagram nguồn và `tcpPort` trong payload. Nó cấp
`min(requestedTtlSeconds, PROVIDER_TTL_SEC)`, lưu record với đúng TTL đã cấp, rồi trả
`STORE_RESP`: `status(1) + grantedTtlSeconds(4)` khi `status = OK`; khi lỗi response chỉ có
`status(1)`. Record mới vượt giới hạn provider/key hoặc key/node trả `STORAGE_FULL`; record cùng
`(key, senderId)` luôn được phép refresh, nên retry UDP là idempotent.

### 4.2 KTP/1

| Type | Command | Request payload | Response |
|:----:|---------|-----------------|----------|
| `0x01` | `GET_MANIFEST` | `fileId(32)` | `0x81: status + Manifest nếu OK` |
| `0x03` | `GET_CHUNK` | `fileId(32), index(4)` | `0x83: status + chunk nếu OK` |
| `0x04` | `PUT_MANIFEST` | Manifest JSON | `0x84: status + fileId nếu OK` |
| `0x05` | `PUT_CHUNK` | `fileId(32), index(4), chunk` | `0x85: status` |
| `0x06` | `COMMIT_FILE` | `fileId(32)` | `0x86: status + fileId nếu OK` |
| `0xFF` | `ERROR` | — | `status(1)` cho request type không biết |

`PUT_MANIFEST OK` chỉ xác nhận metadata; `PUT_CHUNK OK` chỉ xác nhận một chunk. Chỉ `COMMIT_FILE OK` xác nhận node đã đủ chunk, đã kiểm tra hash toàn file, chuyển sang `VERIFIED_COMPLETE` và có thể announce provider record. Các thao tác PUT/COMMIT lặp phải idempotent.

### 4.3 HTTP API v1

| Method / path | Purpose | Success |
|---------------|---------|---------|
| `GET /api/status` | Trạng thái node/DHT/storage | `200` JSON |
| `GET /api/peers` | Snapshot routing table | `200` JSON |
| `GET /api/files` | Danh sách file cục bộ có phân trang | `200` JSON |
| `POST /api/uploads` | Nhận file, xử lý và replication nền | `202 JobView` |
| `POST /api/downloads` | Tạo/dùng chung download job | `202 JobView`; `200` nếu đã có bản hoàn chỉnh |
| `GET /api/jobs/{jobId}` | Theo dõi job | `200 JobView` |
| `POST /api/jobs/{jobId}/cancel` | Hủy có giữ tiến độ hợp lệ | `200/202 JobView` |
| `POST /api/jobs/{jobId}/resume` | Tạo generation download mới | `202 JobView` |
| `GET /api/files/{fileId}/content` | Stream bản đã xác minh | `200` bytes |
| `POST /api/files/{fileId}/replicate` | Bổ sung replica thủ công | `202 JobView` |
| `POST /api/files/{fileId}/restart` | Bỏ lượt lỗi và tải lại chủ động | `202 JobView` |
| `DELETE /api/files/{fileId}` | Xóa dữ liệu ở node hiện tại | `204` |

---

## 5. Status Codes & Errors

### 5.1 Mã nhị phân KDP/KTP

| Code | Name | Meaning |
|:----:|------|---------|
| 0 | `OK` | Lệnh cụ thể thành công |
| 1 | `BAD_REQUEST` | Payload/schema/index không hợp lệ |
| 2 | `NOT_FOUND` | Không có Manifest/chunk/bản hoàn chỉnh |
| 3 | `TOO_LARGE` | Vượt giới hạn giao thức |
| 4 | `BUSY` | Tạm hết slot xử lý |
| 5 | `INTERNAL_ERROR` | Lỗi I/O hoặc lỗi nội bộ |
| 6 | `HASH_MISMATCH` | Hash chunk/toàn file không khớp |
| 7 | `UNSUPPORTED_VERSION` | Version không hỗ trợ |
| 8 | `STORAGE_FULL` | Hết quota/dung lượng |
| 9 | `CONFLICT` | Xung đột metadata hoặc trạng thái |

Response lỗi nhị phân chỉ chứa một byte `status`, trừ khi bảng lệnh quy định khác. Header TCP sai magic, frame dở hoặc length vượt giới hạn làm connection bị đóng. Payload hợp lệ về framing nhưng sai schema nhận response lỗi tương ứng nếu server đã có đủ `reqId/type` để trả lời.

### 5.2 Mã HTTP chính

| HTTP | Meaning |
|:----:|---------|
| 200 / 202 / 204 | Đọc thành công / nhận job / xóa thành công |
| 400 | ID, JSON, tên hoặc tham số sai |
| 404 | Job hoặc dữ liệu cục bộ không tồn tại |
| 409 | Trạng thái xung đột hoặc file chưa sẵn sàng |
| 411 | Upload thiếu `Content-Length` |
| 413 | Vượt giới hạn file/body/metadata |
| 500 | Lỗi nội bộ không phân loại được |
| 503 | DHT chưa sẵn sàng hoặc hết slot nhận tác vụ |
| 507 | Quota hoặc ổ đĩa không đủ |

Lỗi xảy ra sau khi HTTP đã trả `202` được ghi trong `JobView`; server không thể thay đổi status của response cũ.

---

## 6. Sequence Diagrams

### 6.1 Join và lookup DHT

Khám phá bootstrap dùng API blocking `discover(IPv4, udpPort)`: gửi PING rỗng đến endpoint khi chưa biết Node ID. Chỉ PONG rỗng khớp RPC ID, IP/port nguồn và có sender khác chính mình mới tạo `Contact(senderId, IP, port)`; ERROR hợp lệ từ endpoint đó kết thúc RPC bằng lỗi remote. Các RPC có Contact sẵn vẫn bắt buộc khớp senderId. Dùng cùng timeout/retry/interrupt/cleanup của RPC thông thường, không thay wire format hoặc dùng Node ID giả.

Caller thêm contact vừa khám phá vào routing rồi gọi FIND_NODE với target là Node ID của mình. Contact trong FIND_NODE_RESP chỉ là ứng viên, không tự đưa vào routing như peer đã xác nhận. Lát cắt khám phá + một FIND_NODE chưa phải join hoàn chỉnh; quản lý mode/state và iterative lookup là bước sau. Endpoint check không xác thực mật mã danh tính peer.

```mermaid
sequenceDiagram
    autonumber
    participant N as Node mới
    participant B as Bootstrap
    participant P as Peer được giới thiệu
    N->>B: KDP PING
    B-->>N: PONG (same rpcId)
    N->>B: FIND_NODE(target = NodeId N)
    B-->>N: FIND_NODE_RESP(contacts)
    N->>P: FIND_NODE(target = NodeId N)
    P-->>N: FIND_NODE_RESP(contacts)
    Note over N: Gộp theo NodeId, tối đa alpha=3 RPC đang chờ
```

### 6.2 Upload và replication

```mermaid
sequenceDiagram
    autonumber
    actor C as Trình duyệt
    participant A as Node upload
    participant D as DHT peers
    participant R as Replica node
    C->>A: POST /api/uploads + file bytes
    A-->>C: 202 JobView
    A->>A: Chunk, hash, tạo Manifest, xác minh local
    A->>D: FIND_NODE(FileId) và STORE bản của A
    A->>R: PUT_MANIFEST
    R-->>A: OK + FileId
    loop Mỗi chunk
        A->>R: PUT_CHUNK(FileId, index, bytes)
        R-->>A: OK / HASH_MISMATCH / STORAGE_FULL
    end
    A->>R: COMMIT_FILE(FileId)
    R->>R: Xác minh đủ chunk và SHA-256 toàn file
    R-->>A: OK + FileId
    R->>D: STORE provider record
    Note over A: Lặp đến R=3 hoặc hết ứng viên/ngân sách
```

### 6.3 Download với provider lỗi

```mermaid
sequenceDiagram
    autonumber
    actor C as Trình duyệt
    participant A as Node tải
    participant P1 as Provider 1
    participant P2 as Provider 2
    C->>A: POST /api/downloads {fileId}
    A-->>C: 202 JobView
    A->>A: FIND_VALUE và chọn Manifest hợp lệ
    par Tải song song
        A->>P1: GET_CHUNK(index 0)
        A->>P2: GET_CHUNK(index 1)
    end
    P1-->>A: Chunk 0 hợp lệ
    P2-->>A: Chunk 1 sai hash / timeout
    A->>A: Bỏ dữ liệu lỗi, tính attempt, loại P2 trong lượt
    A->>P1: GET_CHUNK(index 1) trên connection mới
    P1-->>A: Chunk 1 hợp lệ
    A->>A: Đủ chunk, SHA-256 toàn file, chuyển COMPLETE
    C->>A: GET /api/files/{fileId}/content
    A-->>C: 200 + verified file bytes
```

---

## 7. Limits, Timeouts & Safety

| Rule | Value | Why |
|------|-------|-----|
| UDP datagram | ≤1200 byte | Tránh IP fragmentation và amplification lớn |
| UDP RPC timeout/retry | 2000 ms, tối đa 1 retry | Chịu mất gói nhưng có giới hạn |
| Lookup budget | 30000 ms | Không để lookup chạy vô hạn |
| TCP payload | ≤1048576 byte | Chặn length giả làm cạn bộ nhớ |
| TCP connect/read no-progress | 3000 / 5000 ms | Phát hiện peer không phản hồi |
| Manifest JSON | ≤524288 byte | Giới hạn parse và bộ nhớ |
| File/chunk | ≤1 GiB / 256 KiB | Giới hạn đĩa, heap và thời gian demo |
| Kết nối KTP inbound | 64 mặc định | Tài nguyên hữu hạn; vượt thì đóng ngay |
| Chunk song song | 4/file, 8/node mặc định | Hạn chế băng thông/socket và vẫn có concurrency |
| Retry chunk | Tối đa 3 attempt tính cả lần đầu | Đổi nguồn có giới hạn |
| Provider TTL/republish | 86400 / 43200 giây mặc định | Record chết tự hết hạn; node sống làm mới |
| Storage quota | 10 GiB mặc định, tính cả staging | Chống làm đầy đĩa |

V1 không xác thực peer, không TLS, không chống Sybil/NAT hoặc xóa toàn mạng. Tên file và Manifest từ peer là dữ liệu không tin cậy. Không log nội dung file; log lỗi phải rate-limit. Không giữ lock trong lúc chờ network/disk I/O.

---

## 8. Design Rationale

1. **UDP cho KDP:** RPC Kademlia nhỏ, độc lập và đi tới nhiều peer; UDP tránh duy trì nhiều connection. Đổi lại ứng dụng phải có `rpcId`, timeout, retry và chấp nhận mất gói.
2. **TCP cho KTP:** chunk cần truyền đúng thứ tự, retransmission và flow control. Tự xây độ tin cậy trên UDP làm phạm vi dự án lớn hơn nhiều.
3. **Length-prefixed framing:** chunk có thể chứa mọi byte nên delimiter cần escape và dễ sai. Length-prefix cho phép đọc chính xác frame nhưng bắt buộc giới hạn length trước cấp phát.
4. **Nhị phân cho KDP/KTP, JSON cho Manifest/API:** nhị phân giữ datagram nhỏ và truyền chunk trực tiếp; JSON dễ kiểm tra/gỡ lỗi cho metadata và client HTTP. Đánh đổi là hệ thống có hai codec cần test độc lập.
5. **DHT 256 bit và File ID là hash nội dung:** dùng cùng không gian với SHA-256, tránh cắt key; cùng nội dung khác tên có cùng File ID. Đánh đổi là phải đọc toàn file để tính/xác minh ID.
6. **Không có connection session trong KTP:** mỗi request mở connection riêng nên timeout, retry và cleanup đơn giản, nhưng tốn thêm TCP handshake. Trạng thái file/Manifest vẫn được lưu độc lập với connection.
7. **`COMMIT_FILE`:** ACK từng chunk chưa chứng minh replica hoàn chỉnh. COMMIT tạo ranh giới rõ trước khi node GET/announce file, đổi lại phải đọc và băm lại toàn file.
8. **HTTP job bất đồng bộ:** upload/download/replication có thể kéo dài hơn thời gian hợp lý của một HTTP request. `202 + JobView` cho phép client theo dõi/hủy/resume, nhưng cần registry và state machine thread-safe.
9. **Chỉ provider đầy đủ:** DHT record theo file đơn giản hơn record theo từng chunk; downloader đổi lại không tận dụng peer chỉ giữ một phần file trong v1.

Các chi tiết byte, idempotency, staging, recovery và job state phải được giữ đồng bộ với mã nguồn khi triển khai.
