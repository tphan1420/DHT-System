# Testing Guide & Test Evidence

> Part 1 shows **how** to test a networked system. Part 2 is **your evidence** — graded under B1/B2.
> All results must come from actually running your system (see `INSTRUCTION.md` §7).

---

## Part 1 — How to Test

### 1.1 Manual smoke test

Start the peer network, then use the browser-facing HTTP API:

```bash
make up
curl --fail http://localhost:8080/api/status
docker compose ps
docker compose logs --tail=100 bootstrap node1 node2
```

KDP and KTP use binary frames, so typing JSON into `nc` or `telnet` is not a valid protocol test. Use codec integration tests or a purpose-built test peer for those ports.

### 1.2 Concurrency / load test

Prove that a peer handles overlapping KDP RPCs, KTP transfers and HTTP jobs. The test program must encode the binary frames defined in `protocol-design.md`; do not use the old newline-delimited JSON example.

Record at least: concurrency level, success/failure count, elapsed time, maximum in-flight transfers, and evidence that another peer remains responsive while transfers are active.

### 1.3 Abnormal disconnects

| Scenario | How | Expected |
|----------|-----|----------|
| Peer killed | `docker kill node1` during lookup or transfer | Other peers time out, clean up resources and remain responsive |
| Peer goes silent | A test peer opens KTP and stops making progress | Receiver enforces the read/no-progress timeout |
| Malformed frame | A test peer sends wrong magic, length or payload | Receiver rejects/closes only that request and stays alive |
| Bootstrap stops after join | `docker compose stop bootstrap` | Joined peers continue direct operations that do not require a new bootstrap |

### 1.4 Simulating a bad network

Inside a Linux container that has `iproute2` and the `NET_ADMIN` capability
(`cap_add: [NET_ADMIN]` in `docker-compose.yml`):

```bash
tc qdisc add dev eth0 root netem delay 100ms 20ms   # latency + jitter
tc qdisc change dev eth0 root netem loss 5%          # packet loss
tc qdisc del dev eth0 root                           # restore
```

---

## Part 2 — Our Test Evidence

| # | Test | Method | Result (paste output / screenshot link) | Pass? |
|:-:|------|--------|------------------------------------------|:-----:|
| 1 | N concurrent peer requests/transfers | test name and N = | | |
| 2 | Peer killed mid-transfer | | | |
| 3 | Malformed / oversized message | | | |
| 4 | Upload, replicate, uploader offline, download | | | |
| 5 | Provider TTL and republish | | | |

*(Add notes on bugs found by these tests and how you fixed them.)*

## Local Storage — kết quả thực tế ngày 23/10/2026

Môi trường: Windows, Temurin JDK 21.0.12.1, Maven 3.10.0. Mã và test được Codex tạo, chạy qua Maven; chưa phải phần Hải tự xác nhận trong AI log.

Lệnh đã chạy từ `server/` (dùng cache riêng của phiên Codex):

```powershell
mvn '-Dmaven.repo.local=C:\Users\Legion\Documents\Codex\2026-10-23\create-a-scheduled-task-called-weekday\work\m2' -B test
```

Có thể chạy lại bằng `mvn test` để dùng cache Maven mặc định trên máy.

Kết quả thực tế: **BUILD SUCCESS — Tests run: 13, Failures: 0, Errors: 0, Skipped: 0**.
Test: `server/src/test/java/kadshare/storage/FileStorageTest.java`.
Báo cáo sinh bởi Maven: `server/target/surefire-reports/` (không commit thư mục target).

Phạm vi đã kiểm tra: SHA-256 với vector chuẩn rỗng/abc; round-trip nhị phân với 0, 1, 1023, 1024, 1025, 32775 byte và chunk 1024 byte; chunk 1 byte; từ chối kích thước 0/âm; không ghi đè file/thư mục có sẵn; thiếu chunk thì xóa đích ghép dở; hash phát hiện sai thứ tự và chunk bị sửa; nguồn không tồn tại.

Chưa kiểm thử TCP, UDP/DHT, concurrency, replication, hiệu năng hoặc Docker KadShare. Test này không chứng minh các phần đó hoạt động.


## Metadata model — kết quả thực tế 26/10/2026

Chạy Maven với JDK 21, offline bằng cache của phiên Codex:

```powershell
mvn -o '-Dmaven.repo.local=C:\Users\Legion\Documents\Codex\2026-10-23\create-a-scheduled-task-called-weekday\work\m2' -f 'C:\Users\Legion\Desktop\BTL LTM\KadShare\server\pom.xml' -B test
```

Kết quả: BUILD SUCCESS; `MetadataTest`: 20 ca, `FileStorageTest`: 13 ca; tổng 33, không failure/error/skipped. Có thể chạy `mvn -f server/pom.xml test` từ gốc repo (cache mặc định có thể cần tải dependency lần đầu).

Đã kiểm tra ID hex/nhị phân và tính bất biến; dữ liệu null; file rỗng; chunk cuối của file 600000 byte; 1 byte, đúng bội và metadata 1 GiB/4096 chunk; version/size/count/hash sai; tên nguy hiểm, giới hạn byte UTF-8 và Unicode lỗi; defensive copy và so metadata bỏ qua tên. Ca metadata 1 GiB chỉ dựng model, không tạo/truyền file thật 1 GiB. Chưa kiểm thử JSON codec, mạng hoặc Storage bền vững trong bước này.


## ManifestBuilder — kết quả thực tế 26/10/2026

Chạy Maven offline cùng cache work/m2 như mục Metadata model: `ManifestBuilderTest` 15 ca; tổng cả bộ 48 ca, 0 failures/errors/skipped, BUILD SUCCESS (Java 21). Có thể chạy lại từ gốc repo: `mvn -f server/pom.xml test`.

Dữ liệu file thật được tạo trong @TempDir: 0, 1, 8191, 8192, 8193, 262143, 262144, 262145, 524288, 600000 byte. Đối chiếu hash toàn nguồn, hash và size từng chunk; merge rồi so toàn bộ byte; nguồn không đổi. Thêm kiểm tra đổi tên vẫn cùng ID, thay nội dung đổi ID, thư mục/đích đã tồn tại không bị ghi đè, nguồn thiếu/không phải file, cha đích thiếu, tham số null.

Các con số trên là dữ liệu kiểm thử, không phải benchmark. Chưa test file thật 1 GiB/vượt giới hạn, nguồn bị sửa đồng thời, đĩa đầy, quota, kill/restart, JSON hoặc mạng trong bước này. Báo cáo thực tế ở server/target/surefire-reports/ (không commit target).

### RPC/UDP regression — 29/10/2026

Lần chạy trước khi chuyển sang API blocking (bằng chứng lịch sử), từ repository root trên Windows với Java 21:

```text
mvn -f server/pom.xml clean test
Tests run: 38, Failures: 0, Errors: 0, Skipped: 0
BUILD SUCCESS
```

Trong đó `RpcClientTest` có 13 test và `UdpTransportTest` có 9 test. Các regression mới kiểm tra callback bị chặn không chặn receiver/RPC khác; cleanup trước callback; hủy future gốc ngừng retry và bỏ response muộn; hủy future con không hủy RPC gốc; shutdown đánh thức worker và từ chối RPC mới; response/cancel chạy đua 30 lượt; sai ID/sender/endpoint/type và payload malformed không chiếm pending; lỗi remote/send/timeout dọn pending; request payload sai nhận BAD_REQUEST mà không cập nhật routing; gói sai framing/version/type và PONG/ERROR malformed không nhận ERROR đáp lại. Receiver vẫn trả PONG cho request hợp lệ sau các gói lỗi. Đây là test unit/UDP loopback, không phải kết quả benchmark hoặc kiểm thử mạng Docker.

`docker compose config --quiet` trả exit code 0. `docker info --format '{{.ServerVersion}}'` thất bại vì không tìm thấy pipe `dockerDesktopLinuxEngine`; chưa kiểm thử container. Dockerfile server hiện vẫn là template chỉ chạy echo, nên kiểm tra cấu hình Compose không chứng minh node Java khởi động được trong Docker.

### Blocking RPC + dispatcher — 29/10/2026

Sau refactor, chạy thực tế từ repository root:

```text
mvn -f server/pom.xml clean test
Tests run: 46, Failures: 0, Errors: 0, Skipped: 0
BUILD SUCCESS
```

`RpcClientTest`: 15 test, gọi RPC blocking từ virtual thread do test tạo. Kiểm tra cả bốn lệnh; caller còn chờ trước response; ba caller đồng thời nhận response ngược thứ tự; timeout/retry cùng RPC ID; interrupt dọn pending và ngừng retry; caller đã interrupt không gửi; response/interrupt chạy đua 30 lượt; shutdown báo IOException và từ chối RPC mới; sai nguồn/type/payload bị bỏ; lỗi remote/send dọn pending. Future trong test là Future của tác vụ executor, không phải future do API RPC trả về.

`RpcDispatcherTest`: 4 test với handler giả cố tình chặn để kiểm tra hết slot request vẫn nhận response, hết slot response vẫn xử lý request, handler lỗi trả permit, close interrupt task và bỏ frame sau shutdown. Handler production không chờ mạng/đĩa. `NodeConfigTest`: 1 test đọc mặc định/override và từ chối giới hạn handler không dương. `UdpTransportTest`: 10 test gồm codec integration, malformed datagram/request và lifecycle transport chỉ start một lần. Các test còn lại kiểm tra routing/snapshot/payload codec.

`docker compose config --quiet` chạy lại thành công (exit 0). `docker info --format '{{.ServerVersion}}'` vẫn thất bại vì pipe Docker Engine không tồn tại, nên chưa build/run container. Đây là bằng chứng unit/UDP loopback, chưa phải benchmark hoặc xác nhận deployment.

