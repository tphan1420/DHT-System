# Testing Guide & Test Evidence

> Part 1 shows **how** to test a networked system. Part 2 is **your evidence** — graded under B1/B2.
> All results must come from actually running your system (see `INSTRUCTION.md` §7).

---

## Part 1 — How to Test

### 1.1 Manual testing with raw tools

Talk to the server directly before the client exists:

```bash
nc localhost 5000            # TCP
nc -u localhost 5000         # UDP
# then type a message in your protocol, e.g.:
{"command": "PING", "requestId": "1", "payload": {}}
```

`telnet localhost 5000` also works for TCP text protocols.

### 1.2 Concurrency / load test

Prove the server serves many clients at once. Example script (adapt the message to your protocol and framing):

```python
# tests/load_test.py — run on the host while the server is up
import os, socket, threading, time

HOST = os.getenv("CLIENT_TARGET_HOST", "localhost")
PORT = int(os.getenv("CLIENT_TARGET_PORT", "5000"))
N = int(os.getenv("N_CLIENTS", "50"))
results = []

def client(i):
    start = time.time()
    try:
        with socket.create_connection((HOST, PORT), timeout=5) as s:
            s.sendall(b'{"command": "PING", "requestId": "%d", "payload": {}}\n' % i)
            data = s.recv(4096)          # a real client must loop until a full frame arrives
            results.append((i, True, time.time() - start, data[:60]))
            time.sleep(2)                # hold the connection open to overlap with others
    except Exception as e:
        results.append((i, False, time.time() - start, str(e)))

threads = [threading.Thread(target=client, args=(i,)) for i in range(N)]
for t in threads: t.start()
for t in threads: t.join()
ok = [r for r in results if r[1]]
print(f"{len(ok)}/{N} succeeded, max latency {max(r[2] for r in ok) if ok else 0:.3f}s")
```

If the server were iterative, total time would grow with N; with real concurrency all clients are served in parallel.

### 1.3 Abnormal disconnects

| Scenario | How | Expected |
|----------|-----|----------|
| Client killed | `Ctrl+C`, `kill -9 <pid>`, or `docker kill <container>` | Server detects EOF/reset, cleans up the session, keeps serving others |
| Client goes silent | connect and send nothing | Server times out the connection (if your protocol defines it) |
| Garbage input | `head -c 100000 /dev/urandom \| nc localhost 5000` | Server rejects / closes that connection, does not crash or run out of memory |
| Server stops | `docker compose stop server` | Client shows a clear error; optionally retries with backoff |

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
| 1 | N concurrent clients | `tests/load_test.py`, N = | | |
| 2 | Client killed mid-session | | | |
| 3 | Malformed / oversized message | | | |
| 4 | Feature: *(name)* | | | |
| 5 | Feature: *(name)* | | | |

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
