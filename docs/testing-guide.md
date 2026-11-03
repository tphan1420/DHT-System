# Testing Guide & Test Evidence

> Part 1 shows **how** to test a networked system. Part 2 is **your evidence** — graded under B1/B2.
> All results must come from actually running your system (see `INSTRUCTION.md` §7).

---

## Part 1 — How to Test

### 1.1 Manual smoke test

Start the peer network, then use the browser-facing HTTP API:

```bash
make up
curl --fail http://localhost:8080/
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
| 1 | Automated Maven suite | `cd server; mvn test` | 03/11/2026: **561 tests, 0 failures, 0 errors, 0 skipped; BUILD SUCCESS**. The suite includes API, DHT, UDP, TCP, storage, downloader, cancellation, recovery and parallel-download tests. [Screenshot](asset/01-maven-561-tests-pass.png) | ✅ |
| 2 | Several peers start and join DHT | `docker compose up --build -d`; `docker compose ps`; `docker compose logs --tail=100 bootstrap node1 node2` | Bootstrap and node1 are shown listening and reaching `DHT state: JOINED`. [Screenshot](asset/02-three-peers-joined.png) | ✅ |
| 3 | Four concurrent downloads | Upload four distinct 8 MiB files to bootstrap, then issue four `POST /api/downloads` requests concurrently to node1 | 03/11/2026: all 4 jobs reached `COMPLETE`; each verified 8,388,608 bytes and 32/32 chunks. Wall-clock time for the four client jobs: 851 ms. This is a local-Docker functional concurrency test, not a throughput benchmark. | ✅ |
| 4 | Peer killed mid-transfer | Upload 128 MiB (512 chunks) to bootstrap; start node1 download; run `docker compose kill bootstrap` after 50 ms | Node1 remained queryable and recorded terminal `FAILED` with `IO_ERROR`/`EOFException` after 37,224,448 verified bytes (142/512 chunks). Node2 HTTP root returned 200 after the kill. Bootstrap was restarted afterwards; node1/node2 had to be restarted to join it again, because automatic rejoin after bootstrap restart is not implemented. | ✅ |
| 5 | Malformed / oversized message | Maven protocol/API tests: `KdpFrameCodecTest`, `UdpTransportTest`, `KtpFrameCodecTest`, `KtpRequestHandlerTest`, `ApiServerTest`, `UploadApiServerTest` | Included in the passing Maven suite. These tests exercise malformed framing, invalid lengths/payloads and HTTP upload validation without crashing the listener. [Screenshot](asset/01-maven-561-tests-pass.png) | ✅ |
| 6 | Upload, download at another peer, verify hash | Upload/download through the web API; compare original and exported files with `Get-FileHash -Algorithm SHA256` | The two displayed SHA-256 values are identical. [Hash screenshot](asset/03-cross-peer-hash-match.png); [transfer log](asset/04-transfer-log.png) shows `VERIFIED → PUBLISHED → DOWNLOADING → VERIFYING → COMPLETE → EXPORT`. | ✅ |
| 7 | Provider TTL and republish | `ProviderRepublisherTest` within `mvn test` | 12 republisher tests passed; the Maven log recorded successful `REPUBLISH` operations. This is automated verification; a short-TTL Docker demonstration is still pending. [Screenshot](asset/01-maven-561-tests-pass.png) | ✅ (automated) |

### Notes

- Phạm vi tích hợp M3 được chốt ngày 03/11/2026 là cụm Docker 3 node theo `proposal.md`;
- The four-download result is a functional concurrency check on one local Docker host, not a throughput benchmark.
- A peer does not automatically rejoin after the bootstrap node restarts; restart the joining peer to perform a fresh bootstrap/join sequence.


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

Chưa kiểm thử TCP, UDP/DHT, concurrency, hiệu năng hoặc Docker KadShare. Test này không chứng minh các phần đó hoạt động.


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


## Manifest JSON codec — kết quả thực tế 29/10/2026

Lệnh thực tế: Maven test dùng Java 21 và cache riêng work/m2 của phiên Codex; Maven tải Jackson Core 2.21.5 lần đầu. Chạy lại từ gốc repo bằng `mvn -f server/pom.xml test`.

Kết quả: `ManifestJsonCodecTest`: 26 ca, 0 failures/errors/skipped; tổng cả bộ 74 ca, BUILD SUCCESS. Báo cáo thực tế trong `server/target/surefire-reports/`.

Đã kiểm: round-trip đúng 6 fields; reorder/whitespace; file rỗng và metadata 4096 chunk; tên Unicode/quote/emoji; thiếu/thừa/trùng/null; integer bị thay bằng string/float/scientific/bool/object/array và overflow; hash/count/size sai; expected FileId không khớp; JSON dở/sai cú pháp; trailing document, BOM, UTF-8 lỗi, escaped surrogate lỗi; đúng 524288 byte được chấp nhận, 524289 byte bị từ chối cả RAM và file; string/name/depth/hash array quá giới hạn; builder tạo từ file thật -> ghi JSON -> đọc lại, không ghi đè metadata có sẵn, nguồn/cha đích thiếu.

Ca 4096 chunk chỉ dựng metadata, không truyền file thật 1 GiB. Chưa kiểm thử process kill, disk full, atomic update, quota, TCP, DHT hoặc Docker trong bước codec này. Thành công metadata không chứng minh integrity dữ liệu file thật.


## Đồng bộ main — 30/10/2026

Đã cập nhật nhánh làm việc tới main d81ec5f (gồm PR Storage #4, PING/PONG #5 và routing table #6); chưa gộp nhánh feature/KDP-RPC riêng. Giữ nguyên mã JSON chưa commit qua stash và backup; README gộp phần mới mà không khôi phục các mục đã được nhóm xóa.

Phát hiện bản main xóa nhầm khai báo `int byteLength = StandardCharsets.UTF_8.newEncoder()` trong Manifest.validateFileName khi dọn comment, gây lỗi compile. Đã khôi phục một dòng này trên máy; chưa commit/push bản sửa.

Lần test đầu sau sửa có 87 ca, 2 errors: snapshot atomic move bị AccessDenied tại thư mục tạm sandbox và UDP PING bị timeout. Sau khi cấp quyền network và đặt java.io.tmpdir vào workspace, chạy lại toàn bộ: **87 tests, 0 failures/errors/skipped, BUILD SUCCESS**. Không sửa DHT/UDP để làm test qua.

Lệnh kiểm tra thực tế từ phiên Codex:

```powershell
mvn -o '-Dmaven.repo.local=C:\Users\Legion\Documents\Codex\2026-10-23\create-a-scheduled-task-called-weekday\work\m2' '-DargLine=-Djava.io.tmpdir=C:\Users\Legion\Documents\Codex\2026-10-23\create-a-scheduled-task-called-weekday\work\junit-sync-temp' -f server/pom.xml -B test
```

Những kiểm tra này không bao gồm Docker, lookup/RPC chưa merge hoặc truyền file TCP.


## ChunkStore giai đoạn 1 — 30/10/2026

Chạy Maven offline trên Java 21, cùng cache work/m2, quyền UDP localhost và java.io.tmpdir workspace như lần đồng bộ 30/10. Lệnh tương đương ngoài sandbox: `mvn -f server/pom.xml test`.

Kết quả thực tế: ChunkStoreTest 15 ca; cả bộ **102 tests, 0 failures/errors/skipped, BUILD SUCCESS**. Gồm kích thước 1/8191/8192/8193/262144 byte; builder file thật 600000 byte với chunk cuối ngắn; sai declaredLength bị từ chối trước read; EOF sớm, hash sai, IOException giữa stream đều không publish và sạch temp; gửi lại dữ liệu đúng idempotent, dữ liệu sai không phá bản tốt; borrowed input không bị đóng/đọc quá payload; index sai/file rỗng; thiếu/hỏng/quá dài chunk trên đĩa; 16 virtual-thread writer cùng chunk chỉ 1 STORED; writer chờ input không giữ khóa publish và không để lộ tên chính thức dở dang.

Phạm vi concurrency đã chạy là một ChunkStore instance với 16 writer cùng một chunk. Chưa đo tải lớn, nhiều process/store cùng dataDir, filesystem không hỗ trợ atomic move, quota/đĩa đầy, process kill/recovery, cancel/delete lease, toàn file COMMIT, TCP hoặc Docker. Không suy từ test chunk thành chứng minh toàn file đã sẵn sàng announce.

### ManifestStore — kiểm tra ngày 31/10/2026

12 test mới: ghi/đọc đúng vị trí không tạo chunk; mở lại store; gửi lại idempotent và giữ tên/bytes đầu; từ chối size/hash xung đột; tách FileId; metadata file rỗng; thiếu file; JSON hỏng không bị ghi đè; ID không khớp thư mục; 16 writer tương đương chỉ một STORED; hai writer xung đột giữ một bản nguyên vẹn; dùng chung dataDir với ChunkStore. Các test assert temp của store được dọn sau thành công, idempotency, conflict và lỗi bản cũ.

Maven đã được thử nhưng không có BUILD SUCCESS: Windows sandbox/JDK báo AccessDeniedException trong ZipFileSystem.close / WindowsLinkSupport.getRealPath khi đọc JAR. Không coi đó là một lần Maven test pass.

Đã biên dịch sources/tests và chạy trực tiếp JUnit Platform Launcher 1.12.1 + JUnit Jupiter 5.12.1 (cùng phiên bản dependency của pom). Runner và dependency copy cục bộ ngoài repo tại C:\Users\Legion\Documents\Codex\manifest-store-check. Compiler in được cảnh báo AccessDeniedException lúc đóng JAR nhưng tạo đủ class; JUnit đã tìm và thực thi các test. Cấu hình riêng cho lần chạy: -Djunit.jupiter.tempdir.cleanup.mode.default=NEVER và java.io.tmpdir trỏ tới workspace/work/junit-sync-temp, vì JUnit tự dọn thư mục test cũng gặp lỗi toRealPath của sandbox. Không tắt cleanup trong code store hoặc sửa test để bỏ kiểm tra cleanup.

Kết quả thực tế: 114 tests found, 114 started, 114 successful, 0 failed, 0 skipped. Log giữ ngoài repo tại C:\Users\Legion\Documents\Codex\manifest-store-check\test-results.txt. JUnit temp directories được giữ làm artifact lần chạy, không phải rác temp của store. Chưa xác nhận Maven pipeline, Docker, multi-process, fault injection đĩa, quota hoặc crash recovery; cần chạy lại mvn -f server/pom.xml test trong terminal thông thường trước commit/PR.


## Web upload integration — 02/11/2026

- `node --check server/src/main/resources/web/app.js`: exit 0.
- `mvn -f server/pom.xml -Dtest=ApiServerTest test`: 13 tests passed, no failure/error/skipped.
- Browser at `http://127.0.0.1:8080/`, using an existing running node: selected two files,
  clicked Gửi lên node, followed real upload jobs. Unicode filename `upload-ui-check-báo+cáo.txt`
  containing the five bytes `hello` returned SHA-256
  `2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824`;
  the empty file returned `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`.
  Both showed verified local storage and LOCAL_ONLY for the one-node network.
- Browser-only fetch fixtures simulated HTTP 503 and a failed poll. The UI displayed the
  rejection, then separately resumed a real job with Kiểm tra lại tác vụ; POST count stayed 1.
  These error fixtures do not claim a real DHT outage. Reload removed the fixtures afterward.
- Fixture files remain under ignored `server/target/ui-check/`; uploaded test content remains
  in ignored local node storage. No Docker runtime, real remote announce, 1 GiB file or load
  benchmark was checked for this frontend change.

## Merge main into upload API — 02/11/2026

- Base: origin/main a24dfe1 (download API/UI); upload head: bc2d8b5.
- `mvn -f server/pom.xml test`: BUILD SUCCESS; 531 tests, 0 failures/errors/skipped.
- Download API tests are retained in ApiServerTest; the 13 previous upload/static tests
  are retained in UploadApiServerTest. Two new integration tests verify:
  1. Upload bytes, GET the upload job, POST a local download job, then export identical
     bytes through the same listener; upload cancel/resume returns 409.
  2. A 60-byte upload sent one byte per 200 ms lasts over 10 seconds and still returns
     202/COMPLETE, while each reception remains within the no-progress timeout.
- Existing tests for download cancellation/resume, parallel worker cleanup, read leases,
  corrupted exports, abrupt disconnects and HTTP metadata timeout also passed.
- `node --check server/src/main/resources/web/app.js`: exit 0.
- `docker compose config --quiet`: exit 0. Docker Engine is unavailable (missing
  dockerDesktopLinuxEngine pipe), so no container build/start was verified.
- Java debugger reported startup, but the session exited and localhost:8080 refused
  the browser connection. No automatic relaunch was attempted; live UI verification
  on the merged build remains unconfirmed. Historical browser evidence above belongs
  to the earlier upload branch, not this merged backend/frontend.

## Provider republish với storage thật — 02/11/2026

Kết quả lịch sử trước khi đổi sang chu kỳ chung, sau merge main `67a1cbf` vào
`feature/dht-provider-republish` (merge commit `fdf3067`):

- `mvn -f server/pom.xml test`: **BUILD SUCCESS; 543 tests, 0 failures/errors/skipped**.
- `ProviderRepublisherTest`: 10 test đạt, gồm UDP loopback hai node với storage thật:
  recovery xác minh file rồi quảng bá; file mới chỉ được quảng bá sau commit;
  file thiếu chunk không xuất hiện; invalidate gỡ record local và record remote tự hết TTL.
  Các test còn lại bao phủ TTL peer ngắn hơn, peer đầy, nguồn rỗng/lỗi,
  chờ JOINED và shutdown khi lookup đang chờ peer im lặng, pending RPC về 0.
- `FileCommitServiceTest`: 17 test đạt, gồm snapshot bất biến, snapshot cũ không bị thay đổi,
  commit thất bại và invalidate loại key khỏi snapshot mới.
- `docker compose config --quiet`: exit 0.
- `docker info --format '{{.ServerVersion}}'`: exit 1, thiếu pipe
  `dockerDesktopLinuxEngine`. Chưa xác nhận build/start container hoặc chạy nhiều máy.

## Republish theo chu kỳ chung — 02/11/2026

- `mvn -f server/pom.xml test`: BUILD SUCCESS; **545 tests, 0 failures/errors/skipped**.

Theo yêu cầu đơn giản hóa: một worker ngủ `PROVIDER_REPUBLISH_SEC` trước mỗi lượt,
bao gồm lượt đầu; lấy snapshot file hợp lệ, cleanup provider hết hạn rồi, nếu JOINED,
lookup và STORE lần lượt tất cả file. Kết thúc lượt mới ngủ tiếp, nên khoảng cách
hai lượt bằng thời gian ngủ cộng thời gian xử lý. Không có lịch từng key hoặc điều chỉnh
chu kỳ theo TTL remote. Test TTL remote 2 giây với chu kỳ 4 giây xác nhận record có thể
hết hạn rồi xuất hiện trở lại ở lượt sau; đây là đánh đổi đã chọn để giữ code đơn giản.

- `mvn -f server/pom.xml -Dtest=ProviderRepublisherTest test`: BUILD SUCCESS,
  12 tests, 0 failures/errors/skipped.
- `docker compose config --quiet`: exit 0.
- `docker info --format '{{.ServerVersion}}'`: exit 1, thiếu pipe Docker Engine;
  chưa xác nhận container build/start.

Đọc code theo thứ tự: `run` ngủ → lấy snapshot → so snapshot trước để gỡ record local
của file đã bỏ → cleanup TTL → duyệt file khi JOINED. `publish` kiểm tra lại file/trạng thái,
lưu record RAM, lookup rồi STORE tối đa k peer; lỗi một peer không dừng các peer còn lại.
`close` interrupt và join ngoài monitor, nên ngắt được cả lúc ngủ lẫn lúc chờ RPC.
Không giữ khóa storage/provider trong lúc ngủ hoặc chờ mạng.

Câu hỏi vấn đáp:

- Vì sao vẫn có `previous`? Chỉ để biết file nào vừa bị bỏ và gỡ record local, không lưu lịch.
- File mới hoặc node vừa JOINED có gửi ngay không? Worker chờ lượt kế tiếp;
  API upload vẫn có lần announce tức thời riêng.
- Peer cấp TTL ngắn hơn chu kỳ thì sao? Record có thể hết hạn giữa hai lượt;
  cấu hình chu kỳ có đủ dư địa cho cả thời gian xử lý và TTL của các node.

Bài thực hành: đổi chu kỳ publisher trong test TTL ngắn từ 4 sang 3 giây,
chạy lại test để thấy record vẫn hết hạn và chỉ trở lại vào lượt sau.
## Download job recovery integrated with upload — 02/11/2026

- Base: origin/main 67a1cbf, with local download-job persistence/recovery changes.
- Offline Maven test run with the cached repository: BUILD SUCCESS; 546 tests,
  0 failures/errors/skipped. Includes upload, HTTP restart, job recovery and DHT/TCP resume.
- The earlier test run was interrupted after network timeouts; the completed run above
  was started after granting localhost network access. This does not establish that
  every earlier timeout was caused by sandbox restrictions.
- Cancellation fixture now signals readiness after sending the partial response,
  preventing cancellation from racing ahead of its socket-close observation setup.
- Two real NodeMain processes: upload a 600000-byte Unicode-named file on A,
  publish provider via DHT, download on B without an existing manifest, export and
  compare SHA-256. Empty-file upload/download/export also passed.
- Stop A and restart B with the same data directory: GET the original download
  Job ID returns COMPLETE; content export still matches the original SHA-256.
- Evidence is stored outside the repository under the chat workspace:
  work/integrated-recovery-tests-network.log and
  work/upload-e2e-67a1cbf/run-1793623520770/result.json.
- JavaScript syntax check and docker compose config --quiet passed. Browser button
  operations, container execution and power-loss durability were
  not verified by this change.

## Docker ba node — 02/11/2026

Bản chạy: commit `254d9b7`, Docker Engine 29.9.2.

- `docker compose config --quiet`: exit 0.
- `docker compose up --build -d`: exit 0; build image và khởi động bootstrap/node1/node2.
  Dockerfile dùng `-DskipTests`: đây là bằng chứng build/start, không phải lượt chạy Maven test.
- `docker compose ps`: cả ba container Up. `docker compose logs --no-color --tail 20`:
  bootstrap JOINED, node1/node2 JOINING rồi JOINED; mỗi node có Node ID riêng.
- `docker inspect`: IP lần chạy này bootstrap=172.18.0.2, node1=172.18.0.4,
  node2=172.18.0.3. IP động, không dùng các IP này làm cấu hình cố định.
- POST 600000 byte vào `http://127.0.0.1:8080/api/uploads` với Content-Type
  application/octet-stream, X-File-Name=docker-smoke.bin. GET job trả COMPLETE,
  localStored=true, 3/3 chunk, announceState=PUBLISHED, announceSucceeded=2/2.
- Từ container node1, dùng curl POST `/api/downloads` với cùng FileId, sau đó GET job:
  COMPLETE, verifiedBytes=600000, chunksDone=chunksTotal=3. Đây là DHT discovery
  và truyền TCP giữa hai container, không phải tải bản local của bootstrap qua cùng API.
- Từ node1 GET `/api/files/{fileId}/content`, copy bytes ra host và Get-FileHash SHA256:
  600000 byte, giống file nguồn và FileId:
  `1ee554f32ef0e579f7e270305b8e3c55085d2b66d4ced0871356abf1db223f0a`.
- Trình duyệt mở `http://127.0.0.1:8080/` và tải được trang KadShare.
  Chưa thao tác upload/download bằng trình duyệt trong lượt này; các ô thống kê
  kho/DHT vẫn là giao diện chưa đồng bộ, không suy ra từ đó node chưa JOINED.

Fixture và JSON kết quả ở `server/target/docker-smoke/` (Git bỏ qua);
file thử còn trong named volume bootstrap và node1. Giữ các container chạy để demo.
Chưa kiểm thử container restart/kill, tải lớn, 10–15 node hoặc stress;
không coi smoke test này là bằng chứng cho các phạm vi đó.

## Giao diện File/Tác vụ và log truyền file — 02/11/2026

Nhánh `feature/file-jobs-ui-transfer-logs`, tạo trước khi sửa từ main `254d9b7`.
Giữ bằng chứng Docker ba node ở mục trên; lượt này build lại container bằng mã mới.

- Bỏ trang/link peer, ba ô thống kê, node card và bảng kho chưa tích hợp.
  Trình duyệt tại localhost:8080 chỉ có File và Tác vụ; upload/download giữ API cũ.
- `node --check server/src/main/resources/web/app.js`: exit 0.
- `mvn -f server/pom.xml test`: BUILD SUCCESS; 560 tests, 0 failures/errors/skipped.
  Sau bổ sung log local-hit/export, chạy lại
  `mvn -f server/pom.xml -Dtest=ApiServerTest,UploadApiServerTest,JobRegistryTest test`:
  41 tests đạt, không lỗi.
- `docker compose config --quiet` và `docker compose up --build -d`: exit 0;
  ba container Up/JOINED, dữ liệu volume và Node ID được giữ sau recreate.
- Gửi ui-logs-smoke.bin 600000 byte bằng handler upload trên trình duyệt:
  giao diện File và Tác vụ hiển thị xác minh local, File ID và DHT 2/2.
  Log bootstrap có RECEIVING → PROCESSING → VERIFIED → ANNOUNCE PUBLISHED peers=2/2
  → FINISHED COMPLETE, cùng Job ID `5d4d9e35-1ae0-4a79-87ef-160578dc590d`.
- Dùng API ở container node1 tải File ID mới qua DHT/TCP:
  log có STARTED, LOOKUP, MANIFEST, DOWNLOADING, VERIFYING, COMPLETE;
  600000 byte, 3/3 chunk, Job ID `5a7ff504-d2d6-4eb1-8e60-5085e72d4227`.
- Export từ node1 có log EXPORT STARTED và SENT bytes=600000; copy ra host và
  SHA-256 khớp nguồn:
  `e5c105212b0e036667bcfc2fa0dfebd8ab40c3805602ee942c22b5544541ae76`.
- Các test API/registry có chạy luồng reject, disconnect, hủy và lỗi integrity;
  thấy log WARNING với mã lỗi tương ứng trong output thực tế. Không tạo thêm
  test chỉ để so sánh nguyên văn thông báo log.

Theo dõi: `docker compose logs -f`; chỉ một node: `docker compose logs -f bootstrap`.
Log dùng logger chuẩn Java, timestamp theo timezone process (container hiện UTC).
Job ID dùng để phân biệt lượt tải đồng thời; File ID dùng để nối upload/download/export.
Log pha đọc snapshot bất biến dưới khóa ngắn rồi in ngoài khóa; không log từng chunk,
không ghi nội dung hoặc tên file. Export SENT nghĩa là ghi xong response phía server.

Fixture/JSON/build log nằm trong `server/target/ui-logs-smoke/` và target (Git bỏ qua).
Container vẫn chạy để thử giao diện. Chưa chạy stress, 10–15 node hoặc benchmark log.

## Log mạng tối thiểu — 02/11/2026

Nhánh `feature/minimal-network-logs`. INFO giữ log tác vụ hiện có, thêm một dòng cho
RPC hết retry và một dòng tổng kết mỗi lượt republish có file. DEBUG mới hiện retry,
UDP malformed/hết slot/lỗi gửi và TCP connection lỗi; không ghi gói hoặc chunk thành công.
`LOG_LEVEL` được NodeConfig đọc và NodeMain áp dụng cho logger `kadshare` cùng console handler;
DEBUG tương ứng FINE của Java. Mỗi sự kiện logger dùng một dòng, không in stack trace/payload.
Khởi động và DHT state dùng console trực tiếp nên không chịu bộ lọc LOG_LEVEL.

- `mvn -f server/pom.xml test`: BUILD SUCCESS; 561 tests, 0 failures/errors/skipped.
  Có test giá trị mặc định, DEBUG/WARN/ERROR/OFF và từ chối LOG_LEVEL không hợp lệ.
- `docker compose config --quiet`, `docker compose build`: exit 0.
- Hai container tạm dùng dữ liệu dưới `/tmp`, không publish cổng host: cùng join tới UDP
  không có peer, gửi một datagram sai và một TCP header dở. INFO có TIMEOUT cuối cùng,
  không có RETRY/DROP/CONNECTION_FAILED; DEBUG có cả ba loại chi tiết. HTTP vẫn trả được trang.
- Output thực tế gồm `WARNING RPC event=TIMEOUT ... attempts=2`,
  `FINE RPC event=RETRY`, `FINE UDP event=DROP reason=MALFORMED`,
  `FINE TCP event=CONNECTION_FAILED ... cause=EOFException`.
- Script smoke đầu dừng ở kiểm tra readiness vì PowerShell coi stderr của curl là lỗi kết thúc;
  sửa script kiểm tra exit code, chạy lại smoke đạt. Không sửa cơ chế mạng để làm test qua.
- Log/build output lưu ở `server/target/minimal-logs-*.txt` và
  `server/target/minimal-network-logs-*.txt` (Git bỏ qua). Hai container tạm đã được dọn;
  chưa chạy load/flood hoặc đo chi phí logging. Hết hạn TTL vẫn cần kiểm tra kết quả lookup/test,
  không có log riêng cho từng record bị dọn.

Trong `.env`, giữ LOG_LEVEL=INFO cho demo thường; bật DEBUG khi kiểm tra lỗi rồi trả về INFO.
Permit dispatcher/TCP được trả trước khi ghi log lỗi; log không giữ khóa khi chờ console I/O.
Tổng kết republish đếm STORE thành công cho provider record; không truyền hay sao chép nội dung file.
