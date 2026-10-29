# AI Usage Log

> **Mandatory** — see [`INSTRUCTION.md` §7](../INSTRUCTION.md#7-ai-usage-policy).
> Record the AI interactions that **mattered** — ones that produced or shaped design, code, tests or documentation
> that ended up in this repository. A few lines each is enough; you do not need to log every prompt.
>
> Write entries **as you go** (right after the session). The AI assistant configuration in this repo asks your
> assistant to remind you and to suggest a draft entry — but the "what we kept / verified" column must be yours.

---

## Log

| # | Date | Member | Tool / model | Task — what you asked | What AI produced | What you kept, changed or rejected — and how you verified it | Files |
|:-:|------|--------|--------------|-----------------------|------------------|---------------------------------------------------------------|-------|
| 1 | 17/10/2026 | Phan Tiến Thành | Gemini | Khởi tạo thông tin nhóm (Step 6) và hoàn thiện mục Team, Problem & Idea trong README.md | Soạn thảo bảng thông tin nhóm (lớp INT1433 - 06), tóm tắt bài toán chia sẻ file P2P KadShare, các thách thức kỹ thuật cốt lõi và bảng tóm tắt kiến trúc | Giữ lại toàn bộ nội dung tiếng Anh kỹ thuật cho README.md; kiểm tra đối chiếu thông tin thành viên và hiển thị Markdown | `README.md` |
| 2 | 18/10/2026 | Phan Tiến Thành | Claude | Hoàn thiện bản đề xuất Milestone 1 (docs/proposal.md) | Rà soát cấu trúc 10 mục theo tiêu chí A1, tối ưu bảng so sánh giải pháp và phân công trách nhiệm các module | Đồng ý mô hình 2 tầng giao thức (UDP cho DHT và TCP cho chunk); thống nhất phân công Thành phụ trách DHT/Docker/Test, Hải phụ trách TCP/UI | `docs/proposal.md` |
| 3 | 22/10/2026 | Phan Tiến Thành | Codex | Rà soát protocol-design theo yêu cầu M2 và rubric A2 | Chỉ ra các mâu thuẫn về stateless, BUSY, timeout, replication, partial upload và HTTP robustness | Giữ các nhận xét chính làm tiêu chí chỉnh sửa giao thức; đã đối chiếu command, status, giới hạn và luồng xử lý giữa các tài liệu | `docs/protocol-design.md`, `docs/proposal.md`, `docs/architecture.md` |
| 4 | 25/10/2026 | Phan Tiến Thành | Codex | Chuyển đặc tả KadShare đầy đủ vào template M2 và đồng bộ proposal với thiết kế mới | Soạn bản protocol cô đọng đủ 8 mục của template, thêm ba sequence diagram và design rationale; cập nhật proposal sang ID/key 256 bit, File ID theo nội dung, năm request TCP và `COMMIT_FILE`; thêm danh sách điểm cần nhóm xác nhận ở cuối bản full | Chấp nhận bản hiện tại: giữ cấu trúc 8 mục, ba sequence diagram và các thay đổi đồng bộ proposal; đổi định danh sang 256-bit, đổi cách tạo fileId; đã đối chiếu command, status, giới hạn và sơ đồ với bản full, sau đó review và thống nhất với thành viên còn lại | `docs/protocol-design.md`, `docs/proposal.md`, `protocol-design-full.md` |
| 5 | 26/10/2026 | Phan Tiến Thành | Codex | Bỏ ứng dụng CLI riêng nhưng giữ nguyên thư mục `client/`; đồng bộ cấu hình chạy và tài liệu theo Web UI trên trình duyệt | Loại service/target CLI khỏi Docker Compose và Makefile; cấu hình cụm P2P gồm `bootstrap`, `node1`, `node2`; bổ sung biến môi trường, smoke test và cập nhật proposal, protocol, architecture, README cùng testing guide theo mô hình trình duyệt điều khiển peer qua HTTP | Chấp nhận xóa CLI khỏi phiên bản hiện tại, chỉ giữ lại Web Ui để tương tác với Node | `.env.example`, `Makefile`, `docker-compose.yml`, `README.md`, `GETTING_STARTED.md`, `client/README.md`, `server/README.md`, `scripts/smoke-test.sh`, `docs/proposal.md`, `docs/protocol-design.md`, `docs/architecture.md`, `docs/testing-guide.md` |
| 6 | 26/10/2026 | Phan Tiến Thành, Lê Huy Hải | Claude, ChatGPT | Thiết kế bản đặc tả kiến trúc KadShare đầy đủ | Đề xuất và tổng hợp phạm vi, thành phần, mô hình đồng thời, shared state/locking, lifecycle, cấu hình, replication/download và kế hoạch kiểm thử | Nhóm thảo luận, chọn các quyết định phù hợp phạm vi môn học: lựa chọn phương án xử lý concurrency mode, xử lý ngoại lệ, luồng hoạt động. | `architecture-full.md`, `docs/architecture.md` |
| 7 | 27/10/2026 | Phan Tiến Thành | Codex | Triển khai lát cắt KDP/UDP `PING`–`PONG`, codec frame và test Maven | Hướng dẫn/soạn khung `KdpFrame`, `KdpFrameCodec`, `UdpTransport`, khởi động node, cùng test codec và UDP loopback | Xác minh các file và method theo đúng luồng tài liệu đã viết | `server/pom.xml`, `server/src/main/java/kadshare/protocol/udp/`, `server/src/main/java/kadshare/app/NodeMain.java`, `server/src/test/java/kadshare/protocol/udp/` |
| 8 | 28/10/2026 | Phan Tiến Thành | Codex | Xây dựng nền tảng Kademlia RoutingTable và tích hợp peer nhận từ KDP PING | Hướng dẫn/soạn `Contact`, `KBucket` LRU có khóa riêng, `RoutingTable` XOR 256 bit, cấu hình `DHT_K`, test unit và cập nhật contact từ endpoint UDP nguồn | Giữ thiết kế 256 bucket, XOR distance, LRU với ReentrantLock. Thêm cấu hình DHT_K theo đúng tài liệu đặc tả trong NodeConfig. Đã chạy test pass. | `server/src/main/java/kadshare/dht/`, `server/src/main/java/kadshare/config/NodeConfig.java`, `server/src/main/java/kadshare/protocol/udp/UdpTransport.java`, `server/src/test/java/kadshare/dht/`, `server/src/test/java/kadshare/protocol/udp/UdpTransportTest.java` |
| 9 | 28/10/2026 | Phan Tiến Thành | Codex | Lưu và đọc snapshot `routing-table.json` | Soạn `RoutingTableSnapshotStore` dùng JSON UTF-8 schema cố định, ghi qua temporary file rồi atomic move khi hỗ trợ; thêm test round-trip, file thiếu và JSON hỏng | Chưa triển khai đọc snapshot trong routingTable ngay, chạy mvn test pass tất cả các test liên quan đến snapShot đã triển khai. | `RoutingTable.java`, `RoutingTableSnapshotStore.java`, `RoutingTableSnapshotStoreTest.java`, `docs/ai-log.md` |
| 10 | 28/10/2026 | Phan Tiến Thành | Codex | Xây dựng `RpcClient` tổng quát cho KDP `PING` → `PONG`, response matching, timeout và retry | Soạn `KdpResponseHandler`, mở đường gửi/dispatch PONG ở UDP transport, `RpcClient` với pending RPC theo `rpcId`, kiểm tra peer/type/endpoint, timeout cấu hình và retry cùng request; thêm test UDP và test retry timeout. | Chạy pass 16 tests, giữ bản contract chung cho UdpTransport và RpcClient (KdpResponseHandler), thêm thời gian timeout và retries khi gửi requests | `dht/RpcClient.java`, `dht/RpcClientTest.java`, `protocol/udp/UdpTransport.java`, `config/NodeConfig.java`, `.env.example`, `docker-compose.yml` |
| 11 | 29/10/2026 | Phan Tiến Thành | Codex | Triển khai KDP `FIND_NODE` inbound/outbound | Soạn codec payload `target(32)` và response status/count/contact, xử lý request trong UDP transport, bổ sung `RpcClient.findNode`, KDP status/error và test codec, UDP, RPC loopback | Giữ xử lý inbound tại UdpTransport, tạo request và send tại RpcClient, thêm thread xử lý retry gói tin, chạy test pass 20/20 | `protocol/udp/`, `dht/RpcClient.java`, `dht/KdpRemoteException.java`, `app/NodeMain.java`, `protocol-design.md` |
| 12 | 29/10/2026 | Phan Tiến Thành | Codex | Triển khai KDP `FIND_VALUE` và RPC `STORE` | Soạn codec FIND_VALUE/STORE, `ProviderEntry`, `ProviderStore` TTL/capacity, xử lý request trong UDP transport, bổ sung `RpcClient.findValue`/`store`, cập nhật protocol và test codec, UDP, RPC loopback | *(Sinh viên tự ghi phần giữ lại, điều chỉnh và cách xác minh.)* | `protocol/udp/`, `dht/ProviderStore.java`, `dht/ProviderEntry.java`, `dht/RpcClient.java`, `config/NodeConfig.java`, `protocol-design.md` |
---

## Notable Interactions

Describe **2–5 interactions that shaped the project** (a design decision, a hard bug, a rejected suggestion).
These are likely oral-defense topics.

### N1. *(Title)*

- **Member / date / tool:**
- **Prompt (key excerpt):**
- **What the AI suggested:**
- **What we decided and why:**
- **What the AI got wrong or missed (if anything):**
