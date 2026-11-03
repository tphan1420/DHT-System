# Project Proposal — Milestone M1

## 1. Team & Topic

- **Team:** DHT-Kad (Lớp: INT1433 - 06) — Phan Tiến Thành (B23DCCN775), Lê Huy Hải (B23DCCN272)
- **Topic:** Reliable File Transfer (INSTRUCTION.md §5, đề tài 2) — **KadShare**, kho lưu trữ file phi tập trung dựa trên Kademlia DHT.

## 2. Problem

**Tình huống:** một nhóm cần phân phối file lớn (ảnh máy ảo, dataset) cho nhiều máy cùng lúc, ví dụ phòng lab hoặc lớp học, nơi mạng nội bộ tốt nhưng đường ra Internet chậm hoặc không ổn định.

**Hiện nay:**
- *Máy chủ tập trung (Google Drive, FTP/HTTP):* mọi máy tải từ một nguồn nên nghẽn băng thông; nguồn tắt hoặc file bị gỡ thì không ai tải được.
- *BitTorrent:* tải song song, và bản hiện đại có Mainline DHT (biến thể Kademlia) nên không cần tracker. Nhưng file chỉ còn tải được khi vẫn có máy giữ nó (seeder); người upload tắt máy sớm thì file biến mất.
- *IPFS:* cùng ý tưởng (địa chỉ theo nội dung, DHT) nhưng là hệ thống lớn. KadShare là bản thu gọn, tự cài đặt để làm chủ từng cơ chế.

**Khoảng trống:** một mạng tự tổ chức, không máy chủ trung tâm, trong đó file tải được khi còn ít nhất một provider giữ bản đầy đủ, và dữ liệu từ máy lạ vẫn kiểm chứng được.

## 3. Idea

KadShare là mạng P2P gồm các node tự tìm nhau bằng **Kademlia DHT**. `fileId` là SHA-256 của toàn bộ nội dung file; file được chia thành chunk cố định 256 KiB và Manifest lưu hash SHA-256 của từng chunk. **DHT không chứa file**, chỉ lưu *provider record* ("node nào đang giữ bản đầy đủ của file này"); dữ liệu đi trực tiếp giữa các node qua TCP, tải song song và kiểm tra cả hash chunk lẫn hash toàn file. Node tải xong và xác minh có thể phục vụ file cho các node khác. Lõi Kademlia **tự cài đặt, không dùng thư viện DHT**.

## 4. Scope

| Must have (M3) | Nice to have | Out of scope |
|----------------|--------------|--------------|
| Lõi Kademlia: ID/key 256 bit, XOR, k-bucket, 4 RPC, lookup lặp α=3 | Tự sửa chữa bản sao | Tìm file theo tên/từ khóa |
| Provider record có TTL và republish | Resume khi đứt kết nối | Mã hóa, NAT traversal |
| Chunking 256 KiB, Manifest JSON, `fileId` = SHA-256 nội dung; hỗ trợ file rỗng | Provider từng phần | Chống Sybil, cơ chế khuyến khích |
| Giao thức TCP (5 request), `COMMIT_FILE`, tải song song, kiểm tra hash, đổi nguồn khi lỗi | Nhân bản chủ động R = 3 ngoài uploader; Kademlia Explorer | Đồng bộ thư mục |
| Web UI + API HTTP/JSON theo mô hình job; cụm Docker 3 node (`bootstrap`, `node1`, `node2`) | Kiểm thử mở rộng 10–15 node; API KV tổng quát | |

## 5. Key Networking Challenge

**Giữ cho file tải được khi các node ra vào liên tục (churn), trong điều kiện mạng không đáng tin:**

1. **Provider record phải hết hạn đúng lúc:** node rời mạng thì record tự hết hạn (TTL), node còn sống republish. Kiểm thử bằng `docker kill` node.
2. **Dữ liệu từ node lạ có thể sai hoặc không đến:** băm lại từng chunk, so với manifest, kèm timeout và đổi nguồn.
3. **Ranh giới message và lỗi mạng:** TCP là luồng byte nên cần framing theo độ dài (đọc lặp đến đủ byte, giới hạn kích thước); UDP cần `rpcId`, timeout và bỏ qua gói sai định dạng.

## 6. Initial Design Sketch

- **Transport:** cả hai. UDP cho RPC Kademlia (bản tin nhỏ, nhiều node, không cần giữ kết nối). TCP cho manifest và chunk (dữ liệu lớn, cần đúng thứ tự và kiểm soát luồng).
- **Framing & format:** UDP nhị phân `magic | version | type | rpcId | senderId | length | payload`, datagram tối đa 1200 byte. TCP nhị phân `magic | version | type | reqId | length | payload`, payload tối đa 1 MiB. Manifest và HTTP metadata dùng JSON UTF-8.
- **Lệnh (node → node):** UDP: `PING`, `FIND_NODE`, `FIND_VALUE`, `STORE` (provider record có TTL). TCP: `GET_MANIFEST`, `GET_CHUNK`, `PUT_MANIFEST`, `PUT_CHUNK`, `COMMIT_FILE`. Provider v1 luôn giữ bản đầy đủ nên bỏ `GET_BITFIELD`.
- **Concurrency:** một thread nhận UDP đẩy việc sang executor; mỗi kết nối TCP một virtual thread (Java 21); RPC đang chờ trong `ConcurrentHashMap<rpcId, CompletableFuture>` kèm timeout; routing table khóa theo bucket hoặc `ReadWriteLock`; không giữ khóa khi gọi mạng.
- **Mô hình P2P:** không có server trung tâm; mỗi node là một tiến trình Java vừa nhận vừa gửi KDP/KTP, đồng thời phục vụ Web UI và HTTP API. Người dùng điều khiển node bằng trình duyệt; trình duyệt không join DHT.
- **Language(s):** Java 21, chỉ dùng JDK cho phần mạng; Maven; Docker (multi-stage, `eclipse-temurin`).

## 7. Alternatives Considered

| Option | Chosen? | Why / why not |
|--------|:-------:|---------------|
| Server file tập trung | ✗ | Điểm lỗi duy nhất, nghẽn băng thông |
| BitTorrent (tracker hoặc Mainline DHT) | ✗ | Cùng họ giải pháp; chọn tự cài lõi DHT và giao thức truyền file thu gọn để làm chủ framing, concurrency và kiểm tra hash |
| Gossip / flooding | ✗ | Tra cứu tốn O(n) bản tin |
| DHT khác (Chord, Pastry) | ✗ | Cũng O(log n). Chord cần giao thức ổn định vòng khi node ra vào; Kademlia cập nhật bảng định tuyến ngay từ truy vấn nhận được và có tiền lệ thực tế (Mainline DHT, IPFS) |
| Consistent hashing, mọi node giữ danh sách thành viên | ✗ | Phải duy trì và đồng bộ danh sách thành viên |
| Lưu cả file trong DHT | ✗ | Giá trị phải vừa datagram UDP; file lớn qua UDP phải tự cài độ tin cậy |
| Provider record theo chunk | ✗ | File 50 MB khoảng 200 chunk sẽ tạo nhiều lookup/`STORE`. V1 chỉ công bố provider đã giữ và xác minh toàn file, nên một record theo file là đủ |
| **Kademlia DHT + TCP truyền chunk** | ✓ | Tra cứu O(log n), tự tổ chức, chịu churn; DHT chỉ đường, TCP chở dữ liệu |

## 8. Ownership Plan

| Member | Will own (modules / documents) |
|--------|--------------------------------|
| **Phan Tiến Thành** | **Tầng DHT (UDP), Docker, kiểm thử:** codec UDP, ghép RPC theo `rpcId`, routing table, lookup lặp, kho provider record (TTL, republish), join/bootstrap; Docker Compose cụm node và script test. Tài liệu: phần RPC của `protocol-design.md`, routing table và khóa trong `architecture.md`, kịch bản test DHT/Docker trong `testing-guide.md` |
| **Lê Huy Hải** | **Tầng truyền file (TCP), giao diện:** chunking, manifest, giao thức TCP, kho chunk, downloader song song và kiểm tra hash, API HTTP (upload/download/status), Web UI. Tài liệu: phần TCP và API của `protocol-design.md`, luồng tải trong `architecture.md`, kịch bản test tải file trong `testing-guide.md` |
| Cả hai | `proposal.md`, `ai-log.md` (mỗi người ghi phần của mình); hiểu sơ đồ tổng thể của nhau vì vấn đáp có thể hỏi bất kỳ chỗ nào |

## 9. Risks

| Risk | Mitigation |
|------|------------|
| Scope phình | Chốt must-have trước; "nice to have" chỉ làm khi lõi chạy ổn |
| Race, deadlock ở routing table và kho record | Ghi quy ước thứ tự khóa; không giữ khóa khi gọi mạng; test nhiều node cùng lúc |
| UDP mất gói làm test không ổn định | Timeout và retry có giới hạn; `rpcId` ghép đúng request–response |
| Docker: node không thấy nhau, cổng xung đột | Mạng compose riêng, bootstrap qua `.env`, mỗi node cổng và thư mục riêng |
| Hai module phụ thuộc nhau, một người bị chặn | Chốt giao diện DHT–Transfer (bảng RPC, định dạng provider record) ngay đầu M2 |

## 10. Instructor Feedback

*(Filled in after M1 review.)*
