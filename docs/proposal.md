# Project Proposal — Milestone M1

## 1. Team & Topic

- **Team:** DHT-Kad (Lớp: INT1433 - 06) — Phan Tiến Thành (B23DCCN775), Lê Huy Hải (B23DCCN272)
- **Topic:** Reliable File Transfer (INSTRUCTION.md §5, đề tài 2) — **KadShare**, kho lưu trữ file phi tập trung dựa trên Kademlia DHT.

## 2. Problem

**Ai gặp vấn đề?** Nhóm người cần chia sẻ file lớn cho nhau (nhóm học tập, phòng lab, câu lạc bộ) mà không muốn phụ thuộc vào một máy chủ duy nhất.

**Hiện nay giải quyết thế nào?**
- *Dịch vụ lưu trữ tập trung (Google Drive, FTP/HTTP server):* file nằm ở một nơi. Server sập, bị gỡ hoặc hết dung lượng thì file không tải được, và toàn bộ băng thông dồn vào server.
- *BitTorrent có tracker:* tải song song được, nhưng tracker là điểm lỗi duy nhất, và người dùng phải có file `.torrent` riêng cho mỗi file.
- *IPFS:* đúng hướng nhưng là hệ thống lớn, khó nắm hết để tự cài đặt và giải thích.

**Vì sao chưa đủ?** Trong bối cảnh nhóm nhỏ, ta cần một mạng tự tổ chức: không máy chủ trung tâm, file vẫn tải được khi một số máy tắt, và dữ liệu nhận từ máy lạ vẫn kiểm chứng được.

## 3. Idea

KadShare là mạng P2P gồm các node tự tìm nhau bằng **Kademlia DHT**. File được chia thành chunk, mỗi chunk được băm SHA-256, và danh sách hash (manifest) tạo nên `fileId` của file. **DHT không chứa file**, nó chỉ lưu *provider record* ("node nào đang giữ file này"). Dữ liệu đi trực tiếp giữa các node qua TCP, tải song song từ nhiều nguồn và kiểm tra hash từng chunk. Khi upload, chunk được nhân bản lên R = 3 node để file còn tải được dù uploader tắt máy.

**Điểm đáng chú ý:** hai giao thức tự thiết kế cho hai loại lưu lượng khác nhau (UDP cho RPC điều khiển nhỏ, TCP cho dữ liệu lớn); địa chỉ theo nội dung nên không cần tin node nào; lõi Kademlia **tự cài đặt, không dùng thư viện DHT**.

## 4. Scope

| Must have (M3) | Nice to have | Out of scope |
|----------------|--------------|--------------|
| Lõi Kademlia: ID 160 bit, XOR, k-bucket, 4 RPC (`PING`, `STORE`, `FIND_NODE`, `FIND_VALUE`), lookup lặp α=3 | Tự sửa chữa bản sao (phát hiện thiếu và nhân bản lại) | Tìm file theo tên/từ khóa |
| Provider record có TTL và republish | Resume khi đứt kết nối | Mã hóa nội dung |
| Chunking, manifest, `fileId` = hash manifest | Provider từng phần (node tải dở vẫn quảng bá chunk đang có) | NAT traversal |
| Giao thức TCP: `GET_MANIFEST`, `GET_BITFIELD`, `GET_CHUNK`, `PUT_CHUNK` | Kademlia Explorer (xem routing table, đường đi lookup) | Chống Sybil, cơ chế khuyến khích |
| Nhân bản R = 3 khi upload; tải song song, kiểm tra hash, đổi nguồn khi lỗi | API KV tổng quát `PUT/GET` | Đồng bộ thư mục |
| Web UI + API HTTP/JSON trên node; cụm Docker 10–15 node | | |

## 5. Key Networking Challenge

**Giữ cho file tải được trong khi các node ra vào liên tục (churn), trong điều kiện mạng không đáng tin.** Chia thành ba vấn đề:

1. **Provider record phải "sống" đúng lúc.** Node giữ file rời mạng thì record phải tự hết hạn (TTL), node còn sống phải republish. Hướng giải quyết: TTL và chu kỳ republish cấu hình được, kiểm thử bằng cách `docker kill` node.
2. **Dữ liệu từ node lạ có thể sai hoặc không bao giờ đến.** Hướng giải quyết: băm lại từng chunk và so với manifest, kèm timeout và đổi nguồn.
3. **Ranh giới message và lỗi mạng.** TCP là luồng byte nên cần framing theo độ dài (đọc lặp đến đủ byte, giới hạn kích thước tối đa); UDP có thể mất gói, hỏng gói nên cần `rpcId`, timeout và bỏ qua gói sai định dạng.

## 6. Initial Design Sketch

- **Transport:** cả hai. UDP cho RPC Kademlia (bản tin nhỏ, nhiều node, không cần giữ kết nối). TCP cho truyền manifest và chunk (dữ liệu lớn, cần đúng thứ tự và kiểm soát luồng). Nếu đổi chunk sang UDP, ta phải tự cài truyền lại và kiểm soát luồng.
- **Message framing & format:**
  - UDP, nhị phân: `magic | version | type | rpcId | senderId | length | payload`, mỗi datagram dưới khoảng 1200 byte.
  - TCP, nhị phân: `magic | type | reqId | length | payload`, giới hạn `length` tối đa.
  - HTTP/JSON giữa trình duyệt và node của mình.
- **Các lệnh đầu tiên:**

| Lệnh | Giao thức | Hướng | Mục đích |
|------|-----------|-------|----------|
| `PING` | UDP | node → node | Kiểm tra node còn sống |
| `FIND_NODE` | UDP | node → node | Trả về k contact gần ID cho trước |
| `FIND_VALUE` | UDP | node → node | Trả về provider hoặc contact gần hơn |
| `STORE` | UDP | node → node | Thêm provider record (có TTL) |
| `GET_MANIFEST`, `GET_CHUNK` | TCP | node → node | Tải manifest, chunk |

- **Concurrency model:** một thread nhận UDP đẩy việc sang executor; mỗi kết nối TCP đến một virtual thread (Java 21); RPC đang chờ lưu trong `ConcurrentHashMap<rpcId, CompletableFuture>` kèm timeout; routing table khóa theo bucket hoặc `ReadWriteLock`; không giữ khóa khi gọi mạng.
- **Cách tổ chức client/server:** mỗi node là một tiến trình Java vừa là server (lắng nghe UDP/TCP/HTTP), vừa là client (chủ động gọi node khác). Node phục vụ Web UI tĩnh và API HTTP/JSON; trình duyệt là client điều khiển node của chính mình.
- **Language(s):** Java 21, chỉ dùng JDK cho phần mạng (`DatagramSocket`/`DatagramChannel`, `ServerSocket`, `com.sun.net.httpserver`); Maven; Docker (multi-stage, `eclipse-temurin`).

## 7. Alternatives Considered

| Option | Chosen? | Why / why not |
|--------|:-------:|---------------|
| Server file tập trung (HTTP/FTP) | ✗ | Đơn giản nhưng là điểm lỗi duy nhất và nghẽn băng thông; không có bài toán mạng phân tán để thể hiện |
| BitTorrent với tracker | ✗ | Tracker vẫn là điểm tập trung; ta muốn thay vai trò tracker bằng DHT |
| Gossip / flooding kiểu Gnutella | ✗ | Tra cứu tốn O(n) bản tin, không hợp khi mạng lớn hơn |
| Consistent hashing, danh sách node cố định | ✗ | Cần biết toàn bộ thành viên; không tự thích nghi khi node ra vào |
| Lưu cả dữ liệu file trong DHT | ✗ | Giá trị phải nhỏ để vừa datagram UDP; truyền file lớn qua UDP phải tự cài độ tin cậy |
| **Kademlia DHT (provider record) + TCP truyền chunk** | ✓ | Tra cứu O(log n), tự tổ chức, chịu churn; tách rõ DHT chỉ đường và TCP chở dữ liệu |
| Provider record theo file, không theo chunk | ✓ | File 50 MB có khoảng 200 chunk; theo chunk nghĩa là 200 lookup và 200 `STORE`. Theo file chỉ một lần, chi tiết "peer giữ chunk nào" lấy qua `GET_BITFIELD` trên TCP |

## 8. Ownership Plan

| Member | Will own (modules / documents) |
|--------|--------------------------------|
| **Phan Tiến Thành** (B23DCCN775) | **Tầng DHT (UDP), Docker & Kiểm thử:** codec frame UDP, transport và ghép RPC theo `rpcId`, routing table (k-bucket), lookup lặp, kho provider record (TTL, republish, dọn hết hạn), join/bootstrap; Docker Compose (cụm 10–15 node), script test tự động. Tài liệu: phần RPC của `protocol-design.md`, phần routing table và khóa trong `architecture.md`, kịch bản test trong `testing-guide.md` |
| **Lê Huy Hải** (B23DCCN272) | **Tầng truyền file (TCP) và giao diện:** chunking, manifest, giao thức TCP, kho chunk cục bộ, downloader song song và kiểm tra hash, nhân bản R = 3, API HTTP và Web UI. Tài liệu: phần TCP và API của `protocol-design.md`, phần luồng tải trong `architecture.md` |
| Cả hai | `proposal.md`, `ai-log.md`, `testing-guide.md`; hiểu sơ đồ tổng thể của nhau vì phần vấn đáp có thể hỏi bất kỳ chỗ nào |

## 9. Risks

| Risk | Mitigation |
|------|------------|
| Scope phình (tự sửa chữa, resume, Explorer) | Chốt must-have trước; làm "nice to have" chỉ khi lõi chạy ổn |
| Lỗi đồng thời: race, deadlock ở routing table và kho record | Ghi quy ước thứ tự khóa trong `architecture.md`; không giữ khóa khi gọi mạng; test với nhiều node chạy cùng lúc |
| UDP mất gói làm test không ổn định | Timeout và retry có giới hạn; dùng `rpcId` ghép đúng request–response |
| Docker: node không thấy nhau, cổng xung đột | Mạng compose riêng, địa chỉ bootstrap qua `.env`, mỗi node cổng và thư mục dữ liệu riêng |
| Hai module phụ thuộc lẫn nhau, một người bị chặn | Chốt giao diện giữa DHT và Transfer (bảng RPC, định dạng provider record) ngay đầu M2 |

## 10. Instructor Feedback

*(Filled in after M1 review.)*
