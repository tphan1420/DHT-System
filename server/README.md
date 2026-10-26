# KadShare Node Module

This directory contains the Java peer-node application. The folder name is retained from the course starter, but every running instance is an equal KadShare peer rather than a central server.

## Expected Behavior
The node application should:
1. Bind KDP/UDP, KTP/TCP and HTTP listeners to `0.0.0.0` inside Docker using the configured ports.
2. Create a network when `NODE_MODE=create`, or join through `NODE_BOOTSTRAP` when `NODE_MODE=join`.
3. Handle overlapping peer requests and transfers safely.
4. Serve the Web UI and parse KDP/KTP messages according to `docs/protocol-design.md`.

## Docker Usage
The same Docker image runs `bootstrap`, `node1` and `node2`; only environment variables and volumes differ.

## Storage cục bộ — 23/10/2026

Đã có cấu hình Maven/Java 21 và hai utility Java thuần:

- `kadshare.util.HashUtils.sha256(Path)`: đọc theo buffer 8192 byte, trả SHA-256 hex chữ thường. Không phải định nghĩa `fileId` mạng.
- `kadshare.storage.FileChunker.split(Path, Path, int)`: nguồn, thư mục đích mới, kích thước chunk > 0; trả danh sách chunk theo thứ tự. Thư mục cha phải tồn tại. File rỗng trả danh sách rỗng.
- `FileChunker.merge(List<Path>, Path)`: ghép đúng thứ tự danh sách; không tự sort hay kiểm tra hash. File đích phải chưa tồn tại; sau khi ghép, so sánh SHA-256 với hash tin cậy.

Từ thư mục `server`, chạy `mvn compile` hoặc `mvn test`. JUnit Jupiter chỉ thuộc phạm vi test, không là dependency của mã chính. Maven tải plugin/dependency ở lần đầu.

Lưu ý: buffer dữ liệu có giới hạn, nhưng danh sách đường dẫn tăng theo số chunk. Trong lúc chia, file nguồn cần ổn định. Split không rollback thư mục khi lỗi; dữ liệu dở dang không được công bố là kho hợp lệ. Merge xóa đích do chính lần gọi tạo nếu gặp lỗi, nhưng không cung cấp atomic publish/durability khi tiến trình bị dừng đột ngột. Chưa có kiểm thử concurrent storage; đó là bước ChunkStorage tiếp theo.

Câu hỏi vấn đáp: Vì sao hash bằng buffer thay vì `readAllBytes`? Vì file lớn không nên chiếm toàn bộ RAM. Vì sao phải giữ thứ tự chunk? Hash phát hiện sai thứ tự nhưng không tự khôi phục thứ tự. Vì sao hash SHA-256 không tự chứng minh nguồn đáng tin? Vì hash kỳ vọng cũng phải đến từ nguồn/manifest đã được xác minh.

Chưa có TCP listener, DHT, manifest mạng hoặc server chạy Docker trong bước này. Dockerfile hiện vẫn là mẫu, chưa chạy được node KadShare thực tế.


## Model metadata — 26/10/2026

Đã thêm `kadshare.model.FileId` và `Manifest` theo đặc tả đầy đủ nhóm gửi ngày 26/10 (bản hợp nhất 25/10). Các utility dưới đây triển khai xử lý file/metadata cục bộ; không thay thế giao thức trong docs/protocol-design.md hoặc bộ khung node của nhóm.

- `new FileId(hex)` nhận đúng 64 ký tự `[0-9a-f]`. `fromBytes` nhận 32 byte hash đã tính, không nhận nội dung file để băm. `toBytes()` trả mảng mới. Tạo ID từ file bằng `new FileId(HashUtils.sha256(path))`.
- `Manifest` là Java record với 6 thành phần: version, fileId, fileSize, chunkSize, chunkHashes, fileName. Constructor kiểm tra version=1, size 0..1 GiB, chunk size=262144, số/hash chunk và tên 1..255 byte UTF-8. Tên `report.pdf` hợp lệ; chỉ tên đúng bằng `.`/`..` bị cấm cùng slash/backslash và control characters.
- File rỗng có 0 chunk và phải có SHA-256 nội dung rỗng. `chunkCount()`/`expectedChunkSize(index)` là tiện ích Java, không phải trường JSON mới. File 600000 byte có các chunk 262144, 262144, 75712 byte.
- `List.copyOf` bảo vệ danh sách hash. `equals` của record so cả tên; dùng `sameContentMetadata` cho so sánh idempotency bỏ qua tên.

Chưa có đọc/ghi JSON: giới hạn JSON 512 KiB, duplicate keys, trường thừa/thiếu và sai kiểu phải được kiểm tra trong codec sắp tới. Model hợp lệ không chứng minh bytes file khớp FileId. ManifestBuilder bên dưới tạo metadata từ file; commit kho vẫn chưa triển khai. Không cần dependency mới cho hai model.


## ManifestBuilder — 26/10/2026

`ManifestBuilder.build(source, directory)` trả `BuildResult(Manifest, List<Path>)`. Nguồn là file thường, ổn định trong lúc đọc; thư mục đích mới và cha đã có sẵn. Không ghi đè nguồn hoặc thư mục đích có sẵn.

Builder chia chunk cố định 262144 byte và cập nhật SHA-256 của chunk/toàn file trong cùng lượt đọc. `FileChunker.split` vẫn là utility chia thuần; builder có vòng đọc riêng vì cần cập nhật hai digest và giới hạn 1 GiB trong lúc stream. Không dùng cách split rồi đọc lại nguồn để tránh hash/bytes từ các lượt đọc khác nhau. Chunk tạm hiện giữ tên `chunk-00000000.bin`, không phải layout cuối cùng `ChunkStore`.

```java
var result = ManifestBuilder.build(Path.of("report.pdf"), Path.of("prepared-chunks"));
Manifest metadata = result.manifest();
List<Path> orderedChunks = result.chunks();
```

File rỗng tạo thư mục rỗng, không có chunk, File ID bằng SHA-256 nội dung rỗng. Buffer xử lý 8192 byte; hash chunk và toàn file băm bytes gốc, không băm chuỗi hex. Có kiểm kích thước trước/trong/sau đọc; thay đổi nội dung cùng kích thước không được phát hiện như một snapshot filesystem, nên bên gọi phải đảm bảo nguồn ổn định (sau này upload dùng staging sở hữu riêng).

Khi lỗi, builder báo exception và có thể để lại dữ liệu chuẩn bị dở; không tự xóa thư mục của người dùng hoặc công bố provider. Chưa có quota, atomic publish, recovery, ghi JSON, lưu manifest.json, COMMIT_FILE hay TCP. Các chức năng này thuộc bước tiếp theo. File thật 1 GiB/over-limit và sửa nguồn đồng thời chưa được chạy test trong bước này.
