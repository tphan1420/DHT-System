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



```java
var result = ManifestBuilder.build(Path.of("report.pdf"), Path.of("prepared-chunks"));
Manifest metadata = result.manifest();
List<Path> orderedChunks = result.chunks();
```



Khi lỗi, builder báo exception và có thể để lại dữ liệu chuẩn bị dở; không tự xóa thư mục của người dùng hoặc công bố provider. Chưa có quota, atomic publish, recovery, ghi JSON, lưu manifest.json, COMMIT_FILE hay TCP. Các chức năng này thuộc bước tiếp theo. File thật 1 GiB/over-limit và sửa nguồn đồng thời chưa được chạy test trong bước này.
