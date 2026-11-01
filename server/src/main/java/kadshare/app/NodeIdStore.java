package kadshare.app;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Objects;

import kadshare.model.NodeId;

/** Persistent identity; each running node must use its own data directory. */
public final class NodeIdStore {
    private NodeIdStore() {}

    public static NodeId loadOrCreate(Path dataDirectory) throws IOException {
        Path file = Objects.requireNonNull(dataDirectory).resolve("node-id.hex");
        Files.createDirectories(dataDirectory);
        try {
            return read(file);
        } catch (NoSuchFileException missing) {
            NodeId created = NodeId.random();
            byte[] bytes = (created.toHex() + "\n").getBytes(StandardCharsets.US_ASCII);
            try (FileChannel channel = FileChannel.open(file,
                    StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                ByteBuffer buffer = ByteBuffer.wrap(bytes);
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
                channel.force(true);
            } catch (FileAlreadyExistsException concurrentCreation) {
                return read(file);
            }
            // A failed/partial write is not silently replaced with a different identity.
            return created;
        }
    }

    private static NodeId read(Path file) throws IOException {
        try (InputStream input = Files.newInputStream(file)) {
            // At most 64 hex digits plus CRLF; reject oversized files without loading them.
            byte[] bytes = input.readNBytes(67);
            String text = new String(bytes, StandardCharsets.US_ASCII);
            if (bytes.length > 66 || !text.matches("[0-9a-f]{64}(\\r?\\n)?")) {
                throw new IOException("Invalid node ID file: " + file);
            }
            return NodeId.fromHex(text.strip());
        }
    }
}
