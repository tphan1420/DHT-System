package kadshare.protocol.tcp;

import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.model.StatusCode;
import kadshare.storage.ChunkStore;
import kadshare.storage.FileCommitService;
import kadshare.storage.FileStateStore;
import kadshare.storage.ManifestBuilder;
import kadshare.storage.ManifestStore;
import kadshare.util.HashUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

class ChunkClientIntegrationTest {
    @TempDir Path temporary;

    private record Node(ManifestStore manifests, ChunkStore chunks,
                        FileCommitService commits, TcpServer server) implements AutoCloseable {
        InetSocketAddress address() {
            return new InetSocketAddress(InetAddress.getLoopbackAddress(), server.localPort());
        }
        @Override
        public void close() {
            server.close();
        }
    }

    private Node startNode(String name) throws Exception {
        Path root = temporary.resolve(name);
        ManifestStore manifests = new ManifestStore(root);
        ChunkStore chunks = new ChunkStore(root);
        FileCommitService commits = new FileCommitService(manifests, chunks, new FileStateStore(root));
        TcpServer server = new TcpServer(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0),
                manifests, chunks, commits, 16, 5000);
        server.start();
        return new Node(manifests, chunks, commits, server);
    }

    @Test
    void usesAllFiveCommandsToReplicateAndDownloadVerifiedFile() throws Exception {
        byte[] original = new byte[600_000];
        new Random(77).nextBytes(original);
        Path sourceFile = temporary.resolve("sample.bin");
        Files.write(sourceFile, original);
        var built = ManifestBuilder.build(sourceFile, temporary.resolve("staging"));
        Manifest expected = built.manifest();
        ChunkClient client = new ChunkClient();
        try (Node source = startNode("source"); Node receiver = startNode("receiver")) {
            source.manifests().put(expected);
            for (int index = 0; index < expected.chunkCount(); index++) {
                try (InputStream input = Files.newInputStream(built.chunks().get(index))) {
                    source.chunks().put(expected, index, input, expected.expectedChunkSize(index));
                }
            }
            source.commits().commit(expected.fileId());
            Manifest remote = client.getManifest(source.address(), expected.fileId());
            assertEquals(expected, remote);
            assertEquals(expected.fileId(), client.putManifest(receiver.address(), remote));
            assertEquals(StatusCode.NOT_FOUND, assertThrows(KtpRemoteException.class,
                    () -> client.getManifest(receiver.address(), remote.fileId())).status());
            for (int index = 0; index < remote.chunkCount(); index++) {
                client.putChunk(receiver.address(), remote, index, source.chunks());
                client.putChunk(receiver.address(), remote, index, source.chunks());
            }
            assertFalse(receiver.commits().isVerifiedComplete(remote.fileId()));
            assertEquals(remote.fileId(), client.commitFile(receiver.address(), remote.fileId()));
            assertEquals(remote.fileId(), client.commitFile(receiver.address(), remote.fileId()));
            assertEquals(remote, client.getManifest(receiver.address(), remote.fileId()));
            Path downloadRoot = temporary.resolve("download");
            ManifestStore downloadedManifests = new ManifestStore(downloadRoot);
            ChunkStore downloadedChunks = new ChunkStore(downloadRoot);
            FileCommitService downloadedCommits = new FileCommitService(downloadedManifests,
                    downloadedChunks, new FileStateStore(downloadRoot));
            downloadedManifests.put(remote);
            ByteArrayOutputStream assembled = new ByteArrayOutputStream();
            for (int index = 0; index < remote.chunkCount(); index++) {
                assertEquals(ChunkStore.PutResult.STORED,
                        client.getChunk(receiver.address(), remote, index, downloadedChunks));
                assertEquals(ChunkStore.PutResult.ALREADY_PRESENT,
                        client.getChunk(receiver.address(), remote, index, downloadedChunks));
                assembled.write(downloadedChunks.readVerified(remote, index));
            }
            assertFalse(downloadedCommits.isVerifiedComplete(remote.fileId()));
            downloadedCommits.commit(remote.fileId());
            assertTrue(downloadedCommits.isVerifiedComplete(remote.fileId()));
            assertArrayEquals(original, assembled.toByteArray());
            Path downloaded = temporary.resolve("downloaded.bin");
            Files.write(downloaded, assembled.toByteArray());
            assertEquals(remote.fileId().hex(), HashUtils.sha256(downloaded));
        }
    }

    @Test
    void transfersEmptyFileWithoutAnyChunkRequests() throws Exception {
        Manifest manifest = new Manifest(1, new FileId(FileId.EMPTY_SHA256),
                0, Manifest.CHUNK_SIZE, List.of(), "empty.bin");
        ChunkClient client = new ChunkClient();
        try (Node node = startNode("empty")) {
            assertEquals(manifest.fileId(), client.putManifest(node.address(), manifest));
            assertEquals(manifest.fileId(), client.commitFile(node.address(), manifest.fileId()));
            assertEquals(manifest, client.getManifest(node.address(), manifest.fileId()));
        }
    }
}
