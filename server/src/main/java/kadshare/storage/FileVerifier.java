package kadshare.storage;

import kadshare.model.Manifest;

import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;

public final class FileVerifier {
    private FileVerifier() {
    }

    public static void verify(Manifest manifest, ChunkStore chunkStore) throws IOException {
        Objects.requireNonNull(manifest, "manifest");
        Objects.requireNonNull(chunkStore, "chunkStore");

        MessageDigest wholeDigest;
        try {
            wholeDigest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("JDK phải hỗ trợ SHA-256", exception);
        }

        for (int index = 0; index < manifest.chunkCount(); index++) {
            byte[] bytes = chunkStore.readVerified(manifest, index);
            wholeDigest.update(bytes);
        }

        String actualHash = HexFormat.of().formatHex(wholeDigest.digest());
        if (!actualHash.equals(manifest.fileId().hex())) {
            throw new FileHashMismatchException("SHA-256 toàn file không khớp File ID");
        }
    }

    public static final class FileHashMismatchException extends IOException {
        private FileHashMismatchException(String message) {
            super(message);
        }
    }

}
