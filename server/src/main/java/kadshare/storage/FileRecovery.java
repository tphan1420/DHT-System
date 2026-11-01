package kadshare.storage;

import kadshare.model.FileId;

import java.io.IOException;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public final class FileRecovery {
    private final Path filesDirectory;
    private final FileCommitService commitService;

    public FileRecovery(Path dataDirectory, FileCommitService commitService) {
        Path root = Objects.requireNonNull(dataDirectory, "dataDirectory")
                .toAbsolutePath().normalize();
        filesDirectory = root.resolve("files");
        this.commitService = Objects.requireNonNull(commitService, "commitService");
    }

    public Report recover() throws IOException {
        commitService.requireEmptySessionForRecovery();
        List<FileId> verified = new ArrayList<>();
        List<FileFailure> failed = new ArrayList<>();
        List<String> ignored = new ArrayList<>();
        if (Files.notExists(filesDirectory, LinkOption.NOFOLLOW_LINKS)) {
            return new Report(verified, failed, ignored);
        }
        if (!Files.isDirectory(filesDirectory, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Đường dẫn files không phải thư mục storage hợp lệ");
        }

        try (var entries = Files.newDirectoryStream(filesDirectory)) {
            for (Path entry : entries) {
                String name = entry.getFileName().toString();
                if (!Files.isDirectory(entry, LinkOption.NOFOLLOW_LINKS)) {
                    ignored.add(name);
                    continue;
                }
                FileId fileId;
                try {
                    fileId = new FileId(name);
                } catch (IllegalArgumentException exception) {
                    ignored.add(name);
                    continue;
                }
                try {
                    commitService.commit(fileId);
                    verified.add(fileId);
                } catch (IOException exception) {
                    failed.add(new FileFailure(fileId, exception));
                }
            }
        } catch (DirectoryIteratorException exception) {
            throw exception.getCause();
        }
        return new Report(verified, failed, ignored);
    }

    public record FileFailure(FileId fileId, IOException cause) {
        public FileFailure {
            Objects.requireNonNull(fileId, "fileId");
            Objects.requireNonNull(cause, "cause");
        }
    }

    public record Report(List<FileId> verifiedFiles, List<FileFailure> failedFiles,
                         List<String> ignoredEntries) {
        public Report {
            verifiedFiles = List.copyOf(verifiedFiles);
            failedFiles = List.copyOf(failedFiles);
            ignoredEntries = List.copyOf(ignoredEntries);
        }
    }
}
