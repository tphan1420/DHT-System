package kadshare.dht;

import java.util.Set;
import kadshare.model.FileId;

/** Storage supplies a thread-safe snapshot of files verified complete, never staging files. */
@FunctionalInterface
public interface LocalKeySource {
    Set<FileId> verifiedCompleteKeys();
}
