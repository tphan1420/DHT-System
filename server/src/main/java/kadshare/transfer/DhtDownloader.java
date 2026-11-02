package kadshare.transfer;

import kadshare.dht.LookupEngine;
import kadshare.dht.LookupTimeoutException;
import kadshare.dht.ProviderEntry;
import kadshare.dht.ProviderStore;
import kadshare.model.FileId;
import kadshare.model.Manifest;
import kadshare.model.NodeId;
import kadshare.storage.FileCommitService;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

public final class DhtDownloader {
    private final NodeId localNodeId;
    private final ProviderStore localProviders;
    private final LookupEngine lookup;
    private final Downloader downloader;
    private final FileCommitService commits;

    public DhtDownloader(NodeId localNodeId, ProviderStore localProviders, LookupEngine lookup,
                         Downloader downloader, FileCommitService commits) {
        this.localNodeId = Objects.requireNonNull(localNodeId, "localNodeId");
        this.localProviders = Objects.requireNonNull(localProviders, "localProviders");
        this.lookup = Objects.requireNonNull(lookup, "lookup");
        this.downloader = Objects.requireNonNull(downloader, "downloader");
        this.commits = Objects.requireNonNull(commits, "commits");
    }

    public Manifest download(FileId fileId) throws IOException, TimeoutException, InterruptedException {
        return download(fileId, progress -> { });
    }

    public Manifest download(FileId fileId, Consumer<DownloadProgress> observer)
            throws IOException, TimeoutException, InterruptedException {
        Objects.requireNonNull(fileId, "fileId");
        Objects.requireNonNull(observer, "observer");
        observer.accept(DownloadProgress.phase(DownloadProgress.Phase.CHECKING_LOCAL));
        if (Thread.currentThread().isInterrupted()) throw new InterruptedException("Download interrupted");
        try {
            Manifest local = commits.commit(fileId);
            observer.accept(DownloadProgress.verified(local));
            return local;
        } catch (NoSuchFileException exception) {
        }
        observer.accept(DownloadProgress.phase(DownloadProgress.Phase.LOOKUP));
        NodeId key = new NodeId(fileId.toBytes());
        List<ProviderEntry> providers = new ArrayList<>(
                localProviders.find(key, ProviderStore.MAX_PROVIDERS_PER_KEY));
        Exception lookupFailure = null;
        try {
            providers.addAll(lookup.findProviders(key));
        } catch (LookupTimeoutException exception) {
            providers.addAll(exception.partialProviders());
            lookupFailure = exception;
        } catch (IOException | TimeoutException exception) {
            lookupFailure = exception;
        }
        LinkedHashSet<InetSocketAddress> peers = new LinkedHashSet<>();
        for (ProviderEntry provider : providers) {
            if (!provider.nodeId().equals(localNodeId)) {
                peers.add(new InetSocketAddress(provider.address(), provider.tcpPort()));
            }
        }
        if (peers.isEmpty()) {
            if (lookupFailure instanceof IOException failure) {
                throw failure;
            }
            if (lookupFailure instanceof TimeoutException failure) {
                throw failure;
            }
            throw new NoProvidersException(fileId);
        }
        try {
            return downloader.download(List.copyOf(peers), fileId, observer);
        } catch (IOException exception) {
            if (lookupFailure != null) {
                exception.addSuppressed(lookupFailure);
            }
            throw exception;
        }
    }

    public static final class NoProvidersException extends IOException {
        private NoProvidersException(FileId fileId) {
            super("No remote provider found for file " + fileId.hex());
        }
    }
}
