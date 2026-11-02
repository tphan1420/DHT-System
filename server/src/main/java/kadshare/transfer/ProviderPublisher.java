package kadshare.transfer;

import kadshare.config.NodeConfig;
import kadshare.dht.Contact;
import kadshare.dht.KdpRemoteException;
import kadshare.dht.LookupEngine;
import kadshare.dht.RpcClient;
import kadshare.model.FileId;
import kadshare.model.NodeId;
import kadshare.storage.FileCommitService;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.TimeoutException;

/** Publishes only this node's verified content, using the existing STORE wire contract. */
public final class ProviderPublisher {
    public record Result(String state, int attempted, int succeeded, String error) { }
    private final NodeConfig config;
    private final LookupEngine lookup;
    private final RpcClient rpc;
    private final FileCommitService commits;

    public ProviderPublisher(NodeConfig config, LookupEngine lookup, RpcClient rpc, FileCommitService commits) {
        this.config = config;
        this.lookup = lookup;
        this.rpc = rpc;
        this.commits = commits;
    }

    public Result publish(FileId id) throws InterruptedException {
        if (!commits.isVerifiedComplete(id)) throw new IllegalStateException("File must be verified before STORE");
        NodeId key = NodeId.fromHex(id.hex());
        List<Contact> closest;
        try {
            closest = lookup.findClosest(key);
        } catch (IOException | TimeoutException | KdpRemoteException failure) {
            return new Result("FAILED", 0, 0, failure.getMessage());
        }
        int attempted = 0;
        int succeeded = 0;
        String error = null;
        for (Contact peer : closest) {
            if (attempted >= config.dhtK()) break;
            if (!commits.isVerifiedComplete(id)) {
                error = "Local content invalidated during announce";
                break;
            }
            attempted++;
            try {
                rpc.store(peer, key, config.tcpPort(), config.providerTtlSeconds());
                succeeded++;
            } catch (IOException | TimeoutException | KdpRemoteException failure) {
                error = failure.getMessage();
            }
        }
        String state = error == null ? (attempted == 0 ? "LOCAL_ONLY" : "PUBLISHED")
                : (succeeded == 0 ? "FAILED" : "PARTIAL");
        return new Result(state, attempted, succeeded, error);
    }
}
