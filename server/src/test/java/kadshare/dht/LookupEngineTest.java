package kadshare.dht;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import kadshare.config.NodeConfig;
import kadshare.model.NodeId;
import kadshare.protocol.udp.FindNodePayloadCodec;
import kadshare.protocol.udp.FindValuePayloadCodec;
import kadshare.protocol.udp.KdpFrame;
import kadshare.protocol.udp.KdpFrameCodec;
import kadshare.protocol.udp.KdpMessageType;
import kadshare.protocol.udp.UdpTransport;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class LookupEngineTest {
    @Test
    void limitsToThreeAndRefillsBeforeSlowerPeersFinish() throws Exception {
        try (Fixture f = new Fixture(4, 5_000); Peer a = new Peer(1); Peer b = new Peer(2);
             Peer c = new Peer(4); Peer d = new Peer(8); Peer nearer = new Peer(0)) {
            a.replyGate = new CountDownLatch(1);
            b.replyGate = new CountDownLatch(1);
            c.replyGate = new CountDownLatch(1);
            a.contacts(List.of(nearer.contact));
            for (Peer peer : List.of(a, b, c, d)) f.routing.observe(peer.contact);
            var result = f.callers.submit(() -> f.lookup.findClosest(id(0)));
            try {
                for (Peer peer : List.of(a, b, c)) assertTrue(peer.received.await(1, TimeUnit.SECONDS));
                assertEquals(3, f.rpc.pendingRpcCount());
                assertEquals(0, d.requests.get());
                a.replyGate.countDown();
                assertTrue(nearer.received.await(1, TimeUnit.SECONDS));
                assertFalse(result.isDone(), "must still wait for the already-sent B and C");
                assertTrue(f.rpc.pendingRpcCount() <= 3);
            } finally {
                a.replyGate.countDown();
                b.replyGate.countDown();
                c.replyGate.countDown();
            }
            assertEquals(List.of(nearer.contact, a.contact, b.contact, c.contact),
                    result.get(2, TimeUnit.SECONDS));
            assertEquals(0, d.requests.get());
            assertEquals(0, f.rpc.pendingRpcCount());
        }
    }

    @Test
    void interruptCancelsAllThreeWorkersBeforeReturning() throws Exception {
        try (Fixture f = new Fixture(3, 60_000); Peer a = new Peer(1);
             Peer b = new Peer(2); Peer c = new Peer(4)) {
            for (Peer peer : List.of(a, b, c)) {
                peer.payload = null;
                f.routing.observe(peer.contact);
            }
            AtomicReference<Thread> coordinator = new AtomicReference<>();
            var result = f.callers.submit(() -> {
                coordinator.set(Thread.currentThread());
                return f.lookup.findClosest(id(0));
            });
            for (Peer peer : List.of(a, b, c)) assertTrue(peer.received.await(1, TimeUnit.SECONDS));
            coordinator.get().interrupt();
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> result.get(2, TimeUnit.SECONDS));
            assertInstanceOf(InterruptedException.class, failure.getCause());
            assertEquals(0, f.rpc.pendingRpcCount());
        }
    }

    @Test
    void remoteErrorUsesBackupAndDoesNotRetryFailedReferral() throws Exception {
        try (Fixture f = new Fixture(3, 1_000); Peer a = new Peer(1);
             Peer b = new Peer(2); Peer c = new Peer(4); Peer backup = new Peer(8)) {
            a.payload = new byte[] {1};
            b.contacts(List.of(backup.contact));
            backup.contacts(List.of(a.contact));
            for (Peer peer : List.of(a, b, c)) f.routing.observe(peer.contact);
            assertEquals(List.of(b.contact, c.contact, backup.contact), f.lookup.findClosest(id(0)));
            assertEquals(1, a.requests.get());
            assertEquals(1, backup.requests.get());
            assertTrue(f.routing.contactsSnapshot().contains(a.contact));
            assertEquals(0, f.rpc.pendingRpcCount());
        }
    }

    @Test
    void followsReferralsAcrossPeersAndStopsWhenClosestShortlistWasQueried() throws Exception {
        try (Fixture f = new Fixture(2, 1_000);
             Peer a = new Peer(128);
             Peer b = new Peer(64);
             Peer c = new Peer(1)) {
            a.contacts(List.of(b.contact));
            b.contacts(List.of(c.contact));
            c.contacts(List.of(a.contact, b.contact));
            f.routing.observe(a.contact);

            var result = f.callers.submit(() -> f.lookup.findClosest(id(0)));
            assertEquals(List.of(c.contact, b.contact), result.get(3, TimeUnit.SECONDS));
            assertEquals(1, a.requests.get());
            assertEquals(1, b.requests.get());
            assertEquals(1, c.requests.get());
            assertEquals(id(0), a.lastTarget.get());
            assertEquals(id(0), b.lastTarget.get());
            assertEquals(id(0), c.lastTarget.get());
            assertEquals(List.of(c.contact, b.contact, a.contact), f.routing.closestTo(id(0), 20));
            assertEquals(0, f.rpc.pendingRpcCount());
        }
    }

    @Test
    void filtersSelfAndDuplicateIdsWithoutOverwritingKnownEndpoint() throws Exception {
        try (Fixture f = new Fixture(2, 1_000); Peer a = new Peer(128)) {
            Contact otherEndpointForA = new Contact(a.contact.nodeId(), f.address, f.port);
            Contact self = new Contact(f.localId, f.address, f.port);
            a.contacts(List.of(self, a.contact, otherEndpointForA, a.contact));
            f.routing.observe(a.contact);

            List<Contact> result = f.lookup.findClosest(id(0));
            assertEquals(List.of(a.contact), result);
            assertEquals(1, a.requests.get());
            assertThrows(UnsupportedOperationException.class, () -> result.add(self));
        }
    }

    @Test
    void keepsOnlyKClosestAndDoesNotConfirmUnqueriedReferrals() throws Exception {
        try (Fixture f = new Fixture(1, 1_000);
             Peer seed = new Peer(128);
             Peer farther = new Peer(64);
             Peer nearest = new Peer(1)) {
            seed.contacts(List.of(farther.contact, nearest.contact));
            f.routing.observe(seed.contact);

            assertEquals(List.of(nearest.contact), f.lookup.findClosest(id(0)));
            assertEquals(1, seed.requests.get());
            assertEquals(1, nearest.requests.get());
            assertEquals(0, farther.requests.get());
            assertFalse(f.routing.contactsSnapshot().contains(farther.contact));
        }
    }

    @Test
    void emptyRoutingReturnsEmptyAndNullTargetIsRejected() throws Exception {
        try (Fixture f = new Fixture(2, 1_000)) {
            assertEquals(List.of(), f.lookup.findClosest(id(0)));
            assertThrows(NullPointerException.class, () -> f.lookup.findClosest(null));
            assertEquals(0, f.rpc.pendingRpcCount());
        }
    }

    @Test
    void peerTimeoutReturnsEmptyWithoutDeletingRoutingContact() throws Exception {
        try (Fixture f = new Fixture(2, 150); Peer silent = new Peer(128)) {
            silent.payload = null;
            f.routing.observe(silent.contact);

            assertEquals(List.of(), f.lookup.findClosest(id(0)));
            assertEquals(1, silent.requests.get());
            assertEquals(0, f.rpc.pendingRpcCount());
            assertEquals(List.of(silent.contact), f.routing.contactsSnapshot());
        }
    }

    @Test
    void malformedResponseIsDroppedAndPeerFailureDoesNotLeakPending() throws Exception {
        try (Fixture f = new Fixture(2, 150); Peer malformed = new Peer(128)) {
            malformed.payload = new byte[] {0, 1};
            f.routing.observe(malformed.contact);

            assertEquals(List.of(), f.lookup.findClosest(id(0)));
            assertEquals(0, f.rpc.pendingRpcCount());
            assertEquals(List.of(malformed.contact), f.routing.contactsSnapshot());
        }
    }

    @Test
    void interruptionPropagatesAndCleansPending() throws Exception {
        try (Fixture f = new Fixture(2, 60_000); Peer silent = new Peer(128)) {
            silent.payload = null;
            f.routing.observe(silent.contact);
            AtomicReference<Thread> caller = new AtomicReference<>();
            var result = f.callers.submit(() -> {
                caller.set(Thread.currentThread());
                return f.lookup.findClosest(id(0));
            });
            assertTrue(silent.received.await(1, TimeUnit.SECONDS));
            caller.get().interrupt();
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> result.get(1, TimeUnit.SECONDS));
            assertInstanceOf(InterruptedException.class, failure.getCause());
            assertEquals(0, f.rpc.pendingRpcCount());
        }
    }

    @Test
    void findValueFollowsContactsAndObservesOnlyRespondingPeers() throws Exception {
        try (Fixture f = new Fixture(1, 1_000); Peer seed = new Peer(128); Peer holder = new Peer(1)) {
            ProviderEntry provider = new ProviderEntry(id(42), f.address, 4001);
            seed.valuePayload = FindValuePayloadCodec.encodeContacts(List.of(holder.contact));
            holder.valuePayload = FindValuePayloadCodec.encodeProviders(List.of(provider));
            f.routing.observe(seed.contact);

            List<ProviderEntry> result = f.lookup.findProviders(id(0));
            assertEquals(List.of(provider), result);
            assertEquals(id(0), holder.lastTarget.get());
            assertEquals(1, seed.requests.get());
            assertEquals(1, holder.requests.get());
            assertEquals(List.of(holder.contact, seed.contact), f.routing.closestTo(id(0), 20));
            assertThrows(UnsupportedOperationException.class, () -> result.add(provider));
            assertEquals(0, f.rpc.pendingRpcCount());
        }
    }

    @Test
    void findValueStopsNewRequestsButDrainsAndDeduplicatesInFlightProviders() throws Exception {
        try (Fixture f = new Fixture(4, 2_000); Peer a = new Peer(1); Peer b = new Peer(2);
             Peer c = new Peer(4); Peer unqueried = new Peer(8)) {
            ProviderEntry shared = new ProviderEntry(id(42), f.address, 4001);
            ProviderEntry other = new ProviderEntry(id(43), f.address, 4002);
            CountDownLatch release = new CountDownLatch(1);
            for (Peer peer : List.of(a, b, c)) {
                peer.replyGate = release;
                peer.valuePayload = FindValuePayloadCodec.encodeProviders(
                        peer == b ? List.of(shared, other) : List.of(shared));
            }
            for (Peer peer : List.of(a, b, c, unqueried)) f.routing.observe(peer.contact);
            var result = f.callers.submit(() -> f.lookup.findProviders(id(0)));
            try {
                for (Peer peer : List.of(a, b, c)) assertTrue(peer.received.await(1, TimeUnit.SECONDS));
                assertEquals(3, f.rpc.pendingRpcCount());
                assertEquals(0, unqueried.requests.get());
            } finally {
                release.countDown();
            }
            assertEquals(java.util.Set.of(shared, other), java.util.Set.copyOf(result.get(2, TimeUnit.SECONDS)));
            assertEquals(2, result.get().size());
            assertEquals(0, unqueried.requests.get());
            assertEquals(0, f.rpc.pendingRpcCount());
        }
    }

    @Test
    void findValueMalformedPeerUsesBackupWithoutObservingBadReferral() throws Exception {
        try (Fixture f = new Fixture(1, 150, 1, 5_000); Peer seed = new Peer(128);
             Peer malformed = new Peer(1); Peer backup = new Peer(2)) {
            ProviderEntry provider = new ProviderEntry(id(42), f.address, 4001);
            seed.valuePayload = FindValuePayloadCodec.encodeContacts(List.of(malformed.contact, backup.contact));
            malformed.valuePayload = new byte[] {0, 0, 1}; // One provider declared, entry missing.
            backup.valuePayload = FindValuePayloadCodec.encodeProviders(List.of(provider));
            f.routing.observe(seed.contact);

            assertEquals(List.of(provider), f.lookup.findProviders(id(0)));
            assertEquals(1, malformed.requests.get());
            assertEquals(1, backup.requests.get());
            assertFalse(f.routing.contactsSnapshot().contains(malformed.contact));
            assertTrue(f.routing.contactsSnapshot().contains(backup.contact));
            assertEquals(0, f.rpc.pendingRpcCount());
        }
    }

    @Test
    void findValueWithoutProvidersTerminatesEvenWithReferralCycle() throws Exception {
        try (Fixture f = new Fixture(2, 1_000); Peer a = new Peer(128); Peer b = new Peer(1)) {
            a.valuePayload = FindValuePayloadCodec.encodeContacts(List.of(b.contact));
            b.valuePayload = FindValuePayloadCodec.encodeContacts(List.of(a.contact, b.contact));
            f.routing.observe(a.contact);
            assertEquals(List.of(), f.lookup.findProviders(id(0)));
            assertEquals(1, a.requests.get());
            assertEquals(1, b.requests.get());
            assertEquals(0, f.rpc.pendingRpcCount());
        }
        try (Fixture f = new Fixture(2, 1_000)) {
            assertEquals(List.of(), f.lookup.findProviders(id(0)));
            assertThrows(NullPointerException.class, () -> f.lookup.findProviders(null));
        }
    }

    @Test
    void nodeDeadlineCancelsLongRpcAndReturnsOnlyConfirmedPartialContacts() throws Exception {
        try (Fixture f = new Fixture(1, 60_000, 1, 1_000);
             Peer seed = new Peer(128); Peer silent = new Peer(1)) {
            seed.contacts(List.of(silent.contact));
            silent.payload = null;
            f.routing.observe(seed.contact);
            var result = f.callers.submit(() -> f.lookup.findClosest(id(0)));
            assertTrue(silent.received.await(2, TimeUnit.SECONDS));
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> result.get(3, TimeUnit.SECONDS));
            LookupTimeoutException timeout = assertInstanceOf(LookupTimeoutException.class, failure.getCause());
            assertEquals(List.of(seed.contact), timeout.partialContacts());
            assertEquals(List.of(), timeout.partialProviders());
            assertFalse(f.routing.contactsSnapshot().contains(silent.contact));
            assertEquals(0, f.rpc.pendingRpcCount());
        }
    }

    @Test
    void valueDeadlinePreservesProvidersAndCancelsRemainingRpc() throws Exception {
        try (Fixture f = new Fixture(3, 60_000, 2, 1_000); Peer a = new Peer(1);
             Peer silent = new Peer(2); Peer unqueried = new Peer(4)) {
            ProviderEntry provider = new ProviderEntry(id(42), f.address, 4001);
            a.valuePayload = FindValuePayloadCodec.encodeProviders(List.of(provider));
            silent.valuePayload = null;
            for (Peer peer : List.of(a, silent, unqueried)) f.routing.observe(peer.contact);
            var result = f.callers.submit(() -> f.lookup.findProviders(id(0)));
            assertTrue(silent.received.await(2, TimeUnit.SECONDS));
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> result.get(3, TimeUnit.SECONDS));
            LookupTimeoutException timeout = assertInstanceOf(LookupTimeoutException.class, failure.getCause());
            assertEquals(List.of(provider), timeout.partialProviders());
            assertEquals(List.of(a.contact), timeout.partialContacts());
            assertThrows(UnsupportedOperationException.class, () -> timeout.partialProviders().clear());
            assertEquals(0, unqueried.requests.get());
            assertEquals(0, f.rpc.pendingRpcCount());
        }
    }

    @Test
    void interruptingFindValueCancelsPendingRpc() throws Exception {
        try (Fixture f = new Fixture(1, 60_000); Peer silent = new Peer(1)) {
            silent.valuePayload = null;
            f.routing.observe(silent.contact);
            AtomicReference<Thread> coordinator = new AtomicReference<>();
            var result = f.callers.submit(() -> {
                coordinator.set(Thread.currentThread());
                return f.lookup.findProviders(id(0));
            });
            assertTrue(silent.received.await(1, TimeUnit.SECONDS));
            coordinator.get().interrupt();
            ExecutionException failure = assertThrows(ExecutionException.class,
                    () -> result.get(2, TimeUnit.SECONDS));
            assertInstanceOf(InterruptedException.class, failure.getCause());
            assertEquals(0, f.rpc.pendingRpcCount());
        }
    }

    private static NodeId id(int value) {
        byte[] bytes = new byte[NodeId.LENGTH_BYTES];
        bytes[bytes.length - 1] = (byte) value;
        return new NodeId(bytes);
    }

    private static final class Fixture implements AutoCloseable {
        private final NodeId localId = id(255);
        private final Inet4Address address;
        private final int port;
        private final RoutingTable routing;
        private final UdpTransport transport;
        private final RpcClient rpc;
        private final LookupEngine lookup;
        private final ExecutorService callers = Executors.newVirtualThreadPerTaskExecutor();

        private Fixture(int k, int timeoutMs) throws Exception {
            this(k, timeoutMs, 3, 30_000);
        }

        private Fixture(int k, int timeoutMs, int alpha, int budgetMs) throws Exception {
            address = (Inet4Address) InetAddress.getByName("127.0.0.1");
            try (DatagramSocket reservation = new DatagramSocket(new InetSocketAddress(address, 0))) {
                port = reservation.getLocalPort();
            }
            NodeConfig config = new NodeConfig(NodeConfig.NodeMode.CREATE, "127.0.0.1", port,
                    4001, "127.0.0.1", 8080, "", k, 86_400, timeoutMs, 0,
                    256, alpha, budgetMs, Path.of("target", "test-data"));
            routing = new RoutingTable(localId, k);
            transport = new UdpTransport(config, localId, routing);
            rpc = new RpcClient(config, localId, transport);
            lookup = new LookupEngine(config, localId, routing, rpc);
            transport.setResponseHandler(rpc);
            try {
                transport.start();
            } catch (Exception exception) {
                close();
                throw exception;
            }
        }

        @Override
        public void close() {
            rpc.close();
            transport.close();
            callers.shutdownNow();
            callers.close();
        }
    }

    /** Scripted UDP peers provide referrals, cycles or malformed responses without mocking RPC. */
    private static final class Peer implements AutoCloseable {
        private final DatagramSocket socket;
        private final Contact contact;
        private final Thread receiver;
        private final AtomicInteger requests = new AtomicInteger();
        private final AtomicReference<NodeId> lastTarget = new AtomicReference<>();
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final CountDownLatch received = new CountDownLatch(1);
        private volatile byte[] payload = FindNodePayloadCodec.encodeResponse(List.of());
        private volatile byte[] valuePayload = FindValuePayloadCodec.encodeContacts(List.of());
        private volatile CountDownLatch replyGate = new CountDownLatch(0);

        private Peer(int value) throws Exception {
            Inet4Address address = (Inet4Address) InetAddress.getByName("127.0.0.1");
            socket = new DatagramSocket(new InetSocketAddress(address, 0));
            contact = new Contact(id(value), address, socket.getLocalPort());
            receiver = Thread.ofVirtual().name("lookup-test-peer-" + value).start(this::receiveLoop);
        }

        private void contacts(List<Contact> contacts) {
            payload = FindNodePayloadCodec.encodeResponse(contacts);
        }

        private void receiveLoop() {
            try {
                while (!socket.isClosed()) {
                    byte[] bytes = new byte[1201];
                    DatagramPacket packet = new DatagramPacket(bytes, bytes.length);
                    socket.receive(packet);
                    KdpFrame request = KdpFrameCodec.decode(bytes, packet.getLength());
                    boolean findValue = request.type() == KdpMessageType.FIND_VALUE;
                    if (!findValue && request.type() != KdpMessageType.FIND_NODE) {
                        throw new IllegalArgumentException("expected lookup request");
                    }
                    lastTarget.set(FindNodePayloadCodec.decodeRequest(request.payload()));
                    requests.incrementAndGet();
                    received.countDown();
                    byte[] body = findValue ? valuePayload : payload;
                    if (body != null) {
                        replyGate.await();
                        KdpFrame response = new KdpFrame(findValue ? KdpMessageType.FIND_VALUE_RESP
                                : KdpMessageType.FIND_NODE_RESP,
                                request.rpcId(), contact.nodeId(), body);
                        byte[] out = KdpFrameCodec.encode(response);
                        socket.send(new DatagramPacket(out, out.length, packet.getAddress(), packet.getPort()));
                    }
                }
            } catch (SocketException exception) {
                if (!socket.isClosed()) {
                    failure.set(exception);
                }
            } catch (IOException | RuntimeException | InterruptedException exception) {
                failure.set(exception);
            }
        }

        @Override
        public void close() throws InterruptedException {
            socket.close();
            replyGate.countDown();
            receiver.join(1_000);
            assertFalse(receiver.isAlive(), "test peer receiver did not stop");
            assertNull(failure.get(), "test peer failed");
        }
    }
}
