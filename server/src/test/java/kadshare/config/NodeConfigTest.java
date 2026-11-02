package kadshare.config;

import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class NodeConfigTest {
    @Test
    void readsAndValidatesProviderRepublishInterval() {
        assertEquals(43_200, NodeConfig.fromEnvironment(Map.of()).providerRepublishSeconds());
        assertEquals(2, NodeConfig.fromEnvironment(Map.of(
                "PROVIDER_TTL_SEC", "5", "PROVIDER_REPUBLISH_SEC", "2")).providerRepublishSeconds());
        for (String invalid : new String[] {"0", "-1", "5", "6"}) {
            assertThrows(IllegalArgumentException.class, () -> NodeConfig.fromEnvironment(Map.of(
                    "PROVIDER_TTL_SEC", "5", "PROVIDER_REPUBLISH_SEC", invalid)));
        }
    }

    @Test
    void readsTcpTimeoutsAndInboundLimit() {
        NodeConfig defaults = NodeConfig.fromEnvironment(Map.of());
        assertEquals(3000, defaults.tcpConnectTimeoutMs());
        assertEquals(5000, defaults.tcpReadTimeoutMs());
        assertEquals(64, defaults.maxInboundTransfers());
        NodeConfig custom = NodeConfig.fromEnvironment(Map.of("TCP_CONNECT_TIMEOUT_MS", "123",
                "TCP_READ_TIMEOUT_MS", "456", "MAX_INBOUND_TRANSFERS", "2"));
        assertEquals(123, custom.tcpConnectTimeoutMs());
        assertEquals(456, custom.tcpReadTimeoutMs());
        assertEquals(2, custom.maxInboundTransfers());
        for (String name : new String[] {"TCP_CONNECT_TIMEOUT_MS", "TCP_READ_TIMEOUT_MS", "MAX_INBOUND_TRANSFERS"}) {
            for (String value : new String[] {"0", "-1", "invalid", "2147483648"}) {
                assertThrows(IllegalArgumentException.class,
                        () -> NodeConfig.fromEnvironment(Map.of(name, value)));
            }
        }
    }

    @Test
    void readsAndValidatesLookupParallelism() {
        assertEquals(3, NodeConfig.fromEnvironment(Map.of()).dhtAlpha());
        assertEquals(2, NodeConfig.fromEnvironment(Map.of("DHT_ALPHA", "2")).dhtAlpha());
        assertThrows(IllegalArgumentException.class,
                () -> NodeConfig.fromEnvironment(Map.of("DHT_ALPHA", "0")));
    }

    @Test
    void readsAndValidatesDispatcherLimitFromEnvironment() {
        assertEquals(256, NodeConfig.fromEnvironment(Map.of()).dhtMaxHandlers());
        assertEquals(7, NodeConfig.fromEnvironment(Map.of("DHT_MAX_HANDLERS", "7")).dhtMaxHandlers());
        assertThrows(IllegalArgumentException.class,
                () -> NodeConfig.fromEnvironment(Map.of("DHT_MAX_HANDLERS", "0")));
    }
}
