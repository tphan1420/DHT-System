package kadshare.config;

import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class NodeConfigTest {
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
