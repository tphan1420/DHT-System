package kadshare.config;

import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class NodeConfigTest {
    @Test
    void readsAndValidatesDispatcherLimitFromEnvironment() {
        assertEquals(256, NodeConfig.fromEnvironment(Map.of()).dhtMaxHandlers());
        assertEquals(7, NodeConfig.fromEnvironment(Map.of("DHT_MAX_HANDLERS", "7")).dhtMaxHandlers());
        assertThrows(IllegalArgumentException.class,
                () -> NodeConfig.fromEnvironment(Map.of("DHT_MAX_HANDLERS", "0")));
    }
}
