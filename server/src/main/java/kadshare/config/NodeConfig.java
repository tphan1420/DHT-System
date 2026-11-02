package kadshare.config;

import java.nio.file.Path;
import java.util.Locale;
import java.util.Map;

public record NodeConfig(
        NodeMode mode,
        String bindAddress,
        int udpPort,
        int tcpPort,
        String httpBindAddress,
        int httpPort,
        String bootstrap,
        int dhtK,
        int providerTtlSeconds,
        int rpcTimeoutMs,
        int rpcMaxRetries,
        int dhtMaxHandlers,
        int dhtAlpha,
        int lookupBudgetMs,
        int providerRepublishSeconds,
        Path dataDirectory,
        int tcpConnectTimeoutMs,
        int tcpReadTimeoutMs,
        int maxInboundTransfers
) {
    public enum NodeMode {
        CREATE,
        JOIN
    }

    public NodeConfig {
        if (tcpConnectTimeoutMs < 1 || tcpReadTimeoutMs < 1 || maxInboundTransfers < 1) {
            throw new IllegalArgumentException("TCP timeouts and inbound connection limit must be positive");
        }
        if (bindAddress == null || bindAddress.isBlank()) {
            throw new IllegalArgumentException("NODE_BIND_ADDRESS must not be blank");
        }
        if (httpBindAddress == null || httpBindAddress.isBlank()) {
            throw new IllegalArgumentException("HTTP_BIND_ADDRESS must not be blank");
        }
        validatePort(udpPort, "NODE_UDP_PORT");
        validatePort(tcpPort, "NODE_TCP_PORT");
        validatePort(httpPort, "HTTP_PORT");
        if (dhtK < 1) {
            throw new IllegalArgumentException("DHT_K must be positive");
        }
        if (providerTtlSeconds < 1) {
            throw new IllegalArgumentException("PROVIDER_TTL_SEC must be positive");
        }
        if (providerRepublishSeconds < 1 || providerRepublishSeconds >= providerTtlSeconds) {
            throw new IllegalArgumentException("PROVIDER_REPUBLISH_SEC must be positive and less than PROVIDER_TTL_SEC");
        }
        if (rpcTimeoutMs < 1) {
            throw new IllegalArgumentException("RPC_TIMEOUT_MS must be positive");
        }
        if (rpcMaxRetries < 0) {
            throw new IllegalArgumentException("RPC_MAX_RETRIES must not be negative");
        }
        if (dhtMaxHandlers < 1) {
            throw new IllegalArgumentException("DHT_MAX_HANDLERS must be positive");
        }
        if (dhtAlpha < 1) {
            throw new IllegalArgumentException("DHT_ALPHA must be positive");
        }
        if (lookupBudgetMs < 1) {
            throw new IllegalArgumentException("DHT_LOOKUP_BUDGET_MS must be positive");
        }

        if (mode == NodeMode.JOIN && (bootstrap == null || bootstrap.isBlank())) {
            throw new IllegalArgumentException(
                    "NODE_BOOTSTRAP is required when NODE_MODE=join");
        }
    }

    public NodeConfig(NodeMode mode, String bindAddress, int udpPort, int tcpPort,
                      String httpBindAddress, int httpPort, String bootstrap, int dhtK,
                      int providerTtlSeconds, int rpcTimeoutMs, int rpcMaxRetries,
                      int dhtMaxHandlers, int dhtAlpha, int lookupBudgetMs, Path dataDirectory) {
        this(mode, bindAddress, udpPort, tcpPort, httpBindAddress, httpPort, bootstrap,
                dhtK, providerTtlSeconds, rpcTimeoutMs, rpcMaxRetries, dhtMaxHandlers,
                dhtAlpha, lookupBudgetMs, defaultRepublishSeconds(providerTtlSeconds), dataDirectory, 3000, 5000, 64);
    }

    public NodeConfig(
            NodeMode mode, String bindAddress, int udpPort, int tcpPort,
            String httpBindAddress, int httpPort, String bootstrap, int dhtK,
            int providerTtlSeconds, int rpcTimeoutMs, int rpcMaxRetries,
            int dhtMaxHandlers, int dhtAlpha, Path dataDirectory) {
        this(mode, bindAddress, udpPort, tcpPort, httpBindAddress, httpPort, bootstrap,
                dhtK, providerTtlSeconds, rpcTimeoutMs, rpcMaxRetries,
                dhtMaxHandlers, dhtAlpha, 30_000, dataDirectory);
    }

    public NodeConfig(
            NodeMode mode, String bindAddress, int udpPort, int tcpPort,
            String httpBindAddress, int httpPort, String bootstrap, int dhtK,
            int providerTtlSeconds, int rpcTimeoutMs, int rpcMaxRetries, int dhtMaxHandlers,
            Path dataDirectory) {
        this(mode, bindAddress, udpPort, tcpPort, httpBindAddress, httpPort, bootstrap,
                dhtK, providerTtlSeconds, rpcTimeoutMs, rpcMaxRetries, dhtMaxHandlers, 3, dataDirectory);
    }

    public NodeConfig(
            NodeMode mode, String bindAddress, int udpPort, int tcpPort,
            String httpBindAddress, int httpPort, String bootstrap, int dhtK,
            int providerTtlSeconds, int rpcTimeoutMs, int rpcMaxRetries, Path dataDirectory) {
        this(mode, bindAddress, udpPort, tcpPort, httpBindAddress, httpPort,
                bootstrap, dhtK, providerTtlSeconds, rpcTimeoutMs, rpcMaxRetries, 256, dataDirectory);
    }

    public NodeConfig(
            NodeMode mode, String bindAddress, int udpPort, int tcpPort,
            String httpBindAddress, int httpPort, String bootstrap, int dhtK,
            int rpcTimeoutMs, int rpcMaxRetries, Path dataDirectory) {
        this(mode, bindAddress, udpPort, tcpPort, httpBindAddress, httpPort,
                bootstrap, dhtK, 86_400, rpcTimeoutMs, rpcMaxRetries, dataDirectory);
    }

    public NodeConfig(NodeMode mode, String bindAddress, int udpPort, int tcpPort,
                      String httpBindAddress, int httpPort, String bootstrap, int dhtK,
                      int providerTtlSeconds, int rpcTimeoutMs, int rpcMaxRetries,
                      int dhtMaxHandlers, int dhtAlpha, int lookupBudgetMs,
                      int providerRepublishSeconds, Path dataDirectory) {
        this(mode, bindAddress, udpPort, tcpPort, httpBindAddress, httpPort, bootstrap,
                dhtK, providerTtlSeconds, rpcTimeoutMs, rpcMaxRetries, dhtMaxHandlers,
                dhtAlpha, lookupBudgetMs, providerRepublishSeconds, dataDirectory, 3000, 5000, 64);
    }

    public NodeConfig(NodeMode mode, String bindAddress, int udpPort, int tcpPort,
                      String httpBindAddress, int httpPort, String bootstrap, int dhtK,
                      int providerTtlSeconds, int rpcTimeoutMs, int rpcMaxRetries,
                      int dhtMaxHandlers, int dhtAlpha, int lookupBudgetMs, Path dataDirectory,
                      int tcpConnectTimeoutMs, int tcpReadTimeoutMs, int maxInboundTransfers) {
        this(mode, bindAddress, udpPort, tcpPort, httpBindAddress, httpPort, bootstrap,
                dhtK, providerTtlSeconds, rpcTimeoutMs, rpcMaxRetries, dhtMaxHandlers,
                dhtAlpha, lookupBudgetMs, defaultRepublishSeconds(providerTtlSeconds), dataDirectory,
                tcpConnectTimeoutMs, tcpReadTimeoutMs, maxInboundTransfers);
    }

    private static int defaultRepublishSeconds(int ttlSeconds) {
        return Math.max(1, Math.min(43_200, ttlSeconds / 2));
    }
    public static NodeConfig fromEnvironment() {
        return fromEnvironment(System.getenv());
    }

    public static java.util.logging.Level logLevelFromEnvironment() {
        return logLevelFromEnvironment(System.getenv());
    }

    static java.util.logging.Level logLevelFromEnvironment(Map<String, String> env) {
        return switch (value(env, "LOG_LEVEL", "INFO").toUpperCase(Locale.ROOT)) {
            case "DEBUG" -> java.util.logging.Level.FINE;
            case "INFO" -> java.util.logging.Level.INFO;
            case "WARN", "WARNING" -> java.util.logging.Level.WARNING;
            case "ERROR" -> java.util.logging.Level.SEVERE;
            case "OFF" -> java.util.logging.Level.OFF;
            default -> throw new IllegalArgumentException("LOG_LEVEL must be DEBUG, INFO, WARN, ERROR or OFF");
        };
    }

    static NodeConfig fromEnvironment(Map<String, String> env) {
        NodeMode mode = NodeMode.valueOf(
                value(env, "NODE_MODE", "create").toUpperCase(Locale.ROOT));

        return new NodeConfig(
                mode,
                value(env, "NODE_BIND_ADDRESS", "0.0.0.0"),
                port(env, "NODE_UDP_PORT", 4000),
                port(env, "NODE_TCP_PORT", 4001),
                value(env, "HTTP_BIND_ADDRESS", "127.0.0.1"),
                port(env, "HTTP_PORT", 8080),
                value(env, "NODE_BOOTSTRAP", ""),
                positiveInt(env, "DHT_K", 20),
                positiveInt(env, "PROVIDER_TTL_SEC", 86_400),
                positiveInt(env, "RPC_TIMEOUT_MS", 2_000),
                nonNegativeInt(env, "RPC_MAX_RETRIES", 1),
                positiveInt(env, "DHT_MAX_HANDLERS", 256),
                positiveInt(env, "DHT_ALPHA", 3),
                positiveInt(env, "DHT_LOOKUP_BUDGET_MS", 30_000),
                positiveInt(env, "PROVIDER_REPUBLISH_SEC", 43_200),
                Path.of(value(env, "NODE_DATA_DIR", "./data")),
                positiveInt(env, "TCP_CONNECT_TIMEOUT_MS", 3000),
                positiveInt(env, "TCP_READ_TIMEOUT_MS", 5000),
                positiveInt(env, "MAX_INBOUND_TRANSFERS", 64)
        );
    }

    private static String value(
            Map<String, String> env, String name, String defaultValue) {
        String value = env.get(name);
        return value == null || value.isBlank() ? defaultValue : value.trim();
    }

    private static int port(Map<String, String> env, String name, int defaultValue) {
        return integer(env, name, defaultValue);
    }

    private static int positiveInt(Map<String, String> env, String name, int defaultValue) {
        int parsed = integer(env, name, defaultValue);
        if (parsed < 1) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return parsed;
    }

    private static int nonNegativeInt(Map<String, String> env, String name, int defaultValue) {
        int parsed = integer(env, name, defaultValue);
        if (parsed < 0) {
            throw new IllegalArgumentException(name + " must not be negative");
        }
        return parsed;
    }

    private static int integer(Map<String, String> env, String name, int defaultValue) {
        try {
            return Integer.parseInt(value(env, name, String.valueOf(defaultValue)));
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException(name + " must be an integer", exception);
        }
    }

    private static void validatePort(int port, String name) {
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException(name + " must be between 1 and 65535");
        }
    }
}
