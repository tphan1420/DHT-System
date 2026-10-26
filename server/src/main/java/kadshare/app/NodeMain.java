package kadshare.app;

import kadshare.config.NodeConfig;

public final class NodeMain {
    public static void main(String[] args) {
        NodeConfig config = NodeConfig.fromEnvironment();
        System.out.println("Starting node in " + config.mode() + " mode");
    }
}