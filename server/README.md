# KadShare Node Module

This directory contains the Java peer-node application. The folder name is retained from the course starter, but every running instance is an equal KadShare peer rather than a central server.

## Expected Behavior
The node application should:
1. Bind KDP/UDP, KTP/TCP and HTTP listeners to `0.0.0.0` inside Docker using the configured ports.
2. Create a network when `NODE_MODE=create`, or join through `NODE_BOOTSTRAP` when `NODE_MODE=join`.
3. Handle overlapping peer requests and transfers safely.
4. Serve the Web UI and parse KDP/KTP messages according to `docs/protocol-design.md`.

## Docker Usage
The same Docker image runs `bootstrap`, `node1` and `node2`; only environment variables and volumes differ.
