# Client Directory (Reserved)

This directory is intentionally retained for the team repository structure, but KadShare v1 does not build or run a separate command-line client.

Users control a peer through the Web UI served by that peer. The browser talks to the HTTP API documented in `docs/protocol-design.md`; it does not join the DHT and is not a Docker Compose service.
