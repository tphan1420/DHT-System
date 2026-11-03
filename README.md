# KadShare — Decentralized File Storage

> **Course:** Network Programming (INT1433) · PTIT · Instructor: Dr. Hung N. Dang
>
> *KadShare is a decentralized peer-to-peer file storage system using a custom Kademlia DHT for metadata discovery and direct TCP streams for reliable chunk transfer.*

👋 **New here? Read first:** [`docs/student-guide.md`](docs/student-guide.md) · 📜 Brief & grading: [`INSTRUCTION.md`](INSTRUCTION.md) · 🚀 Workflow: [`GETTING_STARTED.md`](GETTING_STARTED.md)

---

## 1. Team (mandatory)

| # | Full name | Student ID | Class | GitHub | Role |
|:-:|-----------|:----------:|:-----:|--------|------|
| 1 | Phan Tiến Thành | B23DCCN775 | INT1433 - 06 | @tphan1420 | DHT Layer (UDP), Kademlia Routing, RPC Engine, Docker & Test Scripts |
| 2 | Lê Huy Hải | B23DCCN272 | INT1433 - 06 | @Hafany1509 | File Transfer Layer (TCP), Chunking, Web UI & Storage Engine |

**Topic:** Reliable File Transfer — KadShare: Decentralized File Storage over Kademlia DHT

---

## 2. Problem & Idea (mandatory)

- **Problem:** Centralized file storage (Google Drive, FTP) suffers from single points of failure and bandwidth bottlenecks, while traditional BitTorrent still depends on centralized trackers. Small groups (study teams, research labs) need an autonomous, serverless solution to share and preserve files without trusting a central server.
- **Our idea:** KadShare is a decentralized P2P file storage system. Nodes self-organize using a custom Kademlia DHT over UDP to publish and look up provider records (`fileId -> peer contacts`). Files are split into chunks and transferred directly between peers over TCP with SHA-256 verification.
- **What makes it non-trivial:** Managing node churn (nodes leaving/joining dynamically without losing files), coordinating concurrent UDP RPC lookups ($\alpha = 3$), handling binary TCP message framing, and preventing race conditions during concurrent chunk transfers and routing table updates.
- **Out of scope:** Full-text file search by keyword, NAT traversal (STUN/TURN), and content encryption.

Full proposal: [`docs/proposal.md`](docs/proposal.md)

---

## 3. Features

- [x] **Peer discovery:** Kademlia bootstrap, routing table and iterative lookup
- [x] **Custom protocol:** specified in [`docs/protocol-design.md`](docs/protocol-design.md)
- [x] **Concurrency:** bounded concurrent DHT RPC handling and parallel iterative lookups, concurrent HTTP jobs, and parallel chunk transfers with explicit resource limits
- [x] **Robustness:** malformed messages, timeouts and abrupt source-peer disconnect handling
- [x] **Reliable transfer:** chunked TCP transfer with SHA-256 verification
- [x] **Provider discovery:** provider TTL and periodic republish
---

## 4. Architecture

```mermaid
graph LR
    B["Browser"] -->|HTTP :8080| N0["Bootstrap peer"]
    N0 <-->|KDP/UDP + KTP/TCP| N1["Peer node1"]
    N0 <-->|KDP/UDP + KTP/TCP| N2["Peer node2"]
    N1 <-->|KDP/UDP + KTP/TCP| N2
    N0 --- S0[("Local storage")]
    N1 --- S1[("Local storage")]
    N2 --- S2[("Local storage")]
```

| Aspect | Our choice | Why (one line) |
|--------|-----------|----------------|
| Language | Java 21 | Virtual threads and standard networking APIs |
| Transport | UDP + TCP + HTTP | UDP for DHT, TCP for file data, HTTP for Web UI/API |
| Framing | Fixed binary header + length prefix | Preserves message boundaries and bounds allocation |
| Concurrency model | UDP receiver + executor; virtual thread per TCP connection | Clear blocking code with explicit resource limits |

Details: [`docs/architecture.md`](docs/architecture.md)

---

## 5. Quick Start

```bash
cp .env.example .env          # or: make init
docker compose up --build -d  # start the peer network (or: make up)
docker compose logs -f        # follow node logs     (or: make logs)
# Open http://localhost:8080 in a browser
docker compose down           # stop everything      (or: make down)
```

The separate `client/` directory is retained but is not built or run in KadShare v1.

---

## 6. Demo & Test Evidence

Evidence is recorded in [`docs/testing-guide.md`](docs/testing-guide.md): Maven suite, three joined Docker peers,
cross-peer SHA-256 verification, four concurrent downloads, malformed-input coverage, and an abrupt source-peer kill.
Screenshots are in [`docs/asset/`](docs/asset/).

---

## 7. Documentation

| Document | Content |
|----------|---------|
| [`docs/proposal.md`](docs/proposal.md) | M1 — problem, idea, scope, plan |
| [`docs/protocol-design.md`](docs/protocol-design.md) | Application-layer protocol specification |
| [`docs/architecture.md`](docs/architecture.md) | Concurrency model, components, connection lifecycle |
| [`docs/testing-guide.md`](docs/testing-guide.md) | Test methods and our test evidence |
| [`docs/ai-log.md`](docs/ai-log.md) | AI usage log |

---

## 8. AI Disclosure (mandatory)

> Policy: [`INSTRUCTION.md` §7](INSTRUCTION.md#7-ai-usage-policy). Disclosing AI use never lowers your score — hiding it does.

### 8.1 Summary

| Tool / model | Used by | Used for | Files / modules | Level |
|--------------|---------|----------|-----------------|-------|
| Codex | Phan Tiến Thành, Lê Huy Hải | Design, explanations, code/test generation, review, diagnosis, and documentation | DHT/UDP, TCP/storage/transfer, API/Web UI, Docker, `docs/` | Generated |
| Claude, ChatGPT | Phan Tiến Thành, Lê Huy Hải | Design discussions, protocol/architecture review, and documentation | `docs/`, configuration, and related modules listed in the AI log | Generated / Assist |

**Levels:** **Assist** — explanations, suggestions, review; we wrote the code. **Co-write** — AI drafted parts, we
substantially rewrote. **Generated** — AI wrote most of it; we reviewed, tested and can explain it.

### 8.2 Decisions we made ourselves

- Use UDP/KDP for discovery and provider records, and length-prefixed TCP/KTP for manifests and chunks because the payloads are binary.
- Use virtual threads with semaphores instead of a bounded task queue to keep blocking code easy to inspect while limiting resource use.
- Publish provider records only after verifying the local file against both chunk hashes and the whole-file hash.
- Exclude automatic content replication from the scope: the DHT locates nodes that hold a file; it does not transfer file contents on the user's behalf.

### 8.3 Where AI was wrong — and how we found out

AI initially proposed an overly fragmented KDP/UDP architecture that split datagram reception, RPC classification, response matching, and request handling across too many layers. This made tracing failed RPCs and explaining concurrent resource management difficult during oral-defense preparation. The team identified the issue while walking through the UDP flow and tests, which involved too many unnecessary handoffs. In commit [`d9cbeed`](https://github.com/ptit-hungdn-2026/int1433-06-20261-grp-int1433-06-0003/commit/d9cbeed33ddb66d9d3042ef53db0829fe5953e0b), the team refactored to the current architecture: `UdpTransport` receives and decodes datagrams, `RpcDispatcher` controls admission and dispatch, and `RpcServer`/handlers implement the request logic. This clarified responsibilities and the points where concurrency limits apply.



### 8.4 Full log

See [`docs/ai-log.md`](docs/ai-log.md).

---

## 9. Contribution (mandatory)

| Member | Owns (modules / documents) | Key PRs / commits | AI-assisted parts | Contribution % |
|--------|----------------------------|-------------------|-------------------|:--------------:|
| Phan Tiến Thành | `dht/`, `protocol/udp/`, bootstrap/join, provider republish, Docker/config; DHT/Docker documentation | #10–14, #21, #25, #27–31 | Generated; reviewed and tested | 55% |
| Lê Huy Hải | `protocol/tcp/`, `storage/`, `transfer/`, HTTP download/export; transfer/storage documentation | #4, #15–16, #18–19, #22–23, #26 | Generated; reviewed and tested | 45% |

We confirm the table above is accurate and agreed by all members:

- [X] Member 1 - Phan Tiến Thành
- [X] Member 2 - Lê Huy Hải

---

<sub>Based on the [network-programming-starter](https://github.com/hungdn1701/network-programming-starter) template by Hung N. Dang.</sub>
