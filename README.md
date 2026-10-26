# KadShare — Decentralized File Storage

> **Course:** Network Programming (INT1433) · PTIT · Instructor: Dr. Hung N. Dang
>
> *KadShare is a decentralized peer-to-peer file storage system using a custom Kademlia DHT for metadata discovery and direct TCP streams for reliable chunk transfer.*

👋 **New here? Read first:** [`docs/student-guide.md`](docs/student-guide.md) · 📜 Brief & grading: [`INSTRUCTION.md`](INSTRUCTION.md) · 🚀 Workflow: [`GETTING_STARTED.md`](GETTING_STARTED.md)

> **Template note:** replace every *(italic placeholder)* below. Sections marked **(mandatory)** are required for grading.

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
- **Our idea:** KadShare is a decentralized P2P file storage system. Nodes self-organize using a custom Kademlia DHT over UDP to publish and look up provider records (`fileId -> peer contacts`). Files are split into chunks and transferred directly between peers over TCP with SHA-256 verification and replication ($R = 3$).
- **What makes it non-trivial:** Managing node churn (nodes leaving/joining dynamically without losing files), coordinating concurrent UDP RPC lookups ($\alpha = 3$), handling binary TCP message framing, and preventing race conditions during concurrent chunk transfers and routing table updates.
- **Out of scope:** Full-text file search by keyword, NAT traversal (STUN/TURN), and content encryption.

Full proposal: [`docs/proposal.md`](docs/proposal.md)

---

## 3. Features

- [ ] **Peer discovery:** Kademlia bootstrap, routing table and iterative lookup
- [ ] **Custom protocol:** specified in [`docs/protocol-design.md`](docs/protocol-design.md)
- [ ] **Concurrency:** many peer requests and file transfers at once; thread-safe shared state
- [ ] **Robustness:** abrupt disconnects, malformed messages, timeouts
- [ ] **Reliable transfer:** chunked TCP transfer with SHA-256 verification
- [ ] **Availability:** provider TTL/republish and three replicas outside the uploader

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

*(Screenshots or terminal output of: several peers at once, abrupt disconnect handling, your concurrency test.
Put images in `docs/asset/`. Full results: [`docs/testing-guide.md`](docs/testing-guide.md).)*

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
| *(e.g., Claude)* | *(member)* | *(e.g., draft protocol table, review locking code)* | *(paths)* | *(Assist / Co-write / Generated)* |

**Levels:** **Assist** — explanations, suggestions, review; we wrote the code. **Co-write** — AI drafted parts, we
substantially rewrote. **Generated** — AI wrote most of it; we reviewed, tested and can explain it.

### 8.2 Decisions we made ourselves

*(Key design decisions made by the team, possibly after comparing AI-suggested options. E.g., "Chose length-prefixed
framing over newline-delimited because file chunks may contain `\n`.")*

### 8.3 Where AI was wrong — and how we found out

*(At least one concrete example: a bug, wrong assumption or bad design from AI, and how you detected and fixed it.)*

### 8.4 Full log

See [`docs/ai-log.md`](docs/ai-log.md).

---

## 9. Contribution (mandatory)

| Member | Owns (modules / documents) | Key PRs / commits | AI-assisted parts | Contribution % |
|--------|----------------------------|-------------------|-------------------|:--------------:|
| | *(e.g., `server/src/session/`, `docs/architecture.md`)* | *(e.g., #3, #7)* | *(e.g., protocol parser — Co-write)* | |
| | | | | |
| | | | | |

We confirm the table above is accurate and agreed by all members:

- [ ] Member 1
- [ ] Member 2
- [ ] Member 3

---

<sub>Based on the [network-programming-starter](https://github.com/hungdn1701/network-programming-starter) template by Hung N. Dang.</sub>
