# Testing Guide & Test Evidence

> Part 1 shows **how** to test a networked system. Part 2 is **your evidence** — graded under B1/B2.
> All results must come from actually running your system (see `INSTRUCTION.md` §7).

---

## Part 1 — How to Test

### 1.1 Manual smoke test

Start the peer network, then use the browser-facing HTTP API:

```bash
make up
curl --fail http://localhost:8080/api/status
docker compose ps
docker compose logs --tail=100 bootstrap node1 node2
```

KDP and KTP use binary frames, so typing JSON into `nc` or `telnet` is not a valid protocol test. Use codec integration tests or a purpose-built test peer for those ports.

### 1.2 Concurrency / load test

Prove that a peer handles overlapping KDP RPCs, KTP transfers and HTTP jobs. The test program must encode the binary frames defined in `protocol-design.md`; do not use the old newline-delimited JSON example.

Record at least: concurrency level, success/failure count, elapsed time, maximum in-flight transfers, and evidence that another peer remains responsive while transfers are active.

### 1.3 Abnormal disconnects

| Scenario | How | Expected |
|----------|-----|----------|
| Peer killed | `docker kill node1` during lookup or transfer | Other peers time out, clean up resources and remain responsive |
| Peer goes silent | A test peer opens KTP and stops making progress | Receiver enforces the read/no-progress timeout |
| Malformed frame | A test peer sends wrong magic, length or payload | Receiver rejects/closes only that request and stays alive |
| Bootstrap stops after join | `docker compose stop bootstrap` | Joined peers continue direct operations that do not require a new bootstrap |

### 1.4 Simulating a bad network

Inside a Linux container that has `iproute2` and the `NET_ADMIN` capability
(`cap_add: [NET_ADMIN]` in `docker-compose.yml`):

```bash
tc qdisc add dev eth0 root netem delay 100ms 20ms   # latency + jitter
tc qdisc change dev eth0 root netem loss 5%          # packet loss
tc qdisc del dev eth0 root                           # restore
```

---

## Part 2 — Our Test Evidence

| # | Test | Method | Result (paste output / screenshot link) | Pass? |
|:-:|------|--------|------------------------------------------|:-----:|
| 1 | N concurrent peer requests/transfers | test name and N = | | |
| 2 | Peer killed mid-transfer | | | |
| 3 | Malformed / oversized message | | | |
| 4 | Upload, replicate, uploader offline, download | | | |
| 5 | Provider TTL and republish | | | |

*(Add notes on bugs found by these tests and how you fixed them.)*
