# AGENTS.md

Instructions for AI coding assistants working in this repository. Most assistants read this file automatically;
if yours does not, point it here.

## Context

This is a **graded university team project** for Network Programming (INT1433) at PTIT: a client–server
networked application with a custom application-layer protocol. Students may use AI for any part of the work, but
40% of each student's grade is an **individual oral defense** where they must explain and modify the code they
claim. Help them build a good system **and** understand it.

- Assignment brief, hard requirements and grading: [`INSTRUCTION.md`](INSTRUCTION.md) — read it first.
- Project report and team info: [`README.md`](README.md). Setup and workflow: [`GETTING_STARTED.md`](GETTING_STARTED.md).
- Design documents: [`docs/`](docs/) — keep them in sync with the code.

## Hard requirements (from INSTRUCTION.md)

- Any language or framework is allowed; follow what the team has chosen in `server/` and `client/`.
- Client and server are independent programs that communicate only through the protocol specified in
  `docs/protocol-design.md`. Update that document whenever messages, commands or status codes change.
- The server must handle many clients concurrently, be thread-safe, and survive abrupt disconnects and malformed input.
- `docker compose up --build` starts the server. Network settings come from environment variables (`.env`);
  inside containers the server binds `0.0.0.0` and clients reach it as `server`.

## Academic integrity rules

1. **Never modify `INSTRUCTION.md`.**
2. When you produce or substantially change design, code, tests or docs, **remind the student to add an entry to
   `docs/ai-log.md`** and offer a short draft (date, task, what you produced, files). Leave the
   "what we kept / verified" part for the student to write.
3. Explain non-obvious code and decisions so the student can defend them. When there are real design choices,
   present the options and trade-offs and let the student decide; record the decision in the relevant design doc.
4. Do not fill in the README **Contribution** table or claim who did what. Do not fabricate test results, logs,
   benchmarks or screenshots — generate them only by actually running the system.
5. Never write secrets or real credentials into the repository.

## KadShare implementation decisions

- Stack: Java 21, Maven, Docker Compose. Main source root: `server/src/main/java/kadshare/`.
- KadShare is P2P: each node can both request and serve DHT/transfer operations. Browser is only an HTTP control client.
- KDP/1 uses UDP port 4000; KTP/1 uses TCP port 4001; HTTP API uses port 8080.
- The authoritative protocol contract is `docs/protocol-design.md`. Do not change frame layouts, command IDs, status codes, limits, or timeouts without updating that document first.
- M2 concurrency model: Java virtual threads plus `Semaphore` resource limits. Do not add a bounded task queue unless explicitly requested.
- Never hold a lock or semaphore while waiting for network I/O, retry backoff, or long disk I/O. Always release acquired permits in `finally`.
- Validate every network length before allocation. Malformed UDP packets are dropped; malformed/incomplete TCP frames close only that connection, never the node.
- Use environment variables through `NodeConfig`; do not call `System.getenv()` from transport, storage, or API classes.

## Module boundaries

- Thành: `protocol/udp`, `dht`, Docker/network test scripts.
- Hải: `protocol/tcp`, `storage`, `transfer`, `api`.
- Shared models, configuration, and protocol changes require agreement before implementation.
- Do not create empty packages or speculative abstractions. Add a package/class when its first tested use exists.

## Development workflow

1. Implement one small happy-path vertical slice.
2. Add validation, timeout, cleanup, and malformed-input tests for that same slice.
3. Only then continue with the next feature.
4. Run Maven tests and Docker checks before claiming a feature works; report actual commands and output only.

## Local reference files

- `architecture-full.md` and `protocol-design-full.md` are local design references and must not be committed.
- Keep the concise Git-tracked documents in `docs/` aligned with implemented behavior.

## Oral-defense readiness

- Optimize for code the students can explain and modify live, not for the shortest implementation.
- Before adding a non-trivial class or method, explain its purpose, inputs/outputs, invariants, shared state, failure paths, and why this design was chosen.
- Prefer small, explicit Java code and standard-library APIs over clever abstractions or unnecessary frameworks.
- Do not introduce a pattern, library, concurrency primitive, or protocol mechanism unless the student can explain its trade-off and has agreed to use it.
- For every method involving sockets, threads, locks, semaphores, files, or parsing, explain:
  1. normal flow;
  2. malformed/error/timeout flow;
  3. cleanup responsibility;
  4. why it cannot leak resources or crash the node.
- Keep commits small and focused: one feature or robustness fix per commit. Each commit message must describe what changed, not only the module name.
- After a substantial feature is implemented, provide:
  1. a short line-by-line walkthrough of its important methods;
  2. 3–5 likely oral-defense questions with concise model answers;
  3. one safe live-change exercise the student can practice.
- Add comments only for non-obvious “why” decisions; do not use comments to restate obvious Java syntax.
- Never claim code is understood, tested, thread-safe, or robust unless the relevant test/command was actually run and its result is available.
- If a student asks to copy code without explanation, still provide a short explanation of the key lines and identify the parts they must be able to defend.