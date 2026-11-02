import { createServer } from "node:http";
import { readFile } from "node:fs/promises";

const root = new URL("../server/src/main/resources/web/", import.meta.url);
const files = new Map([
  ["/", ["index.html", "text/html; charset=utf-8"]],
  ["/index.html", ["index.html", "text/html; charset=utf-8"]],
  ["/styles.css", ["styles.css", "text/css; charset=utf-8"]],
  ["/app.js", ["app.js", "text/javascript; charset=utf-8"]],
]);
const port = Number(process.argv[2] ?? 5173);
if (!Number.isInteger(port) || port < 1 || port > 65535) throw new Error("Invalid preview port");
const server = createServer(async (request, response) => {
  if (!["GET", "HEAD"].includes(request.method)) {
    response.writeHead(405, { Allow: "GET, HEAD" }).end();
    return;
  }
  const asset = files.get(new URL(request.url, "http://localhost").pathname);
  if (!asset) {
    response.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" }).end("Not found — static preview only");
    return;
  }
  try {
    const bytes = await readFile(new URL(asset[0], root));
    response.writeHead(200, {
      "Content-Type": asset[1], "Content-Length": bytes.length, "Cache-Control": "no-store",
      "X-Content-Type-Options": "nosniff",
      "Content-Security-Policy": "default-src 'self'; style-src 'self'; script-src 'self'; object-src 'none'; base-uri 'none'",
    });
    response.end(request.method === "HEAD" ? undefined : bytes);
  } catch {
    response.writeHead(500).end("Preview asset unavailable");
  }
});
server.on("error", error => { console.error(error.message); process.exitCode = 1; });
server.listen(port, "127.0.0.1", () => console.log(`KadShare preview: http://127.0.0.1:${port}`));
process.on("SIGINT", () => server.close());
