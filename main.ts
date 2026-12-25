// main.ts — Node.js-прокси (HTTP + WebSocket) для Amvera
import http from "node:http";
import https from "node:https";
import { createHandler } from "./proxy.ts";

const PORT = Number(process.env.PORT || 80);
const SUPABASE_URL = process.env.SUPABASE_URL || "";

if (!SUPABASE_URL) {
  console.error("SUPABASE_URL is not set");
  process.exit(1);
}

const handler = createHandler(SUPABASE_URL, "");

const server = http.createServer(async (req, res) => {
  try {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk as Buffer);
    const body = chunks.length ? Buffer.concat(chunks) : undefined;

    const headers = new Headers();
    for (const [k, v] of Object.entries(req.headers)) {
      if (typeof v === "string") headers.set(k, v);
    }

    const url = new URL(req.url || "/", `http://localhost:${PORT}`);
    const request = new Request(url, {
      method: req.method,
      headers,
      body: body && req.method !== "GET" && req.method !== "HEAD" ? body : undefined,
    });

    const response = await handler(request);

    const outHeaders: Record<string, string> = {};
    response.headers.forEach((v, k) => {
      if (k.toLowerCase() !== "transfer-encoding" && k.toLowerCase() !== "content-encoding") {
        outHeaders[k] = v;
      }
    });

    res.writeHead(response.status, outHeaders);
    const buf = Buffer.from(await response.arrayBuffer());
    res.end(buf);
  } catch (err: any) {
    console.error("main error:", err);
    res.writeHead(502, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ error: String(err?.message || err) }));
  }
});

// WebSocket проксирование для Realtime
server.on("upgrade", (req, socket, head) => {
  const path = req.url || "";
  if (!path.startsWith("/realtime/v1/websocket")) {
    socket.destroy();
    return;
  }

  const targetHost = new URL(SUPABASE_URL).hostname;

  const upstream = https.request({
    hostname: targetHost,
    port: 443,
    path: path,
    method: "GET",
    headers: {
      ...req.headers,
      host: targetHost,
    },
  });

  upstream.on("upgrade", (upRes, upSocket, upHead) => {
    socket.write(
      "HTTP/1.1 101 Switching Protocols\r\n" +
        Object.entries(upRes.headers)
          .map(([k, v]) => `${k}: ${v}`)
          .join("\r\n") +
        "\r\n\r\n"
    );
    if (upHead && upHead.length) socket.write(upHead);
    if (head && head.length) upSocket.write(head);

    upSocket.pipe(socket);
    socket.pipe(upSocket);

    upSocket.on("error", () => socket.destroy());
    socket.on("error", () => upSocket.destroy());
  });

  upstream.on("error", (err) => {
    console.error("ws upstream error:", err);
    socket.destroy();
  });

  upstream.end();
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Proxy listening on port ${PORT} -> ${SUPABASE_URL}`);
});
