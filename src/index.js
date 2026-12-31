import { connect } from "cloudflare:sockets";

const WS_PATH = "/vless";

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname !== WS_PATH) return new Response("Not found", { status: 404 });
    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
      return new Response("WebSocket upgrade required", { status: 426 });
    }
    if (!env.UUID) return new Response("Worker UUID secret is not configured", { status: 500 });

    const pair = new WebSocketPair();
    const client = pair[0];
    const ws = pair[1];
    ws.accept();

    let remoteSocket;
    let writer;
    let connected = false;
    let closed = false;
    let pending = new Uint8Array(0);

    const closeAll = async () => {
      if (closed) return;
      closed = true;
      try { await writer?.close(); } catch {}
      try { remoteSocket?.close(); } catch {}
      try { ws.close(); } catch {}
    };

    ws.addEventListener("message", async (event) => {
      try {
        const chunk = event.data instanceof ArrayBuffer
          ? new Uint8Array(event.data)
          : event.data instanceof Blob
            ? new Uint8Array(await event.data.arrayBuffer())
            : null;
        if (!chunk || chunk.length === 0 || closed) return;

        if (!connected) {
          pending = concat(pending, chunk);
          const parsed = parseVlessHeader(pending, env.UUID);
          if (parsed === "incomplete") return;
          if (!parsed || parsed.command !== 1) {
            await closeAll();
            return;
          }

          remoteSocket = connect({ hostname: parsed.host, port: parsed.port });
          await remoteSocket.opened;
          writer = remoteSocket.writable.getWriter();
          connected = true;

          ws.send(new Uint8Array([pending[0], 0]));
          if (parsed.payload.length) await writer.write(parsed.payload);
          pending = new Uint8Array(0);
          pumpRemote(remoteSocket, ws, closeAll);
        } else if (writer) {
          await writer.write(chunk);
        }
      } catch {
        await closeAll();
      }
    });

    ws.addEventListener("close", closeAll);
    ws.addEventListener("error", closeAll);
    return new Response(null, { status: 101, webSocket: client });
  }
};

function concat(a, b) {
  const out = new Uint8Array(a.length + b.length);
  out.set(a);
  out.set(b, a.length);
  return out;
}

function parseVlessHeader(data, expectedUuid) {
  if (data.length < 18) return "incomplete";
  if (data[0] !== 0) return null;

  const uuid = [...data.slice(1, 17)].map(b => b.toString(16).padStart(2, "0")).join("");
  const expected = expectedUuid.replaceAll("-", "").toLowerCase();
  if (uuid !== expected) return null;

  let offset = 18 + data[17];
  if (data.length < offset + 4) return "incomplete";

  const command = data[offset++];
  const port = (data[offset++] << 8) | data[offset++];
  const addressType = data[offset++];
  let host;

  if (addressType === 1) {
    if (data.length < offset + 4) return "incomplete";
    host = [...data.slice(offset, offset + 4)].join(".");
    offset += 4;
  } else if (addressType === 2) {
    if (data.length < offset + 1) return "incomplete";
    const length = data[offset++];
    if (data.length < offset + length) return "incomplete";
    host = new TextDecoder().decode(data.slice(offset, offset + length));
    offset += length;
  } else if (addressType === 3) {
    if (data.length < offset + 16) return "incomplete";
    const parts = [];
    for (let i = 0; i < 16; i += 2) {
      parts.push(((data[offset + i] << 8) | data[offset + i + 1]).toString(16));
    }
    host = parts.join(":");
    offset += 16;
  } else {
    return null;
  }

  if (!host || port < 1) return null;
  return { command, host, port, payload: data.slice(offset) };
}

async function pumpRemote(socket, ws, closeAll) {
  const reader = socket.readable.getReader();
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      if (value?.length) ws.send(value);
    }
  } catch {
    // Connection closed by peer.
  } finally {
    try { reader.releaseLock(); } catch {}
    await closeAll();
  }
}
