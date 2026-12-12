import { DurableObject } from "cloudflare:workers";

function countryCodeToName(code) {
  if (!code || code === "XX" || code === "T1") return "Unknown";
  try {
    const regionNames = new Intl.DisplayNames(["en"], { type: "region" });
    return regionNames.of(code.toUpperCase()) || code.toUpperCase();
  } catch {
    return code.toUpperCase();
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (url.pathname === "/ws") {
      if (request.headers.get("Upgrade") !== "websocket") {
        return new Response("Expected WebSocket upgrade", { status: 426 });
      }
      const lobbyId = env.LOBBY.idFromName("global");
      const lobby = env.LOBBY.get(lobbyId);
      return lobby.fetch(request);
    }

    return new Response("Not found", { status: 404 });
  },
};

export class Lobby extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.ctx = ctx;
    this.sql = ctx.storage.sql;
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS queue (
        user_id TEXT PRIMARY KEY,
        joined_at INTEGER NOT NULL
      )
    `);
  }

  async fetch(request) {
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);

    const userId = crypto.randomUUID();
    const countryCode = (request.cf?.country || "XX").toUpperCase();
    const countryName = countryCodeToName(countryCode);

    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({
      userId,
      countryCode,
      countryName,
      partnerId: null,
    });

    this.broadcastOnlineCount();

    return new Response(null, {
      status: 101,
      webSocket: client,
    });
  }

  getActiveSockets() {
    return this.ctx.getWebSockets();
  }

  broadcastOnlineCount() {
    const sockets = this.getActiveSockets();
    const payload = JSON.stringify({
      type: "online_count",
      count: sockets.length,
    });
    for (const ws of sockets) {
      try {
        ws.send(payload);
      } catch {
        // Ignore closed sockets
      }
    }
  }

  findSocketByUserId(userId) {
    if (!userId) return null;
    for (const ws of this.getActiveSockets()) {
      const att = ws.deserializeAttachment();
      if (att && att.userId === userId) {
        return ws;
      }
    }
    return null;
  }

  removeFromQueue(userId) {
    this.sql.exec("DELETE FROM queue WHERE user_id = ?", userId);
  }

  unpairUser(ws, notifyPartner = true) {
    const att = ws.deserializeAttachment() || {};
    if (att.userId) {
      this.removeFromQueue(att.userId);
    }

    if (att.partnerId) {
      const partnerWs = this.findSocketByUserId(att.partnerId);
      if (partnerWs) {
        const partnerAtt = partnerWs.deserializeAttachment() || {};
        partnerWs.serializeAttachment({ ...partnerAtt, partnerId: null });
        if (notifyPartner) {
          try {
            partnerWs.send(JSON.stringify({ type: "stranger_disconnected" }));
          } catch {
            // Ignore closed partner socket
          }
        }
      }
      ws.serializeAttachment({ ...att, partnerId: null });
    }
  }

  async webSocketMessage(ws, message) {
    let data;
    try {
      data = JSON.parse(message);
    } catch {
      return;
    }

    const att = ws.deserializeAttachment() || {};
    const myId = att.userId;
    if (!myId) return;

    if (data.type === "find_stranger") {
      this.unpairUser(ws, true);

      const waitingRows = this.sql
        .exec("SELECT user_id FROM queue ORDER BY joined_at ASC")
        .toArray();

      let partnerWs = null;
      let partnerAtt = null;

      for (const row of waitingRows) {
        const candidateId = row.user_id;
        this.removeFromQueue(candidateId);
        if (candidateId === myId) continue;

        const candidateWs = this.findSocketByUserId(candidateId);
        if (candidateWs) {
          partnerWs = candidateWs;
          partnerAtt = candidateWs.deserializeAttachment() || {};
          break;
        }
      }

      if (partnerWs) {
        ws.serializeAttachment({ ...att, partnerId: partnerAtt.userId });
        partnerWs.serializeAttachment({ ...partnerAtt, partnerId: myId });

        ws.send(
          JSON.stringify({
            type: "matched",
            partnerCountryCode: partnerAtt.countryCode || "XX",
            partnerCountryName: partnerAtt.countryName || "Unknown",
          })
        );

        partnerWs.send(
          JSON.stringify({
            type: "matched",
            partnerCountryCode: att.countryCode || "XX",
            partnerCountryName: att.countryName || "Unknown",
          })
        );
      } else {
        ws.serializeAttachment({ ...att, partnerId: null });
        this.sql.exec(
          "INSERT INTO queue (user_id, joined_at) VALUES (?, ?)",
          myId,
          Date.now()
        );
      }
    } else if (data.type === "send_message" && typeof data.text === "string") {
      const cleanText = data.text.trim().slice(0, 2000);
      if (!cleanText || !att.partnerId) return;

      const partnerWs = this.findSocketByUserId(att.partnerId);
      if (partnerWs) {
        partnerWs.send(
          JSON.stringify({
            type: "receive_message",
            text: cleanText,
          })
        );
      }
    } else if (data.type === "typing") {
      if (!att.partnerId) return;
      const partnerWs = this.findSocketByUserId(att.partnerId);
      if (partnerWs) {
        partnerWs.send(
          JSON.stringify({
            type: "stranger_typing",
            isTyping: Boolean(data.isTyping),
          })
        );
      }
    } else if (data.type === "leave_chat") {
      this.unpairUser(ws, true);
    }
  }

  async webSocketClose(ws) {
    this.unpairUser(ws, true);
    this.broadcastOnlineCount();
  }

  async webSocketError(ws) {
    this.unpairUser(ws, true);
    this.broadcastOnlineCount();
  }
}