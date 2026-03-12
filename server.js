import { WebSocketServer } from "ws";

const wss = new WebSocketServer({ port: 8080, host: "0.0.0.0" });

const rooms = new Map();

console.log("Relay server running on port 8080");

function log(...args) {
  console.log(new Date().toISOString(), "-", ...args);
}

wss.on("connection", (ws, req) => {

  const ip = req.socket.remoteAddress;
  log("Client connected:", ip);

  ws.on("message", (msg) => {

    const data = JSON.parse(msg);

    log("Message received:", data);

    if (data.type === "create") {

      if (rooms.has(data.code)) {
        ws.send(JSON.stringify({
          type: "error",
          message: "Room already exists"
        }));

        log("Create failed - room exists:", data.code);
        return;
      }

      rooms.set(data.code, {
        clients: [{ ws, name: data.name }]
      });

      ws.roomCode = data.code;
      ws.name = data.name;

      log("Room created:", data.code, "by", data.name);

      ws.send(JSON.stringify({
        type: "room_created",
        code: data.code
      }));
    }

    if (data.type === "join") {

      const room = rooms.get(data.code);

      if (!room) {

        ws.send(JSON.stringify({
          type: "error",
          message: "Room not found"
        }));

        log("Join failed - room not found:", data.code);
        return;
      }

      if (room.clients.length >= 2) {

        ws.send(JSON.stringify({
          type: "error",
          message: "Room full"
        }));

        log("Join failed - room full:", data.code);
        return;
      }

      room.clients.push({ ws, name: data.name });

      ws.roomCode = data.code;
      ws.name = data.name;

      const creator = room.clients[0];

      log(data.name, "joined room", data.code);

      ws.send(JSON.stringify({
        type: "room_joined",
        partner: creator.name
      }));

      creator.ws.send(JSON.stringify({
        type: "partner_joined",
        name: data.name
      }));
    }

    if (data.type === "ping") {

      const room = rooms.get(ws.roomCode);
      if (!room) return;

      log(ws.name, "sent ping in room", ws.roomCode);

      for (const client of room.clients) {

        if (client.ws !== ws) {

          client.ws.send(JSON.stringify({
            type: "ping"
          }));

          log("Ping delivered to", client.name);
        }
      }
    }

    if (data.type === "message") {
      const room = rooms.get(ws.roomCode);
      if (!room) return;

      log(ws.name, "sent message:", data.text);

      for (const client of room.clients) {

        if (client.ws !== ws) {

          client.ws.send(JSON.stringify({
            type: "message",
            from: ws.name,
            text: data.text
          }));

          log("Message delivered to", client.name);
        }
      }
    }
  });

  ws.on("close", () => {

    const room = rooms.get(ws.roomCode);

    log("Client disconnected:", ws.name ?? "unknown");

    if (!room) return;

    room.clients = room.clients.filter(c => c.ws !== ws);

    if (room.clients.length === 1) {

      const remaining = room.clients[0];

      remaining.ws.send(JSON.stringify({
        type: "partner_disconnected"
      }));

      log("Partner disconnected, notifying", remaining.name);
    }

    if (room.clients.length === 0) {

      rooms.delete(ws.roomCode);
      log("Room deleted:", ws.roomCode);
    }
  });

});