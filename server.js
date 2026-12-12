const http = require("http"), fs = require("fs"), path = require("path"), WebSocket = require("ws");
const PORT = process.env.PORT || 3000;
const clients = new Map();
const directory = new Map();

function normHandle(u, fallback = "user") {
  const clean = String(u || "").trim().toLowerCase().replace(/^@+/, "").replace(/[^a-z0-9_]/g, "");
  const base = clean || String(fallback || "user").toLowerCase().replace(/[^a-z0-9_]/g, "") || "user";
  return "@" + base.slice(0, 20);
}

const server = http.createServer((req, res) => {
  const f = path.join(__dirname, "index.html");
  if (fs.existsSync(f)) {
    res.writeHead(200, { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store" });
    fs.createReadStream(f).pipe(res);
  } else {
    res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
    res.end("DOTstax WS Server OK");
  }
});

const wss = new WebSocket.Server({ server });

function broadcastUsers() {
  const onlineList = [...clients.values()].map(c => ({ id: c.id, name: c.name, user: c.user, login: c.login }));
  const allUsers = [...directory.values()].map(u => {
    const on = onlineList.find(o => o.user === u.user);
    return { id: on ? on.id : null, name: u.name, user: u.user, login: u.login, online: Boolean(on) };
  });
  for (const c of clients.values()) {
    if (c.ws.readyState === 1) {
      c.ws.send(JSON.stringify({ type: "users", users: onlineList, directory: allUsers }));
    }
  }
}

wss.on("connection", ws => {
  const id = "u_" + Math.random().toString(36).slice(2, 8);
  clients.set(id, { id, ws, name: "Guest", user: "@guest", login: "guest" });
  ws.send(JSON.stringify({ type: "hello", id }));
  broadcastUsers();

  ws.on("message", raw => {
    let m;
    try { m = JSON.parse(raw); } catch (_) { return; }
    const cur = clients.get(id);
    if (!cur) return;

    if (m.type === "auth") {
      cur.name = String(m.name || "User").trim().slice(0, 40) || "User";
      cur.login = String(m.login || cur.login || id).trim().toLowerCase().slice(0, 30);
      cur.user = normHandle(m.user, cur.login);
      directory.set(cur.user, { name: cur.name, user: cur.user, login: cur.login });
      broadcastUsers();
      return;
    }

    if (m.type === "search-user") {
      const q = String(m.query || "").trim().toLowerCase().replace(/^@+/, "");
      const matches = [...directory.values()].filter(u =>
        u.user.replace(/^@+/, "").includes(q) ||
        String(u.name || "").toLowerCase().includes(q) ||
        String(u.login || "").toLowerCase().includes(q)
      ).map(u => {
        const on = [...clients.values()].find(c => c.user === u.user);
        return { id: on ? on.id : null, name: u.name, user: u.user, login: u.login, online: Boolean(on) };
      });
      if (ws.readyState === 1) ws.send(JSON.stringify({ type: "search-result", query: m.query, matches }));
      return;
    }

    if (m.to && clients.has(m.to)) {
      const t = clients.get(m.to);
      if (t.ws.readyState === 1) {
        t.ws.send(JSON.stringify({ ...m, from: id, fromName: cur.name, fromUser: cur.user }));
      }
    } else if (m.toUser) {
      const targetHandle = normHandle(m.toUser);
      const t = [...clients.values()].find(c => c.user === targetHandle);
      if (t && t.ws.readyState === 1) {
        t.ws.send(JSON.stringify({ ...m, from: id, fromName: cur.name, fromUser: cur.user }));
      }
    } else if (m.type === "chat") {
      for (const [k, c] of clients) {
        if (k !== id && c.ws.readyState === 1) {
          c.ws.send(JSON.stringify({ ...m, from: id, fromName: cur.name, fromUser: cur.user }));
        }
      }
    }
  });

  ws.on("close", () => {
    clients.delete(id);
    broadcastUsers();
  });
});

server.listen(PORT, "0.0.0.0", () => console.log("DOTstax server on port " + PORT));
