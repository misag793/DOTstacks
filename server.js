const http = require("http"), fs = require("fs"), path = require("path"), WebSocket = require("ws");
const PORT = process.env.PORT || 3000, clients = new Map();
const server = http.createServer((req, res) => {
  const f = path.join(__dirname, "index.html");
  if (fs.existsSync(f)) { res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" }); fs.createReadStream(f).pipe(res); }
  else { res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" }); res.end("DOTstax WS Server OK"); }
});
const wss = new WebSocket.Server({ server });
function sendUsers() {
  const list = [...clients.values()].map(c => ({ id: c.id, name: c.name, user: c.user }));
  for (const c of clients.values()) if (c.ws.readyState === 1) c.ws.send(JSON.stringify({ type: "users", users: list }));
}
wss.on("connection", ws => {
  const id = "u_" + Math.random().toString(36).slice(2, 8);
  clients.set(id, { id, ws, name: "Guest", user: "@guest" });
  ws.send(JSON.stringify({ type: "hello", id })); sendUsers();
  ws.on("message", raw => {
    let m; try { m = JSON.parse(raw); } catch (_) { return; }
    const cur = clients.get(id); if (!cur) return;
    if (m.type === "auth") { cur.name = m.name || "User"; cur.user = m.user || "@user"; sendUsers(); return; }
    if (m.to && clients.has(m.to)) {
      const t = clients.get(m.to);
      if (t.ws.readyState === 1) t.ws.send(JSON.stringify({ ...m, from: id, fromName: cur.name, fromUser: cur.user }));
    } else if (m.type === "chat") {
      for (const [k, c] of clients) if (k !== id && c.ws.readyState === 1) c.ws.send(JSON.stringify({ ...m, from: id, fromName: cur.name, fromUser: cur.user }));
    }
  });
  ws.on("close", () => { clients.delete(id); sendUsers(); });
});
server.listen(PORT, "0.0.0.0", () => console.log("DOTstax server on port " + PORT));