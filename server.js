const express = require("express");
const cors = require("cors");
const http = require("http");
const WebSocket = require("ws");

const app = express();
const server = http.createServer(app);
const io = new WebSocket.Server({ server });

app.use(cors());
app.use(express.json());

let players = {};

app.get("/", (req, res) => {
  res.send("SHAR GUYS ONLINE SERVER");
});

app.get("/ranking", (req, res) => {
  const ranking = Object.values(players)
    .sort((a, b) => b.trophies - a.trophies)
    .slice(0, 100);

  res.json(ranking);
});

app.post("/player", (req, res) => {
  const { name, trophies } = req.body;

  if (typeof name !== "string" || !name.trim()) {
    return res.status(400).json({ error: "Invalid name" });
  }

  players[name] = {
    name: name.trim(),
    trophies: Math.max(0, Number(trophies) || 0)
  };

  const ranking = Object.values(players)
    .sort((a, b) => b.trophies - a.trophies)
    .slice(0, 100);

  io.clients.forEach(client => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(JSON.stringify({
        type: "ranking",
        players: ranking
      }));
    }
  });

  res.json({ ok: true });
});

const PORT = process.env.PORT || 8080;

server.listen(PORT, "0.0.0.0", () => {
  console.log("SHAR GUYS ONLINE: " + PORT);
});
