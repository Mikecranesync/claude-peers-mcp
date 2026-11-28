#!/usr/bin/env bun
/**
 * claude-peers broker daemon — local-first, optionally meshed.
 *
 * Sessions on THIS host talk to 127.0.0.1:<PORT> exactly as before. With a mesh
 * config present, the broker also listens on the host's tailnet address for
 * authenticated sibling brokers, so a session on any node can list and message
 * sessions on every other node — with no hub: each node owns its own peers and
 * forwards; a node that is down costs only its own sessions.
 *
 *   local API (unchanged):  /register /heartbeat /set-summary /list-peers
 *                           /send-message /poll-messages /unregister /health
 *   mesh API (bearer auth): /mesh/hello  /mesh/peers  /mesh/deliver
 *
 * Remote peers are addressed as `<id>@<node>`; messages carry a qualified
 * from_id so a reply routes back. Undeliverable messages wait in a sqlite
 * outbox and are retried until the sibling answers.
 *
 * Mesh config: ~/.claude-peers-mesh.json (0600), env overrides:
 *   CLAUDE_PEERS_MESH=0|1  CLAUDE_PEERS_NODE  CLAUDE_PEERS_SECRET
 *   CLAUDE_PEERS_MESH_BIND  CLAUDE_PEERS_MESH_PORT  CLAUDE_PEERS_SIBLINGS=host[:port],…
 *   CLAUDE_PEERS_MESH_CONFIG=<path>  CLAUDE_PEERS_TAILSCALE=<tailscale binary>
 *   CLAUDE_PEERS_LOCAL_BIND=127.0.0.1|0.0.0.0 (session API bind; 0.0.0.0 only while other nodes still point here)
 *
 * Auto-launched by the MCP server if not already running. Run directly: bun broker.ts
 */

import { Database } from "bun:sqlite";
import { readFileSync } from "node:fs";
import { hostname } from "node:os";
import { timingSafeEqual } from "node:crypto";
import type {
  RegisterRequest,
  RegisterResponse,
  HeartbeatRequest,
  SetSummaryRequest,
  ListPeersRequest,
  SendMessageRequest,
  PollMessagesRequest,
  PollMessagesResponse,
  Peer,
  Message,
} from "./shared/types.ts";

const PORT = parseInt(process.env.CLAUDE_PEERS_PORT ?? "7899", 10);
// Where the SESSION-facing API listens. 127.0.0.1 is the local-first default; a node that
// still serves other machines' sessions during a rollout (the old hub) may set 0.0.0.0.
// CLAUDE_PEERS_HOST is the name ALPHA's existing LaunchAgent already sets; keep it as an alias.
const LOCAL_BIND = process.env.CLAUDE_PEERS_LOCAL_BIND ?? process.env.CLAUDE_PEERS_HOST ?? "127.0.0.1";
const DB_PATH = process.env.CLAUDE_PEERS_DB ?? `${process.env.HOME}/.claude-peers.db`;

// --- Mesh configuration ---

type MeshConfig = {
  node: string;
  secret: string;
  bind: string;
  port: number;
  siblings: string[];
  discovery: boolean;
};

function loadMesh(): MeshConfig | null {
  const path = process.env.CLAUDE_PEERS_MESH_CONFIG ?? `${process.env.HOME}/.claude-peers-mesh.json`;
  let file: Partial<MeshConfig> & { enabled?: boolean } = {};
  try {
    file = JSON.parse(readFileSync(path, "utf8"));
  } catch {
    // no file → mesh only if env says so
  }
  const envEnabled = process.env.CLAUDE_PEERS_MESH;
  const enabled = envEnabled !== undefined ? envEnabled === "1" : file.enabled !== false && (!!file.secret || !!process.env.CLAUDE_PEERS_SECRET);
  if (!enabled) return null;
  const secret = process.env.CLAUDE_PEERS_SECRET ?? file.secret ?? "";
  const bind = process.env.CLAUDE_PEERS_MESH_BIND ?? file.bind ?? "";
  if (secret.length < 16 || !bind) {
    console.error(`[claude-peers broker] mesh disabled: ${secret.length < 16 ? "secret missing/short" : "no bind address"} (${path})`);
    return null;
  }
  const siblings = (process.env.CLAUDE_PEERS_SIBLINGS ?? (file.siblings ?? []).join(","))
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
  return {
    node: process.env.CLAUDE_PEERS_NODE ?? file.node ?? hostname().split(".")[0].toLowerCase(),
    secret,
    bind,
    port: parseInt(process.env.CLAUDE_PEERS_MESH_PORT ?? String(file.port ?? PORT), 10),
    siblings,
    discovery: file.discovery !== false && process.env.CLAUDE_PEERS_DISCOVERY !== "0",
  };
}

const mesh = loadMesh();

// --- Database setup ---

const db = new Database(DB_PATH);
db.run("PRAGMA journal_mode = WAL");
db.run("PRAGMA busy_timeout = 3000");

db.run(`
  CREATE TABLE IF NOT EXISTS peers (
    id TEXT PRIMARY KEY,
    pid INTEGER NOT NULL,
    cwd TEXT NOT NULL,
    git_root TEXT,
    tty TEXT,
    summary TEXT NOT NULL DEFAULT '',
    registered_at TEXT NOT NULL,
    last_seen TEXT NOT NULL
  )
`);

db.run(`
  CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    from_id TEXT NOT NULL,
    to_id TEXT NOT NULL,
    text TEXT NOT NULL,
    sent_at TEXT NOT NULL,
    delivered INTEGER NOT NULL DEFAULT 0,
    FOREIGN KEY (from_id) REFERENCES peers(id),
    FOREIGN KEY (to_id) REFERENCES peers(id)
  )
`);

// Store-and-forward for siblings that are down or asleep.
db.run(`
  CREATE TABLE IF NOT EXISTS outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    to_node TEXT NOT NULL,
    to_id TEXT NOT NULL,
    from_id TEXT NOT NULL,
    text TEXT NOT NULL,
    sent_at TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT
  )
`);

// Clean up stale peers (PIDs that no longer exist) on startup
function cleanStalePeers() {
  const peers = db.query("SELECT id, pid FROM peers").all() as { id: string; pid: number }[];
  for (const peer of peers) {
    try {
      process.kill(peer.pid, 0);
    } catch {
      db.run("DELETE FROM peers WHERE id = ?", [peer.id]);
      db.run("DELETE FROM messages WHERE to_id = ? AND delivered = 0", [peer.id]);
    }
  }
}

cleanStalePeers();
setInterval(cleanStalePeers, 30_000);

// --- Prepared statements ---

const insertPeer = db.prepare(`
  INSERT INTO peers (id, pid, cwd, git_root, tty, summary, registered_at, last_seen)
  VALUES (?, ?, ?, ?, ?, ?, ?, ?)
`);
const updateLastSeen = db.prepare(`UPDATE peers SET last_seen = ? WHERE id = ?`);
const updateSummary = db.prepare(`UPDATE peers SET summary = ? WHERE id = ?`);
const deletePeer = db.prepare(`DELETE FROM peers WHERE id = ?`);
const selectAllPeers = db.prepare(`SELECT * FROM peers`);
const selectPeersByDirectory = db.prepare(`SELECT * FROM peers WHERE cwd = ?`);
const selectPeersByGitRoot = db.prepare(`SELECT * FROM peers WHERE git_root = ?`);
const insertMessage = db.prepare(`
  INSERT INTO messages (from_id, to_id, text, sent_at, delivered)
  VALUES (?, ?, ?, ?, 0)
`);
const selectUndelivered = db.prepare(`SELECT * FROM messages WHERE to_id = ? AND delivered = 0 ORDER BY sent_at ASC`);
const markDelivered = db.prepare(`UPDATE messages SET delivered = 1 WHERE id = ?`);
const insertOutbox = db.prepare(`
  INSERT INTO outbox (to_node, to_id, from_id, text, sent_at, attempts, last_error)
  VALUES (?, ?, ?, ?, ?, 0, NULL)
`);
const selectOutbox = db.prepare(`SELECT * FROM outbox ORDER BY id ASC LIMIT 200`);
const deleteOutbox = db.prepare(`DELETE FROM outbox WHERE id = ?`);
const bumpOutbox = db.prepare(`UPDATE outbox SET attempts = attempts + 1, last_error = ? WHERE id = ?`);

// --- Generate peer ID ---

function generateId(): string {
  const chars = "abcdefghijklmnopqrstuvwxyz0123456789";
  let id = "";
  for (let i = 0; i < 8; i++) id += chars[Math.floor(Math.random() * chars.length)];
  return id;
}

// --- Liveness ---

function alivePeers(peers: Peer[]): Peer[] {
  return peers.filter((p) => {
    try {
      process.kill(p.pid, 0);
      return true;
    } catch {
      deletePeer.run(p.id);
      return false;
    }
  });
}

// --- Mesh: siblings, auth, forwarding ---

type Sibling = { node: string; addr: string; lastSeen: string; peers: number };
const siblings = new Map<string, Sibling>(); // node → sibling
const knownAddrs = new Set<string>(mesh?.siblings ?? []);

function meshUrl(addr: string, path: string): string {
  const withPort = addr.includes(":") ? addr : `${addr}:${mesh?.port ?? PORT}`;
  return `http://${withPort}${path}`;
}

function authHeaders(): Record<string, string> {
  return { Authorization: `Bearer ${mesh!.secret}`, "Content-Type": "application/json", "X-Peers-Node": mesh!.node };
}

function authorized(req: Request): boolean {
  if (!mesh) return false;
  const header = req.headers.get("authorization") ?? "";
  const token = header.startsWith("Bearer ") ? header.slice(7) : "";
  const a = Buffer.from(token);
  const b = Buffer.from(mesh.secret);
  return a.length === b.length && timingSafeEqual(a, b);
}

async function meshFetch<T>(addr: string, path: string, body?: unknown, timeoutMs = 1500): Promise<T> {
  const res = await fetch(meshUrl(addr, path), {
    method: body === undefined ? "GET" : "POST",
    headers: authHeaders(),
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(timeoutMs),
  });
  if (!res.ok) {
    // Surface the sibling's own reason (e.g. "Peer x not found") so callers can
    // tell a terminal failure from an outage instead of queueing everything.
    let detail = "";
    try {
      const j = (await res.json()) as { error?: string };
      detail = j?.error ? `: ${j.error}` : "";
    } catch {
      /* no JSON body */
    }
    throw new Error(`${path} → HTTP ${res.status}${detail}`);
  }
  return (await res.json()) as T;
}

async function discoverTailnetAddrs(): Promise<string[]> {
  if (!mesh?.discovery) return [];
  const bin = process.env.CLAUDE_PEERS_TAILSCALE ?? "/Applications/Tailscale.app/Contents/MacOS/Tailscale";
  try {
    const proc = Bun.spawn([bin, "status", "--json"], { stdout: "pipe", stderr: "ignore" });
    const text = await new Response(proc.stdout).text();
    const status = JSON.parse(text) as { Peer?: Record<string, { Online?: boolean; TailscaleIPs?: string[] }> };
    return Object.values(status.Peer ?? {})
      .filter((p) => p.Online && p.TailscaleIPs?.[0])
      .map((p) => p.TailscaleIPs![0]);
  } catch {
    return [];
  }
}

async function refreshSiblings(): Promise<void> {
  if (!mesh) return;
  for (const a of await discoverTailnetAddrs()) knownAddrs.add(a);
  const seenNodes = new Set<string>();
  await Promise.all(
    [...knownAddrs].map(async (addr) => {
      try {
        const hello = await meshFetch<{ node: string; peers: number }>(addr, "/mesh/hello");
        if (!hello.node || hello.node === mesh.node) return;
        seenNodes.add(hello.node);
        siblings.set(hello.node, { node: hello.node, addr, lastSeen: new Date().toISOString(), peers: hello.peers });
      } catch {
        // unreachable now; keep any previous record so outbox routing still knows the address
      }
    }),
  );
  // Forget siblings that have not answered for 10 minutes.
  const cutoff = Date.now() - 10 * 60_000;
  for (const [node, s] of siblings) {
    if (!seenNodes.has(node) && Date.parse(s.lastSeen) < cutoff) siblings.delete(node);
  }
}

async function remotePeers(): Promise<Peer[]> {
  if (!mesh) return [];
  const out: Peer[] = [];
  await Promise.all(
    [...siblings.values()].map(async (s) => {
      try {
        const peers = await meshFetch<Peer[]>(s.addr, "/mesh/peers", {});
        for (const p of peers) {
          out.push({ ...p, id: `${p.id}@${s.node}`, summary: `[${s.node}] ${p.summary}`.trim() });
        }
      } catch {
        // sibling unreachable at this instant: its peers are simply absent
      }
    }),
  );
  return out;
}

function splitRemote(id: string): { id: string; node: string } | null {
  const at = id.lastIndexOf("@");
  if (at <= 0 || at === id.length - 1) return null;
  return { id: id.slice(0, at), node: id.slice(at + 1) };
}

async function deliverRemote(node: string, toId: string, fromId: string, text: string): Promise<void> {
  const s = siblings.get(node);
  if (!s) throw new Error(`node ${node} not currently reachable`);
  const res = await meshFetch<{ ok: boolean; error?: string }>(s.addr, "/mesh/deliver", { from_id: fromId, to_id: toId, text }, 3000);
  if (!res.ok) throw new Error(res.error ?? "deliver failed");
}

async function flushOutbox(): Promise<void> {
  if (!mesh) return;
  const rows = selectOutbox.all() as { id: number; to_node: string; to_id: string; from_id: string; text: string; attempts: number }[];
  for (const row of rows) {
    try {
      await deliverRemote(row.to_node, row.to_id, row.from_id, row.text);
      deleteOutbox.run(row.id);
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e);
      // A peer that no longer exists on the sibling is a terminal failure; drop it.
      if (/not found/i.test(msg)) deleteOutbox.run(row.id);
      else bumpOutbox.run(msg.slice(0, 200), row.id);
    }
  }
}

if (mesh) {
  void refreshSiblings().then(flushOutbox);
  setInterval(() => void refreshSiblings().then(flushOutbox), 30_000);
}

// --- Request handlers (local API) ---

function handleRegister(body: RegisterRequest): RegisterResponse {
  const id = generateId();
  const now = new Date().toISOString();
  const existing = db.query("SELECT id FROM peers WHERE pid = ?").get(body.pid) as { id: string } | null;
  if (existing) deletePeer.run(existing.id);
  insertPeer.run(id, body.pid, body.cwd, body.git_root, body.tty, body.summary, now, now);
  return { id };
}

function handleHeartbeat(body: HeartbeatRequest): void {
  updateLastSeen.run(new Date().toISOString(), body.id);
}

function handleSetSummary(body: SetSummaryRequest): void {
  updateSummary.run(body.summary, body.id);
}

async function handleListPeers(body: ListPeersRequest): Promise<Peer[]> {
  let peers: Peer[];
  switch (body.scope) {
    case "directory":
      peers = selectPeersByDirectory.all(body.cwd) as Peer[];
      break;
    case "repo":
      peers = body.git_root ? (selectPeersByGitRoot.all(body.git_root) as Peer[]) : (selectPeersByDirectory.all(body.cwd) as Peer[]);
      break;
    case "machine":
    default:
      peers = selectAllPeers.all() as Peer[];
  }
  if (body.exclude_id) peers = peers.filter((p) => p.id !== body.exclude_id);
  peers = alivePeers(peers);
  // "machine" scope is the whole mesh when meshed: every node's live peers, node-qualified.
  if (body.scope === "machine" && mesh) peers = peers.concat(await remotePeers());
  return peers;
}

async function handleSendMessage(body: SendMessageRequest): Promise<{ ok: boolean; error?: string; queued?: boolean }> {
  const remote = splitRemote(body.to_id);
  if (remote) {
    if (!mesh) return { ok: false, error: `Peer ${body.to_id} is on another node and this broker is not meshed` };
    const fromId = body.from_id.includes("@") ? body.from_id : `${body.from_id}@${mesh.node}`;
    try {
      await deliverRemote(remote.node, remote.id, fromId, body.text);
      return { ok: true };
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e);
      if (/not found/i.test(msg)) return { ok: false, error: `Peer ${body.to_id} not found on node ${remote.node}` };
      insertOutbox.run(remote.node, remote.id, fromId, body.text, new Date().toISOString());
      return { ok: true, queued: true };
    }
  }
  const target = db.query("SELECT id FROM peers WHERE id = ?").get(body.to_id) as { id: string } | null;
  if (!target) return { ok: false, error: `Peer ${body.to_id} not found` };
  insertMessage.run(body.from_id, body.to_id, body.text, new Date().toISOString());
  return { ok: true };
}

function handlePollMessages(body: PollMessagesRequest): PollMessagesResponse {
  const messages = selectUndelivered.all(body.id) as Message[];
  for (const msg of messages) markDelivered.run(msg.id);
  return { messages };
}

function handleUnregister(body: { id: string }): void {
  deletePeer.run(body.id);
}

// --- Request handlers (mesh API, bearer-authenticated) ---

async function handleMesh(req: Request, path: string): Promise<Response> {
  if (!mesh) return Response.json({ error: "mesh disabled" }, { status: 404 });
  if (!authorized(req)) return Response.json({ error: "unauthorized" }, { status: 401 });
  switch (path) {
    case "/mesh/hello":
      return Response.json({ node: mesh.node, peers: alivePeers(selectAllPeers.all() as Peer[]).length });
    case "/mesh/peers":
      return Response.json(alivePeers(selectAllPeers.all() as Peer[]));
    case "/mesh/deliver": {
      const body = (await req.json()) as { from_id: string; to_id: string; text: string };
      if (!body?.from_id || !body?.to_id || typeof body.text !== "string") {
        return Response.json({ ok: false, error: "bad request" }, { status: 400 });
      }
      const target = db.query("SELECT id FROM peers WHERE id = ?").get(body.to_id) as { id: string } | null;
      if (!target) return Response.json({ ok: false, error: `Peer ${body.to_id} not found` }, { status: 404 });
      insertMessage.run(body.from_id, body.to_id, body.text, new Date().toISOString());
      return Response.json({ ok: true });
    }
    default:
      return Response.json({ error: "not found" }, { status: 404 });
  }
}

// --- HTTP Servers ---

function health(): Response {
  const outbox = (db.query("SELECT COUNT(*) AS n FROM outbox").get() as { n: number }).n;
  return Response.json({
    status: "ok",
    peers: (selectAllPeers.all() as Peer[]).length,
    ...(mesh
      ? { mesh: { node: mesh.node, bind: `${mesh.bind}:${mesh.port}`, siblings: [...siblings.values()].map((s) => ({ node: s.node, addr: s.addr, peers: s.peers, lastSeen: s.lastSeen })), outbox } }
      : { mesh: null }),
  });
}

async function localFetch(req: Request): Promise<Response> {
  const url = new URL(req.url);
  const path = url.pathname;
  if (path.startsWith("/mesh/")) return handleMesh(req, path);
  if (req.method !== "POST") {
    if (path === "/health") return health();
    return new Response("claude-peers broker", { status: 200 });
  }
  try {
    const body = await req.json();
    switch (path) {
      case "/register":
        return Response.json(handleRegister(body as RegisterRequest));
      case "/heartbeat":
        handleHeartbeat(body as HeartbeatRequest);
        return Response.json({ ok: true });
      case "/set-summary":
        handleSetSummary(body as SetSummaryRequest);
        return Response.json({ ok: true });
      case "/list-peers":
        return Response.json(await handleListPeers(body as ListPeersRequest));
      case "/send-message":
        return Response.json(await handleSendMessage(body as SendMessageRequest));
      case "/poll-messages":
        return Response.json(handlePollMessages(body as PollMessagesRequest));
      case "/unregister":
        handleUnregister(body as { id: string });
        return Response.json({ ok: true });
      default:
        return Response.json({ error: "not found" }, { status: 404 });
    }
  } catch (e) {
    const msg = e instanceof Error ? e.message : String(e);
    return Response.json({ error: msg }, { status: 500 });
  }
}

Bun.serve({ port: PORT, hostname: LOCAL_BIND, fetch: localFetch });
console.error(`[claude-peers broker] listening on ${LOCAL_BIND}:${PORT} (db: ${DB_PATH})`);

// The local listener already routes /mesh/* (with auth), so when it covers the mesh
// address — same port and either the same bind or a wildcard bind — do not open a second one.
const meshSharesLocal = !!mesh && mesh.port === PORT && (mesh.bind === LOCAL_BIND || LOCAL_BIND === "0.0.0.0");
if (mesh && !meshSharesLocal) {
  // The mesh listener answers ONLY authenticated /mesh/* plus an unauthenticated /health.
  Bun.serve({
    port: mesh.port,
    hostname: mesh.bind,
    async fetch(req) {
      const path = new URL(req.url).pathname;
      if (path.startsWith("/mesh/")) return handleMesh(req, path);
      if (path === "/health" && req.method === "GET") return health();
      return Response.json({ error: "not found" }, { status: 404 });
    },
  });
  console.error(`[claude-peers broker] mesh node "${mesh.node}" listening on ${mesh.bind}:${mesh.port}; siblings: ${mesh.siblings.join(", ") || "(discovery only)"}`);
} else if (mesh) {
  console.error(`[claude-peers broker] mesh node "${mesh.node}" sharing the local listener (${LOCAL_BIND}:${PORT}); siblings: ${mesh.siblings.join(", ") || "(discovery only)"}`);
}
