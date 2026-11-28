#!/usr/bin/env bun
/**
 * claude-peers broker daemon — local-first, optionally meshed. PROTOCOL 2 (reliability candidate).
 *
 * Builds on the fleet fork (local-first mesh, authenticated siblings, sqlite outbox) and adds:
 *   - durable mail: a message is never deleted because its recipient died or unregistered;
 *     it is re-addressed to the recipient's stable NAME (role-card name) and waits for the next
 *     session holding that name, or is dead-lettered with a reason after a TTL (never silent);
 *   - at-least-once delivery for protocol-2 clients: poll CLAIMS with a lease, /ack confirms,
 *     unacked mail is redelivered after the lease; every message has a global msg_uid so the
 *     client can de-duplicate; sends carry client_msg_id → idempotent retries;
 *   - explicit states SENT → DELIVERED (claimed) → ACKNOWLEDGED → COMPLETED (or DEAD + reason),
 *     queryable with /message-status, across nodes via /mesh/status;
 *   - per-peer tokens for protocol-2 peers (mailbox read, ack, sending as that peer);
 *     protocol-1 (old server.ts) peers keep working unchanged until CLAUDE_PEERS_REQUIRE_TOKEN=1;
 *   - name addressing: `name:<slug>` / `name:<slug>@<node>`; a name is bound at /register
 *     or from a role-card summary (`name=<slug>`); a live holder blocks a second claim (409);
 *   - outbox: exponential backoff, idempotent mesh delivery (origin uid), dead-letter after TTL,
 *     own-node-qualified ids resolved locally (fixes the BRAVO self-outbox loop);
 *   - optional wake hook: new mail for a name in ~/.claude-peers-wake.json runs a content-free
 *     `codex queue` nudge (Codex threads have no channel push), throttled per name.
 *
 *   local API: /register /heartbeat /set-summary /list-peers /send-message /poll-messages
 *              /ack /complete /message-status /unregister /health
 *   mesh API (bearer auth): /mesh/hello /mesh/peers /mesh/deliver /mesh/status
 *
 * Env (new): CLAUDE_PEERS_DB CLAUDE_PEERS_LEASE_MS(60000) CLAUDE_PEERS_STALE_MS(30000)
 *   CLAUDE_PEERS_OUTBOX_MIN_MS(5000) CLAUDE_PEERS_OUTBOX_MAX_MS(600000) CLAUDE_PEERS_TTL_MS(7d)
 *   CLAUDE_PEERS_MAX_ATTEMPTS(25) CLAUDE_PEERS_REQUIRE_TOKEN(0) CLAUDE_PEERS_WAKE(1)
 *   CLAUDE_PEERS_WAKE_CONFIG(~/.claude-peers-wake.json) CLAUDE_PEERS_WAKE_THROTTLE_MS(60000)
 */

import { Database } from "bun:sqlite";
import { readFileSync } from "node:fs";
import { hostname } from "node:os";
import { timingSafeEqual, randomBytes, createHash, randomUUID } from "node:crypto";

const PROTOCOL = 2;
const VERSION = "2.0.0-rc1";
const num = (k: string, d: number) => {
  const v = parseInt(process.env[k] ?? "", 10);
  return Number.isFinite(v) && v >= 0 ? v : d;
};
const PORT = num("CLAUDE_PEERS_PORT", 7899);
const LOCAL_BIND = process.env.CLAUDE_PEERS_LOCAL_BIND ?? process.env.CLAUDE_PEERS_HOST ?? "127.0.0.1";
const DB_PATH = process.env.CLAUDE_PEERS_DB ?? `${process.env.HOME}/.claude-peers.db`;
const LEASE_MS = num("CLAUDE_PEERS_LEASE_MS", 60_000);
const STALE_MS = num("CLAUDE_PEERS_STALE_MS", 30_000);
const OUTBOX_MIN_MS = Math.max(200, num("CLAUDE_PEERS_OUTBOX_MIN_MS", 5_000));
const OUTBOX_MAX_MS = num("CLAUDE_PEERS_OUTBOX_MAX_MS", 600_000);
const TTL_MS = num("CLAUDE_PEERS_TTL_MS", 7 * 24 * 3600_000);
const MAX_ATTEMPTS = num("CLAUDE_PEERS_MAX_ATTEMPTS", 25);
const REQUIRE_TOKEN = process.env.CLAUDE_PEERS_REQUIRE_TOKEN === "1";
const WAKE_ENABLED = process.env.CLAUDE_PEERS_WAKE !== "0";
const WAKE_CONFIG = process.env.CLAUDE_PEERS_WAKE_CONFIG ?? `${process.env.HOME}/.claude-peers-wake.json`;
const WAKE_THROTTLE_MS = num("CLAUDE_PEERS_WAKE_THROTTLE_MS", 60_000);
const NAME_RE = /^[a-z0-9][a-z0-9._-]{0,63}$/;

class HttpError extends Error {
  constructor(public status: number, msg: string) { super(msg); }
}
const nowIso = () => new Date().toISOString();
const sha256 = (s: string) => createHash("sha256").update(s).digest("hex");

// --- Mesh configuration (unchanged from the fleet fork) ---

type MeshConfig = { node: string; secret: string; bind: string; port: number; siblings: string[]; discovery: boolean };

function loadMesh(): MeshConfig | null {
  const path = process.env.CLAUDE_PEERS_MESH_CONFIG ?? `${process.env.HOME}/.claude-peers-mesh.json`;
  let file: Partial<MeshConfig> & { enabled?: boolean } = {};
  try { file = JSON.parse(readFileSync(path, "utf8")); } catch { /* no file */ }
  const envEnabled = process.env.CLAUDE_PEERS_MESH;
  const enabled = envEnabled !== undefined ? envEnabled === "1" : file.enabled !== false && (!!file.secret || !!process.env.CLAUDE_PEERS_SECRET);
  if (!enabled) return null;
  const secret = process.env.CLAUDE_PEERS_SECRET ?? file.secret ?? "";
  const bind = process.env.CLAUDE_PEERS_MESH_BIND ?? file.bind ?? "";
  if (secret.length < 16 || !bind) {
    console.error(`[claude-peers broker] mesh disabled: ${secret.length < 16 ? "secret missing/short" : "no bind address"} (${path})`);
    return null;
  }
  const siblings = (process.env.CLAUDE_PEERS_SIBLINGS ?? (file.siblings ?? []).join(",")).split(",").map((s) => s.trim()).filter(Boolean);
  return {
    node: process.env.CLAUDE_PEERS_NODE ?? file.node ?? hostname().split(".")[0].toLowerCase(),
    secret, bind,
    port: parseInt(process.env.CLAUDE_PEERS_MESH_PORT ?? String(file.port ?? PORT), 10),
    siblings,
    discovery: file.discovery !== false && process.env.CLAUDE_PEERS_DISCOVERY !== "0",
  };
}
const mesh = loadMesh();
const NODE = mesh?.node ?? (process.env.CLAUDE_PEERS_NODE ?? hostname().split(".")[0].toLowerCase());

// --- Database: additive migration of the v1 schema (old brokers can still open it) ---

const db = new Database(DB_PATH);
db.run("PRAGMA journal_mode = WAL");
db.run("PRAGMA busy_timeout = 3000");
db.run(`CREATE TABLE IF NOT EXISTS peers (
  id TEXT PRIMARY KEY, pid INTEGER NOT NULL, cwd TEXT NOT NULL, git_root TEXT, tty TEXT,
  summary TEXT NOT NULL DEFAULT '', registered_at TEXT NOT NULL, last_seen TEXT NOT NULL)`);
db.run(`CREATE TABLE IF NOT EXISTS messages (
  id INTEGER PRIMARY KEY AUTOINCREMENT, from_id TEXT NOT NULL, to_id TEXT NOT NULL, text TEXT NOT NULL,
  sent_at TEXT NOT NULL, delivered INTEGER NOT NULL DEFAULT 0)`);
db.run(`CREATE TABLE IF NOT EXISTS outbox (
  id INTEGER PRIMARY KEY AUTOINCREMENT, to_node TEXT NOT NULL, to_id TEXT NOT NULL, from_id TEXT NOT NULL,
  text TEXT NOT NULL, sent_at TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT)`);
function addColumn(table: string, col: string, decl: string) {
  const cols = db.query(`PRAGMA table_info(${table})`).all() as { name: string }[];
  if (!cols.some((c) => c.name === col)) db.run(`ALTER TABLE ${table} ADD COLUMN ${col} ${decl}`);
}
addColumn("peers", "name", "TEXT");
addColumn("peers", "token_hash", "TEXT");
addColumn("peers", "protocol", "INTEGER NOT NULL DEFAULT 1");
addColumn("messages", "msg_uid", "TEXT");
addColumn("messages", "to_name", "TEXT");
addColumn("messages", "sender_key", "TEXT");
addColumn("messages", "client_msg_id", "TEXT");
addColumn("messages", "origin", "TEXT");
addColumn("messages", "status", "TEXT NOT NULL DEFAULT 'queued'");
addColumn("messages", "claim_until", "INTEGER");
addColumn("messages", "attempts", "INTEGER NOT NULL DEFAULT 0");
addColumn("messages", "acked_at", "TEXT");
addColumn("messages", "completed_at", "TEXT");
addColumn("messages", "completion_note", "TEXT");
addColumn("messages", "dead_reason", "TEXT");
addColumn("outbox", "msg_uid", "TEXT");
addColumn("outbox", "to_name", "TEXT");
addColumn("outbox", "next_attempt_at", "INTEGER NOT NULL DEFAULT 0");
// Legacy rows: v1 already delivered = acked; v1 undelivered stay queued.
db.run("UPDATE messages SET status = 'acked' WHERE delivered = 1 AND status = 'queued'");
db.run("UPDATE messages SET msg_uid = ? || ':' || id WHERE msg_uid IS NULL", [NODE]);
db.run("UPDATE outbox SET msg_uid = ? || ':outbox:' || id WHERE msg_uid IS NULL", [NODE]);
db.run(`CREATE UNIQUE INDEX IF NOT EXISTS messages_uid ON messages(msg_uid)`);
db.run(`CREATE UNIQUE INDEX IF NOT EXISTS messages_origin ON messages(origin) WHERE origin IS NOT NULL`);
db.run(`CREATE INDEX IF NOT EXISTS messages_inbox ON messages(to_id, status)`);
db.run(`CREATE TABLE IF NOT EXISTS forwarded (
  msg_uid TEXT PRIMARY KEY, to_node TEXT NOT NULL, remote_uid TEXT, forwarded_at TEXT NOT NULL)`);
db.run(`CREATE TABLE IF NOT EXISTS dead_letters (
  msg_uid TEXT PRIMARY KEY, from_id TEXT, to_id TEXT, to_node TEXT, text TEXT, reason TEXT NOT NULL, dead_at TEXT NOT NULL)`);
db.run(`CREATE TABLE IF NOT EXISTS sender_dedupe (
  sender_key TEXT NOT NULL, client_msg_id TEXT NOT NULL, msg_uid TEXT NOT NULL, created_at TEXT NOT NULL,
  PRIMARY KEY (sender_key, client_msg_id))`);

type PeerRow = { id: string; pid: number; cwd: string; git_root: string | null; tty: string | null; summary: string;
  registered_at: string; last_seen: string; name: string | null; token_hash: string | null; protocol: number };
type MsgRow = { id: number; from_id: string; to_id: string; text: string; sent_at: string; delivered: number;
  msg_uid: string; to_name: string | null; status: string; attempts: number; claim_until: number | null };

const q = {
  peer: db.prepare(`SELECT * FROM peers WHERE id = ?`),
  peerByName: db.prepare(`SELECT * FROM peers WHERE name = ?`),
  peerByPid: db.prepare(`SELECT * FROM peers WHERE pid = ?`),
  allPeers: db.prepare(`SELECT * FROM peers`),
  insertPeer: db.prepare(`INSERT INTO peers (id, pid, cwd, git_root, tty, summary, registered_at, last_seen, name, token_hash, protocol)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
  deletePeer: db.prepare(`DELETE FROM peers WHERE id = ?`),
  setName: db.prepare(`UPDATE peers SET name = ? WHERE id = ?`),
  touch: db.prepare(`UPDATE peers SET last_seen = ? WHERE id = ?`),
  setSummary: db.prepare(`UPDATE peers SET summary = ? WHERE id = ?`),
  insertMsg: db.prepare(`INSERT INTO messages (from_id, to_id, text, sent_at, delivered, msg_uid, to_name, sender_key, client_msg_id, origin, status)
    VALUES (?, ?, ?, ?, 0, ?, ?, ?, ?, ?, 'queued')`),
  msgById: db.prepare(`SELECT * FROM messages WHERE id = ?`),
  msgByUid: db.prepare(`SELECT * FROM messages WHERE msg_uid = ?`),
  msgByOrigin: db.prepare(`SELECT * FROM messages WHERE origin = ?`),
  inbox: db.prepare(`SELECT * FROM messages WHERE to_id = ? AND (status = 'queued' OR (status = 'claimed' AND claim_until < ?))
    ORDER BY id ASC LIMIT 200`),
  claim: db.prepare(`UPDATE messages SET status = 'claimed', claim_until = ?, attempts = attempts + 1 WHERE id = ?`),
  ackLegacy: db.prepare(`UPDATE messages SET status = 'acked', delivered = 1, acked_at = ?, attempts = attempts + 1 WHERE id = ?`),
  ack: db.prepare(`UPDATE messages SET status = 'acked', delivered = 1, acked_at = ?, claim_until = NULL
    WHERE id = ? AND to_id = ? AND status IN ('claimed', 'queued')`),
  complete: db.prepare(`UPDATE messages SET status = 'completed', delivered = 1, completed_at = ?, completion_note = ?,
    acked_at = COALESCE(acked_at, ?) WHERE id = ? AND to_id = ? AND status IN ('claimed', 'queued', 'acked')`),
  readdressToName: db.prepare(`UPDATE messages SET to_id = '', claim_until = NULL,
    status = CASE WHEN status = 'claimed' THEN 'queued' ELSE status END
    WHERE to_id = ? AND status IN ('queued', 'claimed') AND to_name IS NOT NULL`),
  nameAll: db.prepare(`UPDATE messages SET to_name = ? WHERE to_id = ? AND status IN ('queued', 'claimed') AND to_name IS NULL`),
  adoptName: db.prepare(`UPDATE messages SET to_id = ? WHERE to_id = '' AND to_name = ? AND status IN ('queued', 'claimed')`),
  orphanUnnamed: db.prepare(`UPDATE messages SET claim_until = NULL, status = CASE WHEN status = 'claimed' THEN 'queued' ELSE status END
    WHERE to_id = ? AND status IN ('queued', 'claimed')`),
  insertOutbox: db.prepare(`INSERT INTO outbox (to_node, to_id, from_id, text, sent_at, attempts, last_error, msg_uid, to_name, next_attempt_at)
    VALUES (?, ?, ?, ?, ?, 0, NULL, ?, ?, 0)`),
  dueOutbox: db.prepare(`SELECT * FROM outbox WHERE next_attempt_at <= ? ORDER BY id ASC LIMIT 200`),
  deleteOutbox: db.prepare(`DELETE FROM outbox WHERE id = ?`),
  bumpOutbox: db.prepare(`UPDATE outbox SET attempts = attempts + 1, last_error = ?, next_attempt_at = ? WHERE id = ?`),
  outboxByUid: db.prepare(`SELECT * FROM outbox WHERE msg_uid = ?`),
  forward: db.prepare(`INSERT OR REPLACE INTO forwarded (msg_uid, to_node, remote_uid, forwarded_at) VALUES (?, ?, ?, ?)`),
  forwardedByUid: db.prepare(`SELECT * FROM forwarded WHERE msg_uid = ?`),
  dead: db.prepare(`INSERT OR REPLACE INTO dead_letters (msg_uid, from_id, to_id, to_node, text, reason, dead_at) VALUES (?, ?, ?, ?, ?, ?, ?)`),
  deadByUid: db.prepare(`SELECT * FROM dead_letters WHERE msg_uid = ?`),
  markDead: db.prepare(`UPDATE messages SET status = 'dead', dead_reason = ? WHERE id = ?`),
  dedupeGet: db.prepare(`SELECT msg_uid FROM sender_dedupe WHERE sender_key = ? AND client_msg_id = ?`),
  dedupePut: db.prepare(`INSERT OR IGNORE INTO sender_dedupe (sender_key, client_msg_id, msg_uid, created_at) VALUES (?, ?, ?, ?)`),
};

// --- Liveness & identity ---

function pidAlive(pid: number): boolean {
  try { process.kill(pid, 0); return true; } catch (e: any) { return e?.code === "EPERM"; }
}

/** A dead or departed peer: its row goes, its mail never does. */
function retirePeer(p: PeerRow, why: string) {
  q.deletePeer.run(p.id);
  if (p.name) {
    q.nameAll.run(p.name, p.id);
    q.readdressToName.run(p.id);
    const successor = q.peerByName.get(p.name) as PeerRow | null; // fast restart: successor already holds it
    if (successor) { q.adoptName.run(successor.id, p.name); wakeName(p.name); }
  } else {
    q.orphanUnnamed.run(p.id);
  }
  log(`retired peer ${p.id}${p.name ? ` (${p.name})` : ""}: ${why}`);
}

function cleanStalePeers() {
  for (const p of q.allPeers.all() as PeerRow[]) if (!pidAlive(p.pid)) retirePeer(p, "process gone");
  reapExpired();
}

function reapExpired() {
  const cutoff = new Date(Date.now() - TTL_MS).toISOString();
  const rows = db.query(`SELECT * FROM messages WHERE status IN ('queued','claimed') AND sent_at < ?`).all(cutoff) as MsgRow[];
  for (const m of rows) {
    const reason = m.to_id === "" ? `no session held name ${m.to_name} within TTL` :
      (q.peer.get(m.to_id) ? "not acknowledged within TTL" : "recipient session ended and had no stable name");
    deadLetter(m.msg_uid, m.from_id, m.to_id || `name:${m.to_name}`, NODE, m.text, reason);
    q.markDead.run(reason, m.id);
  }
  const stuck = db.query(`SELECT * FROM messages WHERE status = 'claimed' AND attempts >= ?`).all(MAX_ATTEMPTS) as MsgRow[];
  for (const m of stuck) {
    if ((m.claim_until ?? 0) > Date.now()) continue;
    const reason = `delivered ${m.attempts} times without acknowledgement`;
    deadLetter(m.msg_uid, m.from_id, m.to_id, NODE, m.text, reason);
    q.markDead.run(reason, m.id);
  }
}

function deadLetter(uid: string, from: string, to: string, node: string, text: string, reason: string) {
  q.dead.run(uid, from, to, node, text, reason, nowIso());
  log(`DEAD-LETTER ${uid} → ${to}@${node}: ${reason}`);
}

function generateId(): string {
  const chars = "abcdefghijklmnopqrstuvwxyz0123456789";
  let id = "";
  for (let i = 0; i < 8; i++) id += chars[Math.floor(Math.random() * chars.length)];
  return id;
}

function parseCardName(summary: string): string | null {
  const m = /(?:^|\|)\s*name=([a-z0-9][a-z0-9._-]{0,63})\s*(?:\||$)/i.exec(summary ?? "");
  return m ? m[1].toLowerCase() : null;
}

/** Bind `name` to `peer`. A different LIVE holder wins (409); a dead holder is retired first. */
function bindName(peer: PeerRow, name: string) {
  if (!NAME_RE.test(name)) throw new HttpError(400, `invalid name ${name}`);
  const holder = q.peerByName.get(name) as PeerRow | null;
  if (holder && holder.id !== peer.id) {
    if (pidAlive(holder.pid)) throw new HttpError(409, `name ${name} is held by live peer ${holder.id}`);
    retirePeer(holder, `name ${name} reclaimed by ${peer.id}`);
  }
  q.setName.run(name, peer.id);
  q.adoptName.run(peer.id, name);
}

function bearer(req?: Request): string | undefined {
  const h = req?.headers.get("authorization") ?? "";
  return h.startsWith("Bearer ") ? h.slice(7) : undefined;
}
function safeEq(a: string, b: string): boolean {
  const x = Buffer.from(a), y = Buffer.from(b);
  return x.length === y.length && timingSafeEqual(x, y);
}
function authPeer(id: string, token: string | undefined, req?: Request): PeerRow {
  const p = q.peer.get(String(id ?? "")) as PeerRow | null;
  if (!p) throw new HttpError(404, `Peer ${id} not found`);
  const presented = token ?? bearer(req);
  if (p.protocol >= 2 || REQUIRE_TOKEN) {
    if (!presented || !p.token_hash || !safeEq(sha256(presented), p.token_hash)) throw new HttpError(403, `peer token required for ${id}`);
  }
  return p;
}
function log(s: string) { console.error(`[claude-peers broker] ${s}`); }

// --- Wake hook (Codex has no channel push; Claude sessions use the channel / native messaging) ---

const lastWake = new Map<string, number>();
function wakeTargets(): Record<string, { kind: string; thread?: string; resume?: boolean; remote?: string }> {
  try { return JSON.parse(readFileSync(WAKE_CONFIG, "utf8")); } catch { return {}; }
}
function wakeName(name: string | null) {
  if (!WAKE_ENABLED || !name) return;
  const t = wakeTargets()[name];
  if (!t || t.kind !== "codex" || !t.thread) return;
  if (Date.now() - (lastWake.get(name) ?? 0) < WAKE_THROTTLE_MS) return;
  lastWake.set(name, Date.now());
  const msg = "[claude-peers] You have new peer message(s). Call the claude-peers check_messages tool now, handle them, and reply with send_message.";
  const args = [process.env.CLAUDE_PEERS_CODEX_BIN ?? "codex", "queue", "--thread", t.thread, "--message", msg];
  if (t.resume) args.push("--resume");
  if (t.remote) args.push("--remote", t.remote);
  try {
    const p = Bun.spawn(args, { stdin: "ignore", stdout: "ignore", stderr: "pipe" });
    p.exited.then(async (code) => {
      const err = code === 0 ? "" : (await new Response(p.stderr).text()).trim().split("\n").slice(-2).join(" | ").slice(0, 300);
      log(`wake ${name} via codex queue → exit ${code}${err ? `: ${err}` : ""}`);
    });
  } catch (e) { log(`wake ${name} failed: ${String(e)}`); }
}

// --- Mesh: siblings, auth, forwarding ---

type Sibling = { node: string; addr: string; lastSeen: string; peers: number };
const siblings = new Map<string, Sibling>();
const knownAddrs = new Set<string>(mesh?.siblings ?? []);

function meshUrl(addr: string, path: string): string {
  const withPort = addr.includes(":") ? addr : `${addr}:${mesh?.port ?? PORT}`;
  return `http://${withPort}${path}`;
}
function authHeaders(): Record<string, string> {
  return { Authorization: `Bearer ${mesh!.secret}`, "Content-Type": "application/json", "X-Peers-Node": mesh!.node };
}
function meshAuthorized(req: Request): boolean {
  return !!mesh && safeEq(bearer(req) ?? "", mesh.secret);
}
async function meshFetch<T>(addr: string, path: string, body?: unknown, timeoutMs = 1500): Promise<T> {
  const res = await fetch(meshUrl(addr, path), {
    method: body === undefined ? "GET" : "POST", headers: authHeaders(),
    body: body === undefined ? undefined : JSON.stringify(body), signal: AbortSignal.timeout(timeoutMs),
  });
  if (!res.ok) {
    let detail = "";
    try { const j = (await res.json()) as { error?: string }; detail = j?.error ? `: ${j.error}` : ""; } catch { /* */ }
    const err = new Error(`${path} → HTTP ${res.status}${detail}`) as Error & { status?: number };
    err.status = res.status;
    throw err;
  }
  return (await res.json()) as T;
}

async function discoverTailnetAddrs(): Promise<string[]> {
  if (!mesh?.discovery) return [];
  const bin = process.env.CLAUDE_PEERS_TAILSCALE ?? "/Applications/Tailscale.app/Contents/MacOS/Tailscale";
  try {
    const proc = Bun.spawn([bin, "status", "--json"], { stdout: "pipe", stderr: "ignore" });
    const status = JSON.parse(await new Response(proc.stdout).text()) as { Peer?: Record<string, { Online?: boolean; TailscaleIPs?: string[] }> };
    return Object.values(status.Peer ?? {}).filter((p) => p.Online && p.TailscaleIPs?.[0]).map((p) => p.TailscaleIPs![0]);
  } catch { return []; }
}

async function refreshSiblings(): Promise<void> {
  if (!mesh) return;
  for (const a of await discoverTailnetAddrs()) knownAddrs.add(a);
  const seen = new Set<string>();
  await Promise.all([...knownAddrs].map(async (addr) => {
    try {
      const hello = await meshFetch<{ node: string; peers: number }>(addr, "/mesh/hello");
      if (!hello.node || hello.node === mesh.node) return;
      seen.add(hello.node);
      siblings.set(hello.node, { node: hello.node, addr, lastSeen: nowIso(), peers: hello.peers });
    } catch { /* keep previous record */ }
  }));
  for (const node of seen) db.run(`UPDATE outbox SET next_attempt_at = 0 WHERE to_node = ? AND attempts > 0 AND last_error LIKE '%not currently reachable%'`, [node]);
  const cutoff = Date.now() - 10 * 60_000;
  for (const [node, s] of siblings) if (!seen.has(node) && Date.parse(s.lastSeen) < cutoff) siblings.delete(node);
}

async function remotePeers(): Promise<any[]> {
  if (!mesh) return [];
  const out: any[] = [];
  await Promise.all([...siblings.values()].map(async (s) => {
    try {
      const peers = await meshFetch<any[]>(s.addr, "/mesh/peers", {});
      for (const p of peers) out.push({ ...p, id: `${p.id}@${s.node}`, node: s.node, summary: `[${s.node}] ${p.summary}`.trim() });
    } catch { /* absent */ }
  }));
  return out;
}

type Address = { kind: "id" | "name"; value: string; node: string | null };
function parseAddress(to: string): Address {
  let s = to.trim();
  let node: string | null = null;
  const at = s.lastIndexOf("@");
  if (at > 0 && at < s.length - 1) { node = s.slice(at + 1).toLowerCase(); s = s.slice(0, at); }
  if (node && node === NODE) node = null; // own node qualified → local (BRAVO self-outbox bug)
  if (s.startsWith("name:")) return { kind: "name", value: s.slice(5).toLowerCase(), node };
  return { kind: "id", value: s, node };
}

async function deliverRemote(node: string, payload: Record<string, unknown>): Promise<{ msg_uid?: string }> {
  const s = siblings.get(node);
  if (!s) throw new Error(`node ${node} not currently reachable`);
  const res = await meshFetch<{ ok: boolean; error?: string; msg_uid?: string }>(s.addr, "/mesh/deliver", payload, 3000);
  if (!res.ok) throw new Error(res.error ?? "deliver failed");
  return res;
}

let flushing = false;
async function flushOutbox(): Promise<void> {
  if (!mesh || flushing) return;
  flushing = true;
  try {
    for (const row of q.dueOutbox.all(Date.now()) as any[]) {
      const payload = { from_id: row.from_id, to_id: row.to_id, to_name: row.to_name, text: row.text, origin: row.msg_uid, sent_at: row.sent_at };
      try {
        if (!siblings.has(row.to_node)) await refreshSiblings();
        const r = await deliverRemote(row.to_node, payload);
        q.forward.run(row.msg_uid, row.to_node, r.msg_uid ?? null, nowIso());
        q.deleteOutbox.run(row.id);
      } catch (e: any) {
        const msg = e instanceof Error ? e.message : String(e);
        const terminal = e?.status === 404 || e?.status === 400;
        const tooOld = Date.now() - Date.parse(row.sent_at) > TTL_MS;
        if (terminal || tooOld) {
          deadLetter(row.msg_uid, row.from_id, row.to_name ? `name:${row.to_name}` : row.to_id, row.to_node, row.text,
            terminal ? `recipient not found on ${row.to_node}: ${msg}` : `node ${row.to_node} unreachable for TTL`);
          q.deleteOutbox.run(row.id);
        } else {
          const delay = Math.min(OUTBOX_MAX_MS, OUTBOX_MIN_MS * 2 ** Math.min(row.attempts, 16));
          q.bumpOutbox.run(msg.slice(0, 200), Date.now() + delay, row.id);
        }
      }
    }
  } finally { flushing = false; }
}

// --- Core: store a message for a local recipient (idempotent on origin) ---

function storeLocal(a: { from_id: string; to: Address; text: string; sender_key: string; client_msg_id: string | null; origin: string | null }) {
  if (a.origin) {
    const ex = q.msgByOrigin.get(a.origin) as MsgRow | null;
    if (ex) return { msg_uid: ex.msg_uid, duplicate: true, to_id: ex.to_id, waiting_for_name: ex.to_id === "" };
  }
  let toId = "";
  let toName: string | null = null;
  if (a.to.kind === "id") {
    const p = q.peer.get(a.to.value) as PeerRow | null;
    if (!p) throw new HttpError(404, `Peer ${a.to.value} not found`);
    toId = p.id; toName = p.name;
  } else {
    if (!NAME_RE.test(a.to.value)) throw new HttpError(400, `invalid name ${a.to.value}`);
    const p = q.peerByName.get(a.to.value) as PeerRow | null;
    toName = a.to.value;
    toId = p && pidAlive(p.pid) ? p.id : "";
  }
  const uid = `${NODE}:${randomUUID()}`;
  q.insertMsg.run(a.from_id, toId, a.text, nowIso(), uid, toName, a.sender_key, a.client_msg_id, a.origin);
  wakeName(toName);
  return { msg_uid: uid, duplicate: false, to_id: toId, waiting_for_name: toId === "" };
}

// --- Request handlers (local API) ---

function handleRegister(body: any) {
  const now = nowIso();
  const proto = Number(body.protocol) >= 2 ? 2 : 1;
  if (REQUIRE_TOKEN && proto < 2) throw new HttpError(426, "protocol 2 client required (upgrade server.ts)");
  const existing = q.peerByPid.get(body.pid) as PeerRow | null;
  if (existing) {
    // The pid is only a number in the request body. A live protocol-2 registration may be replaced only by
    // someone holding its token — otherwise any local process could evict a session and then claim its name.
    if (existing.protocol >= 2 && pidAlive(existing.pid)) {
      const t = body.token ? String(body.token) : "";
      if (!t || !existing.token_hash || !safeEq(sha256(t), existing.token_hash))
        throw new HttpError(409, `pid ${body.pid} is already registered as ${existing.id}; re-registering it requires that session's token`);
    }
    retirePeer(existing, "same process re-registered");
  }
  const id = generateId();
  const token = proto >= 2 ? randomBytes(24).toString("hex") : null;
  q.insertPeer.run(id, body.pid, body.cwd ?? "", body.git_root ?? null, body.tty ?? null, body.summary ?? "", now, now,
    null, token ? sha256(token) : null, proto);
  const peer = q.peer.get(id) as PeerRow;
  let name: string | null = null;
  let name_error: string | undefined;
  const wanted = body.name ? String(body.name).toLowerCase() : parseCardName(body.summary ?? "");
  if (wanted) {
    try { bindName(peer, wanted); name = wanted; } catch (e: any) { name_error = e.message; }
  }
  return { id, token, name, name_error, node: NODE, protocol: PROTOCOL };
}

function handleSetSummary(body: any, req: Request) {
  const p = authPeer(body.id, body.token, req);
  q.setSummary.run(body.summary ?? "", p.id);
  const card = parseCardName(body.summary ?? "");
  let name_error: string | undefined;
  if (card && card !== p.name) { try { bindName(p, card); } catch (e: any) { name_error = e.message; } }
  return { ok: true, name: (q.peer.get(p.id) as PeerRow).name, name_error };
}

function publicPeer(p: PeerRow) {
  const { token_hash, ...rest } = p;
  return { ...rest, node: NODE, legacy: p.protocol < 2 };
}

async function handleListPeers(body: any) {
  let peers = q.allPeers.all() as PeerRow[];
  if (body.scope === "directory") peers = peers.filter((p) => p.cwd === body.cwd);
  if (body.scope === "repo") peers = peers.filter((p) => (body.git_root ? p.git_root === body.git_root : p.cwd === body.cwd));
  if (body.exclude_id) peers = peers.filter((p) => p.id !== body.exclude_id);
  const live: any[] = [];
  for (const p of peers) {
    if (!pidAlive(p.pid)) { retirePeer(p, "process gone (list)"); continue; }
    live.push(publicPeer(p));
  }
  if ((body.scope ?? "machine") === "machine" && mesh) return live.concat(await remotePeers());
  return live;
}

async function handleSendMessage(body: any, req: Request) {
  if (!body?.from_id || !body?.to_id || typeof body.text !== "string") throw new HttpError(400, "from_id, to_id and text are required");
  const sender = authPeer(body.from_id, body.token, req);
  const to = parseAddress(String(body.to_id));
  const senderKey = sender.name ? `name:${sender.name}` : sender.id;
  const cmid = body.client_msg_id ? String(body.client_msg_id).slice(0, 128) : null;
  if (cmid) {
    const prior = q.dedupeGet.get(senderKey, cmid) as { msg_uid: string } | null;
    if (prior) return { ok: true, msg_uid: prior.msg_uid, msg_id: prior.msg_uid, duplicate: true, status: statusOf(prior.msg_uid).status };
  }
  if (to.node) {
    if (!mesh) return { ok: false, error: `Peer ${body.to_id} is on another node and this broker is not meshed` };
    const uid = `${NODE}:${randomUUID()}`;
    const payload = { from_id: sender.name ? `name:${sender.name}@${NODE}` : `${sender.id}@${NODE}`,
      to_id: to.kind === "id" ? to.value : "", to_name: to.kind === "name" ? to.value : null,
      text: body.text, origin: uid, sent_at: nowIso() };
    try {
      const r = await deliverRemote(to.node, payload);
      q.forward.run(uid, to.node, r.msg_uid ?? null, nowIso());
      if (cmid) q.dedupePut.run(senderKey, cmid, uid, nowIso());
      return { ok: true, msg_uid: uid, msg_id: uid, status: "forwarded" };
    } catch (e: any) {
      if (e?.status === 404 || e?.status === 400) return { ok: false, error: `Peer ${body.to_id} not found on node ${to.node}` };
      q.insertOutbox.run(to.node, payload.to_id, payload.from_id, body.text, payload.sent_at, uid, payload.to_name);
      if (cmid) q.dedupePut.run(senderKey, cmid, uid, nowIso());
      return { ok: true, queued: true, msg_uid: uid, msg_id: uid, status: "queued_remote", detail: e?.message };
    }
  }
  const r = storeLocal({ from_id: sender.id, to, text: body.text, sender_key: senderKey, client_msg_id: cmid, origin: null });
  if (cmid) q.dedupePut.run(senderKey, cmid, r.msg_uid, nowIso());
  return { ok: true, msg_uid: r.msg_uid, msg_id: r.msg_uid, status: r.waiting_for_name ? "waiting_for_name" : "queued" };
}

function handlePoll(body: any, req: Request) {
  const p = authPeer(body.id, body.token, req);
  q.touch.run(nowIso(), p.id);
  if (p.name) q.adoptName.run(p.id, p.name);
  const rows = q.inbox.all(p.id, Date.now()) as MsgRow[];
  const leaseUntil = Date.now() + LEASE_MS;
  for (const m of rows) {
    if (p.protocol >= 2) q.claim.run(leaseUntil, m.id);
    else q.ackLegacy.run(nowIso(), m.id); // protocol 1: old at-most-once semantics, unchanged
  }
  return { messages: rows.map((m) => ({ id: m.id, msg_uid: m.msg_uid, from_id: m.from_id, to_id: p.id, to_name: m.to_name,
    text: m.text, sent_at: m.sent_at, delivered: p.protocol < 2, attempt: m.attempts + 1 })) };
}

function resolveOwn(p: PeerRow, mid: number | string): MsgRow | null {
  const row = (typeof mid === "number" ? q.msgById.get(mid) : q.msgByUid.get(String(mid))) as MsgRow | null;
  return row && row.to_id === p.id ? row : null;
}

function handleAck(body: any, req: Request) {
  const p = authPeer(body.id, body.token, req);
  let acked = 0;
  for (const mid of ((body.msg_ids ?? []) as (number | string)[]).slice(0, 500)) {
    const row = resolveOwn(p, mid);
    if (row) acked += q.ack.run(nowIso(), row.id, p.id).changes;
  }
  return { ok: true, acked };
}

function handleComplete(body: any, req: Request) {
  const p = authPeer(body.id, body.token, req);
  const row = resolveOwn(p, body.msg_id);
  if (!row) return { ok: false, error: "message not found in your mailbox" };
  const now = nowIso();
  const r = q.complete.run(now, body.note ? String(body.note).slice(0, 2000) : null, now, row.id, p.id);
  return { ok: r.changes > 0, error: r.changes > 0 ? undefined : "message already final" };
}

function statusOf(uid: string): Record<string, unknown> & { status: string; node?: string } {
  const m = q.msgByUid.get(uid) as any;
  if (m) {
    const map: Record<string, string> = { queued: m.to_id === "" ? "sent_waiting_for_name" : "sent", claimed: "delivered",
      acked: "acknowledged", completed: "completed", dead: "dead" };
    return { msg_uid: uid, status: map[m.status] ?? m.status, detail: m.dead_reason ?? m.completion_note ?? undefined,
      node: NODE, attempts: m.attempts, at: m.completed_at ?? m.acked_at ?? m.sent_at };
  }
  const d = q.deadByUid.get(uid) as any;
  if (d) return { msg_uid: uid, status: "dead", detail: d.reason, node: d.to_node, at: d.dead_at };
  const o = q.outboxByUid.get(uid) as any;
  if (o) return { msg_uid: uid, status: "queued_remote", detail: o.last_error ?? undefined, node: o.to_node, attempts: o.attempts };
  const f = q.forwardedByUid.get(uid) as any;
  if (f) return { msg_uid: uid, status: "forwarded", node: f.to_node, detail: f.remote_uid ?? undefined };
  return { msg_uid: uid, status: "unknown" };
}

async function handleStatus(body: any) {
  const out = [];
  for (const uid of ((body.msg_ids ?? []) as string[]).slice(0, 200)) {
    let s = statusOf(String(uid));
    if (s.status === "forwarded" && s.node && mesh) {
      const sib = siblings.get(s.node);
      if (sib) {
        try {
          const r = await meshFetch<{ statuses: any[] }>(sib.addr, "/mesh/status", { origins: [uid] }, 1500);
          if (r.statuses?.[0] && r.statuses[0].status !== "unknown") s = { ...r.statuses[0], msg_uid: String(uid), node: s.node };
        } catch { /* report forwarded */ }
      }
    }
    out.push(s);
  }
  return { statuses: out };
}

function handleUnregister(body: any, req: Request) {
  const p = authPeer(body.id, body.token, req);
  retirePeer(p, "unregistered");
  return { ok: true };
}

// --- Mesh API ---

async function handleMesh(req: Request, path: string): Promise<Response> {
  if (!mesh) return Response.json({ error: "mesh disabled" }, { status: 404 });
  if (!meshAuthorized(req)) return Response.json({ error: "unauthorized" }, { status: 401 });
  const live = () => (q.allPeers.all() as PeerRow[]).filter((p) => pidAlive(p.pid));
  switch (path) {
    case "/mesh/hello":
      return Response.json({ node: mesh.node, protocol: PROTOCOL, peers: live().length });
    case "/mesh/peers":
      return Response.json(live().map(publicPeer));
    case "/mesh/deliver": {
      const b = (await req.json()) as any;
      if (!b?.from_id || (!b?.to_id && !b?.to_name) || typeof b.text !== "string") return Response.json({ ok: false, error: "bad request" }, { status: 400 });
      const to: Address = b.to_name ? { kind: "name", value: String(b.to_name), node: null } : { kind: "id", value: String(b.to_id), node: null };
      try {
        const r = storeLocal({ from_id: String(b.from_id), to, text: b.text, sender_key: `mesh:${b.from_id}`, client_msg_id: null, origin: b.origin ?? null });
        return Response.json({ ok: true, msg_uid: r.msg_uid, duplicate: r.duplicate });
      } catch (e: any) {
        return Response.json({ ok: false, error: e.message }, { status: e instanceof HttpError ? e.status : 500 });
      }
    }
    case "/mesh/status": {
      const b = (await req.json()) as any;
      const statuses = ((b?.origins ?? []) as string[]).slice(0, 200).map((o) => {
        const m = q.msgByOrigin.get(String(o)) as any;
        return m ? statusOf(m.msg_uid) : { msg_uid: o, status: "unknown" };
      });
      return Response.json({ statuses });
    }
    default:
      return Response.json({ error: "not found" }, { status: 404 });
  }
}

// --- HTTP ---

function health(): Response {
  const c = (sql: string) => (db.query(sql).get() as { n: number }).n;
  return Response.json({
    status: "ok", protocol: PROTOCOL, version: VERSION, node: NODE,
    peers: c("SELECT COUNT(*) AS n FROM peers"),
    mail: {
      pending: c("SELECT COUNT(*) AS n FROM messages WHERE status IN ('queued','claimed') AND to_id != ''"),
      waiting_for_name: c("SELECT COUNT(*) AS n FROM messages WHERE status IN ('queued','claimed') AND to_id = ''"),
      dead_letters: c("SELECT COUNT(*) AS n FROM dead_letters"),
      outbox: c("SELECT COUNT(*) AS n FROM outbox"),
    },
    ...(mesh ? { mesh: { node: mesh.node, bind: `${mesh.bind}:${mesh.port}`,
      siblings: [...siblings.values()].map((s) => ({ node: s.node, addr: s.addr, peers: s.peers, lastSeen: s.lastSeen })),
      outbox: c("SELECT COUNT(*) AS n FROM outbox") } } : { mesh: null }),
  });
}

async function localFetch(req: Request): Promise<Response> {
  const path = new URL(req.url).pathname;
  if (path.startsWith("/mesh/")) return handleMesh(req, path);
  if (req.method !== "POST") {
    if (path === "/health") return health();
    return new Response("claude-peers broker", { status: 200 });
  }
  try {
    const body = (await req.json()) as any;
    switch (path) {
      case "/register": return Response.json(handleRegister(body));
      case "/heartbeat": { const p = authPeer(body.id, body.token, req); q.touch.run(nowIso(), p.id); return Response.json({ ok: true }); }
      case "/set-summary": return Response.json(handleSetSummary(body, req));
      case "/list-peers": return Response.json(await handleListPeers(body));
      case "/send-message": return Response.json(await handleSendMessage(body, req));
      case "/poll-messages": return Response.json(handlePoll(body, req));
      case "/ack": return Response.json(handleAck(body, req));
      case "/complete": return Response.json(handleComplete(body, req));
      case "/message-status": return Response.json(await handleStatus(body));
      case "/unregister": return Response.json(handleUnregister(body, req));
      default: return Response.json({ error: "not found" }, { status: 404 });
    }
  } catch (e: any) {
    const status = e instanceof HttpError ? e.status : 500;
    return Response.json({ ok: false, error: e?.message ?? String(e) }, { status });
  }
}

cleanStalePeers();
setInterval(cleanStalePeers, Math.max(500, Math.min(STALE_MS, 30_000)));

Bun.serve({ port: PORT, hostname: LOCAL_BIND, fetch: localFetch });
log(`v${VERSION} protocol ${PROTOCOL} listening on ${LOCAL_BIND}:${PORT} (db: ${DB_PATH}, lease ${LEASE_MS}ms)`);

const meshSharesLocal = !!mesh && mesh.port === PORT && (mesh.bind === LOCAL_BIND || LOCAL_BIND === "0.0.0.0");
if (mesh && !meshSharesLocal) {
  Bun.serve({
    port: mesh.port, hostname: mesh.bind,
    async fetch(req) {
      const path = new URL(req.url).pathname;
      if (path.startsWith("/mesh/")) return handleMesh(req, path);
      if (path === "/health" && req.method === "GET") return health();
      return Response.json({ error: "not found" }, { status: 404 });
    },
  });
  log(`mesh node "${mesh.node}" listening on ${mesh.bind}:${mesh.port}; siblings: ${mesh.siblings.join(", ") || "(discovery only)"}`);
} else if (mesh) {
  log(`mesh node "${mesh.node}" sharing the local listener (${LOCAL_BIND}:${PORT})`);
}

if (mesh) {
  void refreshSiblings().then(flushOutbox);
  setInterval(() => void refreshSiblings().then(flushOutbox), 30_000);
  setInterval(() => void flushOutbox(), OUTBOX_MIN_MS);
}
