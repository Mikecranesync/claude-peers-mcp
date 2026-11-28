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
const VERSION = "2.0.0-rc6";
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
// Optional role enrollment: {"<name>": "<sha256 hex of the role secret>"}. A listed name can only be bound by a
// caller presenting that secret (role_secret). Unlisted names stay first-come among this OS user's processes.
const ROLES_CONFIG = process.env.CLAUDE_PEERS_ROLES_CONFIG ?? `${process.env.HOME}/.claude-peers-roles.json`;
const NAME_RE = /^[a-z0-9][a-z0-9._-]{0,63}$/;
// A protocol-2 server heartbeats every 15 s; a registration silent this long is treated as gone even if
// its pid number is alive again (pid recycling).
const HEARTBEAT_STALE_MS = num("CLAUDE_PEERS_HEARTBEAT_STALE_MS", 5 * 60_000);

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
addColumn("peers", "instance_hash", "TEXT");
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
addColumn("outbox", "from_name", "TEXT");
// Legacy rows: v1 already delivered = acked; v1 undelivered stay queued.
db.run("UPDATE messages SET status = 'acked', claim_until = NULL WHERE delivered = 1 AND status IN ('queued','claimed')");
db.run("UPDATE messages SET msg_uid = ? || ':' || id WHERE msg_uid IS NULL", [NODE]);
db.run("UPDATE outbox SET msg_uid = ? || ':outbox:' || id WHERE msg_uid IS NULL", [NODE]);
db.run(`CREATE UNIQUE INDEX IF NOT EXISTS messages_uid ON messages(msg_uid)`);
db.run(`CREATE UNIQUE INDEX IF NOT EXISTS messages_origin ON messages(origin) WHERE origin IS NOT NULL`);
db.run(`CREATE INDEX IF NOT EXISTS messages_inbox ON messages(to_id, status)`);
db.run(`UPDATE peers SET name = NULL WHERE name IS NOT NULL AND rowid NOT IN (SELECT MIN(rowid) FROM peers WHERE name IS NOT NULL GROUP BY name)`);
db.run(`CREATE UNIQUE INDEX IF NOT EXISTS peers_name ON peers(name) WHERE name IS NOT NULL`);
db.run(`CREATE TABLE IF NOT EXISTS forwarded (
  msg_uid TEXT PRIMARY KEY, to_node TEXT NOT NULL, remote_uid TEXT, forwarded_at TEXT NOT NULL)`);
addColumn("forwarded", "from_id", "TEXT");
db.run(`CREATE TABLE IF NOT EXISTS dead_letters (
  msg_uid TEXT PRIMARY KEY, from_id TEXT, to_id TEXT, to_node TEXT, text TEXT, reason TEXT NOT NULL, dead_at TEXT NOT NULL)`);
db.run(`CREATE TABLE IF NOT EXISTS peer_secrets_backup (peer_id TEXT PRIMARY KEY, token_hash TEXT, instance_hash TEXT)`);
// Re-upgrade after downgrade-prep: restore the secrets it parked, for peers that still exist.
db.run(`UPDATE peers SET token_hash = (SELECT token_hash FROM peer_secrets_backup b WHERE b.peer_id = peers.id),
  instance_hash = (SELECT instance_hash FROM peer_secrets_backup b WHERE b.peer_id = peers.id)
  WHERE token_hash IS NULL AND id IN (SELECT peer_id FROM peer_secrets_backup)`);
db.run(`DELETE FROM peer_secrets_backup`);
// M3: an unnamed session retired after a heartbeat outage gets its mailbox back when the same process re-registers.
db.run(`CREATE TABLE IF NOT EXISTS retired_instances (instance_hash TEXT NOT NULL, peer_id TEXT NOT NULL, retired_at TEXT NOT NULL)`);
db.run(`CREATE TABLE IF NOT EXISTS sender_dedupe (
  sender_key TEXT NOT NULL, client_msg_id TEXT NOT NULL, msg_uid TEXT NOT NULL, created_at TEXT NOT NULL,
  PRIMARY KEY (sender_key, client_msg_id))`);

type PeerRow = { id: string; pid: number; cwd: string; git_root: string | null; tty: string | null; summary: string;
  registered_at: string; last_seen: string; name: string | null; token_hash: string | null; protocol: number;
  instance_hash: string | null };
type MsgRow = { id: number; from_id: string; to_id: string; text: string; sent_at: string; delivered: number;
  msg_uid: string; to_name: string | null; status: string; attempts: number; claim_until: number | null };

const q = {
  peer: db.prepare(`SELECT * FROM peers WHERE id = ?`),
  peerByName: db.prepare(`SELECT * FROM peers WHERE name = ?`),
  peerByPid: db.prepare(`SELECT * FROM peers WHERE pid = ?`),
  allPeers: db.prepare(`SELECT * FROM peers`),
  insertPeer: db.prepare(`INSERT INTO peers (id, pid, cwd, git_root, tty, summary, registered_at, last_seen, name, token_hash, protocol, instance_hash)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`),
  deletePeer: db.prepare(`DELETE FROM peers WHERE id = ?`),
  setName: db.prepare(`UPDATE peers SET name = ? WHERE id = ?`),
  touch: db.prepare(`UPDATE peers SET last_seen = ? WHERE id = ?`),
  setSummary: db.prepare(`UPDATE peers SET summary = ? WHERE id = ?`),
  insertMsg: db.prepare(`INSERT INTO messages (from_id, to_id, text, sent_at, delivered, msg_uid, to_name, sender_key, client_msg_id, origin, status)
    VALUES (?, ?, ?, ?, 0, ?, ?, ?, ?, ?, 'queued')`),
  msgById: db.prepare(`SELECT * FROM messages WHERE id = ?`),
  msgByUid: db.prepare(`SELECT * FROM messages WHERE msg_uid = ?`),
  msgByOrigin: db.prepare(`SELECT * FROM messages WHERE origin = ?`),
  inbox: db.prepare(`SELECT * FROM messages WHERE to_id = ? AND attempts < ? AND sent_at >= ?
    AND (?5 IS NULL OR to_name IS NULL OR to_name = ?5)
    AND (status = 'queued' OR (status = 'claimed' AND claim_until < ?4))
    ORDER BY id ASC LIMIT 200`),
  claim: db.prepare(`UPDATE messages SET status = 'claimed', claim_until = ?, attempts = attempts + 1 WHERE id = ?`),
  ackLegacy: db.prepare(`UPDATE messages SET status = 'acked', delivered = 1, acked_at = ?, attempts = attempts + 1 WHERE id = ?`),
  ack: db.prepare(`UPDATE messages SET status = 'acked', delivered = 1, acked_at = ?, claim_until = NULL
    WHERE id = ? AND to_id = ? AND status = 'claimed'`),
  complete: db.prepare(`UPDATE messages SET status = 'completed', delivered = 1, completed_at = ?, completion_note = ?,
    acked_at = COALESCE(acked_at, ?) WHERE id = ? AND to_id = ? AND status IN ('claimed', 'acked')`),
  readdressToName: db.prepare(`UPDATE messages SET to_id = '', claim_until = NULL,
    status = CASE WHEN status = 'claimed' THEN 'queued' ELSE status END
    WHERE to_id = ? AND status IN ('queued', 'claimed') AND to_name IS NOT NULL`),
  nameAll: db.prepare(`UPDATE messages SET to_name = ? WHERE to_id = ? AND status IN ('queued', 'claimed') AND to_name IS NULL`),
  adoptName: db.prepare(`UPDATE messages SET to_id = ? WHERE to_id = '' AND to_name = ? AND status IN ('queued', 'claimed')`),
  orphanUnnamed: db.prepare(`UPDATE messages SET claim_until = NULL, status = CASE WHEN status = 'claimed' THEN 'queued' ELSE status END
    WHERE to_id = ? AND status IN ('queued', 'claimed')`),
  insertOutbox: db.prepare(`INSERT INTO outbox (to_node, to_id, from_id, text, sent_at, attempts, last_error, msg_uid, to_name, next_attempt_at, from_name)
    VALUES (?, ?, ?, ?, ?, 0, NULL, ?, ?, 0, ?)`),
  dueOutbox: db.prepare(`SELECT * FROM outbox WHERE next_attempt_at <= ? ORDER BY id ASC LIMIT 200`),
  deleteOutbox: db.prepare(`DELETE FROM outbox WHERE id = ?`),
  bumpOutbox: db.prepare(`UPDATE outbox SET attempts = attempts + 1, last_error = ?, next_attempt_at = ? WHERE id = ?`),
  outboxByUid: db.prepare(`SELECT * FROM outbox WHERE msg_uid = ?`),
  forward: db.prepare(`INSERT OR REPLACE INTO forwarded (msg_uid, to_node, remote_uid, forwarded_at, from_id) VALUES (?, ?, ?, ?, ?)`),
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
/** Alive = the pid exists AND (legacy peer, or a protocol-2 peer that heartbeated recently). */
function peerAlive(p: PeerRow): boolean {
  if (!pidAlive(p.pid)) return false;
  if (p.protocol >= 2 && Date.now() - Date.parse(p.last_seen) > HEARTBEAT_STALE_MS) return false;
  return true;
}

/** A dead or departed peer: its row goes, its mail never does. */
/** A dead or departed peer: its row goes, its mail never does. Deletion and re-addressing commit together. */
function retirePeer(p: PeerRow, why: string) {
  let wake: string | null = null;
  db.transaction(() => {
    q.deletePeer.run(p.id);
    if (p.name) {
      q.nameAll.run(p.name, p.id);
      q.readdressToName.run(p.id);
      const successor = q.peerByName.get(p.name) as PeerRow | null; // fast restart: successor already holds it
      if (successor) { q.adoptName.run(successor.id, p.name); wake = p.name; }
    } else {
      q.orphanUnnamed.run(p.id);
      if (p.instance_hash) db.run(`INSERT INTO retired_instances (instance_hash, peer_id, retired_at) VALUES (?, ?, ?)`, [p.instance_hash, p.id, nowIso()]);
    }
  })();
  if (wake) wakeName(wake);
  log(`retired peer ${p.id}${p.name ? ` (${p.name})` : ""}: ${why}`);
}

/** Repair mail stranded on a peer id that no longer exists (e.g. a crash mid-retirement on an older build). */
function reconcileOrphans() {
  db.transaction(() => {
    db.run(`UPDATE messages SET to_id = '', claim_until = NULL, status = CASE WHEN status = 'claimed' THEN 'queued' ELSE status END
      WHERE status IN ('queued','claimed') AND to_id != '' AND to_name IS NOT NULL AND to_id NOT IN (SELECT id FROM peers)`);
    for (const p of q.allPeers.all() as PeerRow[]) if (p.name) q.adoptName.run(p.id, p.name);
  })();
}

/** One-time: bind names already announced in role cards (ROLE-CARD v1 | name=<slug>) by sessions from before the upgrade. */
function backfillCardNames() {
  // Dead pre-upgrade sessions first: give them their card name so retirement re-addresses their mail to the role.
  const taken = new Set((q.allPeers.all() as PeerRow[]).map((p) => p.name).filter(Boolean) as string[]);
  const deadByName = new Map<string, PeerRow[]>();
  for (const p of q.allPeers.all() as PeerRow[]) {
    if (p.name || peerAlive(p) || p.protocol >= 2) continue;   // v2 rows use their persisted, successfully bound name only
    const n = parseCardName(p.summary);
    if (n) deadByName.set(n, [...(deadByName.get(n) ?? []), p]);
  }
  for (const [name, holders] of deadByName) {
    if (holders.length !== 1) continue;
    // Point the exited holder's pending mail at its role, whoever holds the role now (adoption follows).
    db.transaction(() => {
      db.run(`UPDATE messages SET to_name = ?, to_id = '', claim_until = NULL, status = CASE WHEN status = 'claimed' THEN 'queued' ELSE status END
        WHERE to_id = ? AND status IN ('queued','claimed')`, [name, holders[0].id]);
      const holder = q.peerByName.get(name) as PeerRow | null;
      if (holder) q.adoptName.run(holder.id, name);
    })();
  }
  const live = (q.allPeers.all() as PeerRow[]).filter((p) => peerAlive(p) && !p.name && p.protocol < 2);
  const want = new Map<string, PeerRow[]>();
  for (const p of live) { const n = parseCardName(p.summary); if (n) want.set(n, [...(want.get(n) ?? []), p]); }
  for (const [name, holders] of want) {
    if (holders.length !== 1) { log(`name backfill: ${name} claimed by ${holders.length} live sessions; left unbound`); continue; }
    try { bindName(holders[0], name); log(`name backfill: ${holders[0].id} → ${name}`); }
    catch (e: any) { log(`name backfill: ${name}: ${e.message}`); }
  }
}

function cleanStalePeers() {
  for (const p of q.allPeers.all() as PeerRow[]) if (!peerAlive(p)) retirePeer(p, "process gone or heartbeat stale");
  reapExpired();
  const cutoff = new Date(Date.now() - TTL_MS).toISOString();
  for (const row of db.query(`SELECT * FROM outbox WHERE sent_at < ?`).all(cutoff) as any[]) {
    if (delivering.has(row.id)) continue;
    db.transaction(() => {
      deadLetter(row.msg_uid, row.from_id, row.to_name ? `name:${row.to_name}` : row.to_id, row.to_node, row.text, `node ${row.to_node} unreachable for TTL`);
      q.deleteOutbox.run(row.id);
    })();
  }
}

function reapExpired() {
  // A holder that changed role keeps its in-flight claims until it ACKs (shown once) or the lease runs out;
  // then the mail goes back to the role it was addressed to.
  const back = db.query(`SELECT DISTINCT to_name FROM messages WHERE status = 'claimed' AND claim_until < ? AND to_name IS NOT NULL
      AND to_name IS NOT (SELECT name FROM peers WHERE peers.id = messages.to_id)`).all(Date.now()) as { to_name: string }[];
  db.run(`UPDATE messages SET to_id = '', claim_until = NULL, status = 'queued'
    WHERE status = 'claimed' AND claim_until < ? AND to_name IS NOT NULL
      AND to_name IS NOT (SELECT name FROM peers WHERE peers.id = messages.to_id)`, [Date.now()]);
  for (const p of q.allPeers.all() as PeerRow[]) if (p.name) q.adoptName.run(p.id, p.name);
  for (const { to_name } of back) wakeName(to_name);
  // claims that just expired become claimable again: nudge their (still current) holder
  const expiring = db.query(`SELECT DISTINCT p.name AS name FROM messages m JOIN peers p ON p.id = m.to_id
    WHERE m.status = 'claimed' AND m.claim_until < ? AND m.claim_until >= ? AND p.name IS NOT NULL`).all(Date.now(), Date.now() - Math.max(STALE_MS, 30_000)) as { name: string }[];
  for (const { name } of expiring) wakeName(name);
  const cutoff = new Date(Date.now() - TTL_MS).toISOString();
  const rows = db.query(`SELECT * FROM messages WHERE (status = 'queued' OR (status = 'claimed' AND claim_until < ?)) AND sent_at < ?`)
    .all(Date.now(), cutoff) as MsgRow[];
  for (const m of rows) {
    const reason = m.to_id === "" ? `no session held name ${m.to_name} within TTL` :
      (q.peer.get(m.to_id) ? "not acknowledged within TTL" : "recipient session ended and had no stable name");
    db.transaction(() => { deadLetter(m.msg_uid, m.from_id, m.to_id || `name:${m.to_name}`, NODE, m.text, reason); q.markDead.run(reason, m.id); })();
  }
  const stuck = db.query(`SELECT * FROM messages WHERE status IN ('queued','claimed') AND attempts >= ?`).all(MAX_ATTEMPTS) as MsgRow[];
  for (const m of stuck) {
    if (m.status === "claimed" && (m.claim_until ?? 0) > Date.now()) continue; // let the final lease run out
    const reason = `delivered ${m.attempts} times without acknowledgement`;
    db.transaction(() => { deadLetter(m.msg_uid, m.from_id, m.to_id, NODE, m.text, reason); q.markDead.run(reason, m.id); })();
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

function roleSecrets(): Record<string, string> {
  let raw: string;
  try { raw = readFileSync(ROLES_CONFIG, "utf8"); }
  catch (e: any) {
    if (e?.code === "ENOENT") return {};                                        // intentionally absent: no enrolled roles
    throw new HttpError(503, `role enrollment file ${ROLES_CONFIG} can't be read (${e?.code ?? e}); refusing to bind names`);
  }
  let j: any;
  try { j = JSON.parse(raw); } catch { j = undefined; }
  const valid = j && typeof j === "object" && !Array.isArray(j) &&
    Object.entries(j).every(([k, v]) => NAME_RE.test(k) && typeof v === "string" && /^[0-9a-f]{64}$/i.test(v));
  if (!valid) throw new HttpError(503, `role enrollment file ${ROLES_CONFIG} is invalid; refusing to bind names until it is fixed`);
  return j;
}

/** Bind `name` to `peer`. A different LIVE holder wins (409); a dead holder is retired first. An enrolled name
 *  (ROLES_CONFIG) needs its role secret. */
function bindName(peer: PeerRow, name: string, roleSecret?: string) {
  if (!NAME_RE.test(name)) throw new HttpError(400, `invalid name ${name}`);
  const enrolled = roleSecrets()[name];
  if (enrolled && !(roleSecret && safeEq(sha256(String(roleSecret)), String(enrolled).toLowerCase())))
    throw new HttpError(403, `name ${name} is enrolled; binding it needs its role secret`);
  const holder = q.peerByName.get(name) as PeerRow | null;
  if (holder && holder.id !== peer.id) {
    if (peerAlive(holder)) throw new HttpError(409, `name ${name} is held by live peer ${holder.id}`);
    retirePeer(holder, `name ${name} reclaimed by ${peer.id}`);
  }
  db.transaction(() => {
    const now = q.peerByName.get(name) as PeerRow | null;            // re-check inside the write transaction
    if (now && now.id !== peer.id) throw new HttpError(409, `name ${name} is held by peer ${now.id}`);
    const current = (q.peer.get(peer.id) as PeerRow | null)?.name ?? null;
    if (current && current !== name) {
      // Changing role: QUEUED mail for the old role goes back to that role now. CLAIMED mail stays with this session
      // until it ACKs (shown once) or the lease runs out (then reapExpired returns it to the role) — never both.
      db.run(`UPDATE messages SET to_id = '' WHERE to_id = ? AND to_name = ? AND status = 'queued'`, [peer.id, current]);
    }
    q.setName.run(name, peer.id);
    q.adoptName.run(peer.id, name);
  }).immediate();
  if (pendingFor(name) > 0) wakeName(name);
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
const wakeTimers = new Map<string, ReturnType<typeof setTimeout>>();
function pendingFor(name: string): number {
  const holder = q.peerByName.get(name) as PeerRow | null;
  return (db.query(`SELECT COUNT(*) AS n FROM messages WHERE status IN ('queued','claimed') AND (to_name = ? OR to_id = ?)`)
    .get(name, holder?.id ?? "\u0000") as { n: number }).n;
}
function wakeTargets(): Record<string, { kind: string; thread?: string; resume?: boolean; remote?: string }> {
  try {
    const j = JSON.parse(readFileSync(WAKE_CONFIG, "utf8"));
    return j && typeof j === "object" && !Array.isArray(j) ? j : {};
  } catch { return {}; }
}
function wakeName(name: string | null) {
  try { wakeNameInner(name); } catch (e) { log(`wake ${name} skipped: ${String(e)}`); } // never fails a committed send
}
function wakeNameInner(name: string | null) {
  if (!WAKE_ENABLED || !name) return;
  const t = wakeTargets()[name];
  if (!t || typeof t !== "object" || t.kind !== "codex" || typeof t.thread !== "string" || !t.thread) return;
  const since = Date.now() - (lastWake.get(name) ?? 0);
  if (since < WAKE_THROTTLE_MS) {
    // Coalesce: one follow-up at the end of the window, only if mail is still waiting then.
    if (!wakeTimers.has(name)) wakeTimers.set(name, setTimeout(() => {
      wakeTimers.delete(name);
      if (pendingFor(name) > 0) wakeName(name);
    }, WAKE_THROTTLE_MS - since + 50));
    return;
  }
  lastWake.set(name, Date.now());
  const msg = "[claude-peers] You have new peer message(s). Call the claude-peers check_messages tool now, handle them, and reply with send_message.";
  const args = [process.env.CLAUDE_PEERS_CODEX_BIN ?? "codex", "queue", "--thread", t.thread, "--message", msg];
  if (t.resume) args.push("--resume");
  if (t.remote) args.push("--remote", t.remote);
  try {
    const p = Bun.spawn(args, { stdin: "ignore", stdout: "ignore", stderr: "pipe" });
    p.exited.then(async (code) => {
      const err = code === 0 ? "" : (await new Response(p.stderr).text()).trim().split("\n").slice(-2).join(" | ").slice(0, 300);
      if (code !== 0) {
        lastWake.delete(name); // a failed wake must not block the next one…
        if (!wakeTimers.has(name)) wakeTimers.set(name, setTimeout(() => {   // …and is retried once the window passes
          wakeTimers.delete(name);
          if (pendingFor(name) > 0) wakeName(name);
        }, WAKE_THROTTLE_MS));
      }
      log(`wake ${name} via codex queue → exit ${code}${err ? `: ${err}` : ""}`);
    });
  } catch (e) { lastWake.delete(name); log(`wake ${name} failed: ${String(e)}`); }
}

// --- Mesh: siblings, auth, forwarding ---

type Sibling = { node: string; addr: string; lastSeen: string; peers: number; protocol?: number };
const siblings = new Map<string, Sibling>();
// Only explicitly configured siblings ever receive the mesh bearer. Tailscale discovery is report-only:
// a discovered address is listed in /health so an operator can enroll it, but is never sent credentials.
const knownAddrs = new Set<string>(mesh?.siblings ?? []);
const discoveredUnenrolled = new Set<string>();
const siblingHealthy = new Map<string, boolean>();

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
    let code: string | undefined;
    try { const j = (await res.json()) as { error?: string; code?: string }; detail = j?.error ? `: ${j.error}` : ""; code = j?.code; } catch { /* */ }
    const err = new Error(`${path} → HTTP ${res.status}${detail}`) as Error & { status?: number; code?: string };
    err.status = res.status;
    err.code = code;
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
  for (const a of await discoverTailnetAddrs()) if (![...knownAddrs].some((k) => k === a || k.startsWith(`${a}:`))) discoveredUnenrolled.add(a);
  const seen = new Set<string>();
  await Promise.all([...knownAddrs].map(async (addr) => {
    try {
      const hello = await meshFetch<{ node: string; peers: number; protocol?: number }>(addr, "/mesh/hello");
      if (!hello.node || hello.node === mesh.node) return;
      seen.add(hello.node);
      siblings.set(hello.node, { node: hello.node, addr, lastSeen: nowIso(), peers: hello.peers, protocol: hello.protocol ?? 1 });
    } catch { /* keep previous record */ }
  }));
  for (const node of seen) {
    if (siblingHealthy.get(node) !== true) db.run(`UPDATE outbox SET next_attempt_at = 0 WHERE to_node = ?`, [node]); // recovered: retry now
    siblingHealthy.set(node, true);
  }
  for (const node of siblings.keys()) if (!seen.has(node)) siblingHealthy.set(node, false);
  const cutoff = Date.now() - 10 * 60_000;
  for (const [node, s] of siblings) if (!seen.has(node) && Date.parse(s.lastSeen) < cutoff) siblings.delete(node);
}

async function remotePeers(): Promise<any[]> {
  if (!mesh) return [];
  const out: any[] = [];
  await Promise.all([...siblings.values()].map(async (s) => {
    try {
      const peers = await meshFetch<any[]>(s.addr, "/mesh/peers", {});
      for (const p of peers) out.push({ id: `${p.id}@${s.node}`, node: s.node, pid: p.pid, cwd: p.cwd, git_root: p.git_root ?? null,
        tty: p.tty ?? null, name: p.name ?? null, summary: `[${s.node}] ${p.summary ?? ""}`.trim(), registered_at: p.registered_at,
        last_seen: p.last_seen, legacy: p.legacy ?? !("protocol" in p) });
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

/** True only when the far broker says the recipient does not exist (not for an endpoint-level 404). */
function recipientMissing(e: any): boolean {
  if (e?.code === "recipient_not_found") return true;
  return e?.status === 404 && /\bPeer \S+ not found\b/.test(String(e?.message ?? "")); // v1 sibling wording
}

const delivering = new Set<number>(); // outbox row ids with a delivery attempt in progress

/** Deliver one outbox row (at most one attempt in flight per row). Returns the resulting status; never throws. */
async function deliverOutboxRow(row: any): Promise<{ status: string; error?: string }> {
  if (delivering.has(row.id)) return { status: "queued_remote", error: "delivery already in progress" };
  delivering.add(row.id);
  try { return await deliverOutboxRowInner(row); } finally { delivering.delete(row.id); }
}
async function deliverOutboxRowInner(stale: any): Promise<{ status: string; error?: string }> {
  const row = db.query(`SELECT * FROM outbox WHERE id = ?`).get(stale.id) as any;
  if (!row) return { status: statusOf(stale.msg_uid).status === "dead" ? "dead" : "forwarded" }; // another attempt finished it
  if (row.next_attempt_at > Date.now() && row.attempts > 0 && stale.attempts !== row.attempts) return { status: "queued_remote" };
  const target = row.to_name ? `name:${row.to_name}` : row.to_id;
  if (Date.now() - Date.parse(row.sent_at) > TTL_MS) {
    deadLetter(row.msg_uid, row.from_id, target, row.to_node, row.text, `node ${row.to_node} unreachable for TTL`);
    q.deleteOutbox.run(row.id);
    return { status: "dead", error: "unreachable for TTL" };
  }
  if (row.to_node === NODE) {
    // Persisted own-node rows (the pre-upgrade BRAVO bug): deliver locally.
    try {
      const to: Address = row.to_name ? { kind: "name", value: row.to_name, node: null } : { kind: "id", value: row.to_id, node: null };
      const r = db.transaction(() => {
        const out = storeLocal({ from_id: row.from_id, to, text: row.text, sender_key: `outbox:${row.from_id}`, client_msg_id: null, origin: row.msg_uid });
        q.deleteOutbox.run(row.id);
        return out;
      })();
      wakeName(r.to_name);
      return { status: r.waiting_for_name ? "waiting_for_name" : "queued" };
    } catch (e: any) {
      deadLetter(row.msg_uid, row.from_id, target, NODE, row.text, `local recipient not found: ${e.message}`);
      q.deleteOutbox.run(row.id);
      return { status: "dead", error: e.message };
    }
  }
  const payload = { from_id: row.from_id, from_name: row.from_name ?? undefined,
    to_id: row.to_name ? `name:${row.to_name}` : row.to_id, to_name: row.to_name, text: row.text,
    origin: row.msg_uid, sent_at: row.sent_at };
  try {
    if (!siblings.has(row.to_node)) await refreshSiblings();
    const r = await deliverRemote(row.to_node, payload);
    db.transaction(() => { q.forward.run(row.msg_uid, row.to_node, r.msg_uid ?? null, nowIso(), row.from_id); q.deleteOutbox.run(row.id); })();
    return { status: "forwarded" };
  } catch (e: any) {
    const msg = e instanceof Error ? e.message : String(e);
    if (recipientMissing(e) || e?.code === "bad_request") {
      db.transaction(() => { deadLetter(row.msg_uid, row.from_id, target, row.to_node, row.text, `rejected by ${row.to_node}: ${msg}`); q.deleteOutbox.run(row.id); })();
      return { status: "dead", error: msg };
    }
    const delay = Math.min(OUTBOX_MAX_MS, OUTBOX_MIN_MS * 2 ** Math.min(row.attempts, 16));
    q.bumpOutbox.run(msg.slice(0, 200), Date.now() + delay, row.id);
    return { status: "queued_remote", error: msg };
  }
}

let flushing = false;
async function flushOutbox(): Promise<void> {
  if (!mesh || flushing) return;
  flushing = true;
  try {
    for (const row of q.dueOutbox.all(Date.now()) as any[]) await deliverOutboxRow(row);
  } finally { flushing = false; }
}

// --- Core: store a message for a local recipient (idempotent on origin) ---

function storeLocal(a: { from_id: string; to: Address; text: string; sender_key: string; client_msg_id: string | null; origin: string | null }) {
  if (a.origin) {
    const ex = q.msgByOrigin.get(a.origin) as MsgRow | null;
    if (ex) return { msg_uid: ex.msg_uid, duplicate: true, to_id: ex.to_id, to_name: ex.to_name, waiting_for_name: ex.to_id === "" };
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
    toId = p && peerAlive(p) ? p.id : "";
  }
  const uid = `${NODE}:${randomUUID()}`;
  q.insertMsg.run(a.from_id, toId, a.text, nowIso(), uid, toName, a.sender_key, a.client_msg_id, a.origin);
  return { msg_uid: uid, duplicate: false, to_id: toId, to_name: toName, waiting_for_name: toId === "" };
}

// --- Request handlers (local API) ---

/** Move mail left on earlier (retired) registrations of the same process instance to `id`. Call inside a transaction. */
function reclaimRetired(id: string, instanceHash: string) {
  db.run(`UPDATE messages SET to_id = ?, claim_until = NULL, status = CASE WHEN status = 'claimed' THEN 'queued' ELSE status END
    WHERE status IN ('queued','claimed') AND to_id IN (SELECT peer_id FROM retired_instances WHERE instance_hash = ?)`, [id, instanceHash]);
  db.run(`DELETE FROM retired_instances WHERE instance_hash = ?`, [instanceHash]);
}

function handleRegister(body: any) {
  const now = nowIso();
  const proto = Number(body.protocol) >= 2 ? 2 : 1;
  if (REQUIRE_TOKEN && proto < 2) throw new HttpError(426, "protocol 2 client required (upgrade server.ts)");
  const instanceHash = body.instance_id ? sha256(String(body.instance_id)) : null;
  const existing = q.peerByPid.get(body.pid) as PeerRow | null;
  if (existing) {
    // The pid is only a number in the request body. A live protocol-2 registration may be replaced only by the same
    // process instance (instance_id — makes a retried /register after a lost response idempotent) or by someone
    // holding its token; otherwise any local process could evict a session and then claim its name.
    if (existing.protocol >= 2 && peerAlive(existing)) {
      const t = body.token ? String(body.token) : "";
      const sameInstance = !!instanceHash && !!existing.instance_hash && safeEq(instanceHash, existing.instance_hash);
      const hasToken = !!t && !!existing.token_hash && safeEq(sha256(t), existing.token_hash);
      if (!sameInstance && !hasToken)
        throw new HttpError(409, `pid ${body.pid} is already registered as ${existing.id}; re-registering it requires that session's token`);
      if (sameInstance || hasToken) {
        // Idempotent: same peer id, same mailbox; only the token rotates (the client uses the latest response).
        const token = randomBytes(24).toString("hex");
        db.transaction(() => {
          db.run(`UPDATE peers SET token_hash = ?, instance_hash = COALESCE(?, instance_hash), last_seen = ?, protocol = 2 WHERE id = ?`,
            [sha256(token), instanceHash, now, existing.id]);
          if (instanceHash) reclaimRetired(existing.id, instanceHash); // heal an interrupted earlier transfer
        })();
        let name = existing.name, name_error: string | undefined;
        const wanted = body.name ? String(body.name).toLowerCase() : parseCardName(body.summary ?? "");
        if (wanted && wanted !== existing.name) {
          try { bindName(q.peer.get(existing.id) as PeerRow, wanted, body.role_secret); name = wanted; } catch (e: any) { name_error = e.message; }
        }
        return { id: existing.id, token, name, name_error, node: NODE, protocol: PROTOCOL, resumed: true };
      }
    }
    retirePeer(existing, "same process re-registered");
  }
  const id = generateId();
  const token = proto >= 2 ? randomBytes(24).toString("hex") : null;
  db.transaction(() => {
    q.insertPeer.run(id, body.pid, body.cwd ?? "", body.git_root ?? null, body.tty ?? null, body.summary ?? "", now, now,
      null, token ? sha256(token) : null, proto, instanceHash);
    if (instanceHash) reclaimRetired(id, instanceHash);
  })();
  const peer = q.peer.get(id) as PeerRow;
  db.run(`DELETE FROM retired_instances WHERE retired_at < ?`, [new Date(Date.now() - TTL_MS).toISOString()]);
  let name: string | null = null;
  let name_error: string | undefined;
  const wanted = body.name ? String(body.name).toLowerCase() : parseCardName(body.summary ?? "");
  if (wanted) {
    try { bindName(peer, wanted, body.role_secret); name = wanted; } catch (e: any) { name_error = e.message; }
  }
  return { id, token, name, name_error, node: NODE, protocol: PROTOCOL };
}

function handleSetSummary(body: any, req: Request) {
  const p = authPeer(body.id, body.token, req);
  q.setSummary.run(body.summary ?? "", p.id);
  const card = parseCardName(body.summary ?? "");
  let name_error: string | undefined;
  if (card && card !== p.name) { try { bindName(p, card, body.role_secret); } catch (e: any) { name_error = e.message; } }
  return { ok: true, name: (q.peer.get(p.id) as PeerRow).name, name_error };
}

function publicPeer(p: PeerRow) {
  const { token_hash, instance_hash, ...rest } = p;
  return { ...rest, node: NODE, legacy: p.protocol < 2 };
}

async function handleListPeers(body: any) {
  let peers = q.allPeers.all() as PeerRow[];
  if (body.scope === "directory") peers = peers.filter((p) => p.cwd === body.cwd);
  if (body.scope === "repo") peers = peers.filter((p) => (body.git_root ? p.git_root === body.git_root : p.cwd === body.cwd));
  if (body.exclude_id) peers = peers.filter((p) => p.id !== body.exclude_id);
  const live: any[] = [];
  for (const p of peers) {
    if (!peerAlive(p)) { retirePeer(p, "process gone or heartbeat stale (list)"); continue; }
    live.push(publicPeer(p));
  }
  if ((body.scope ?? "machine") === "machine" && mesh) return live.concat(await remotePeers());
  return live;
}

async function handleSendMessage(body: any, req: Request) {
  if (!body?.from_id || !body?.to_id || typeof body.text !== "string") throw new HttpError(400, "from_id, to_id and text are required");
  const sender = authPeer(body.from_id, body.token, req);
  const to = parseAddress(String(body.to_id));
  // Stable across role changes and re-registration of the same process (instance_id); peer id for legacy clients.
  const senderKey = sender.instance_hash ? `inst:${sender.instance_hash}` : sender.id;
  const cmid = body.client_msg_id ? String(body.client_msg_id).slice(0, 128) : (sender.instance_hash ? `auto:${randomUUID()}` : null);
  if (cmid) {
    const prior = q.dedupeGet.get(senderKey, cmid) as { msg_uid: string } | null;
    if (prior) {
      const st = statusOf(prior.msg_uid);
      if (st.status === "dead") return { ok: false, msg_uid: prior.msg_uid, duplicate: true, error: `already failed: ${st.detail ?? "dead"}` };
      return { ok: true, msg_uid: prior.msg_uid, msg_id: prior.msg_uid, duplicate: true, status: st.status };
    }
  }
  if (to.node) {
    if (!mesh) return { ok: false, error: `Peer ${body.to_id} is on another node and this broker is not meshed` };
    const uid = `${NODE}:${randomUUID()}`;
    const fromQ = `${sender.id}@${NODE}`; // v1 siblings can only reply to an id; v2 siblings also get from_name
    // Reserve the client id and persist the outbox row in one transaction, synchronously, before any network
    // I/O: a concurrent retry sees the reservation; a crash after the remote insert is retried with the SAME
    // origin, which the far broker de-duplicates (a v1 sibling ignores origin: at-least-once there).
    db.transaction(() => {
      q.insertOutbox.run(to.node, to.kind === "id" ? to.value : "", fromQ, body.text, nowIso(), uid, to.kind === "name" ? to.value : null, sender.name);
      if (cmid) q.dedupePut.run(senderKey, cmid, uid, nowIso());
    })();
    const row = q.outboxByUid.get(uid) as any;
    const r = await deliverOutboxRow(row);
    if (r.status === "dead") return { ok: false, msg_uid: uid, error: `Peer ${body.to_id} not found on node ${to.node}: ${r.error}` };
    if (r.status === "forwarded") return { ok: true, msg_uid: uid, msg_id: uid, status: "forwarded" };
    return { ok: true, queued: true, msg_uid: uid, msg_id: uid, status: "queued_remote", detail: r.error };
  }
  const r = db.transaction(() => {
    const out = storeLocal({ from_id: sender.id, to, text: body.text, sender_key: senderKey, client_msg_id: cmid, origin: null });
    if (cmid) q.dedupePut.run(senderKey, cmid, out.msg_uid, nowIso());
    return out;
  })();
  wakeName(r.to_name);
  return { ok: true, msg_uid: r.msg_uid, msg_id: r.msg_uid, status: r.waiting_for_name ? "waiting_for_name" : "queued" };
}

function handlePoll(body: any, req: Request) {
  const p = authPeer(body.id, body.token, req);
  q.touch.run(nowIso(), p.id);
  if (p.name) q.adoptName.run(p.id, p.name);
  const rows = q.inbox.all(p.id, MAX_ATTEMPTS, new Date(Date.now() - TTL_MS).toISOString(), Date.now(), p.name) as MsgRow[];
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
    if (p.protocol >= 2 && typeof mid !== "string") continue; // numeric row ids can be reused after a DB reset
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

function mayView(caller: PeerRow, uid: string): boolean {
  if (caller.instance_hash && db.query(`SELECT 1 FROM sender_dedupe WHERE sender_key = ? AND msg_uid = ?`).get(`inst:${caller.instance_hash}`, uid)) return true;
  const mine = new Set([caller.id, `${caller.id}@${NODE}`, ...(caller.instance_hash ? [`inst:${caller.instance_hash}`] : []),
    ...(caller.name ? [`name:${caller.name}`, `name:${caller.name}@${NODE}`] : [])]);
  const m = q.msgByUid.get(uid) as any;
  if (m) return mine.has(m.from_id) || mine.has(m.sender_key) || m.to_id === caller.id || (!!caller.name && m.to_name === caller.name);
  const rows = [q.outboxByUid.get(uid), q.forwardedByUid.get(uid), q.deadByUid.get(uid)] as any[];
  return rows.some((r) => r && (mine.has(r.from_id) || r.to_id === caller.id));
}

async function handleStatus(body: any, req: Request) {
  const caller = authPeer(body.id, body.token, req);
  if (caller.protocol < 2) throw new HttpError(403, "message status requires a protocol-2 session");
  const uids = ((body.msg_ids ?? []) as string[]).slice(0, 200).map(String);
  const out = await Promise.all(uids.map(async (uid) => {
    if (!mayView(caller, uid)) return { msg_uid: uid, status: "unknown" };
    let s = statusOf(uid);
    if (s.status === "forwarded" && s.node && mesh) {
      const sib = siblings.get(s.node);
      if (sib) {
        try {   // parallel, each bounded: one slow sibling can't stall the whole call
          const r = await meshFetch<{ statuses: any[] }>(sib.addr, "/mesh/status", { origins: [uid] }, 1500);
          if (r.statuses?.[0] && r.statuses[0].status !== "unknown") s = { ...r.statuses[0], msg_uid: uid, node: s.node };
        } catch { /* report forwarded */ }
      }
    }
    return s;
  }));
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
  const live = () => (q.allPeers.all() as PeerRow[]).filter(peerAlive);
  switch (path) {
    case "/mesh/hello":
      return Response.json({ node: mesh.node, protocol: PROTOCOL, peers: live().length });
    case "/mesh/peers":
      return Response.json(live().map(publicPeer));
    case "/mesh/deliver": {
      const b = (await req.json()) as any;
      if (!b?.from_id || (!b?.to_id && !b?.to_name) || typeof b.text !== "string") return Response.json({ ok: false, error: "bad request", code: "bad_request" }, { status: 400 });
      const rawTo = String(b.to_id ?? "");
      const to: Address = b.to_name ? { kind: "name", value: String(b.to_name), node: null }
        : rawTo.startsWith("name:") ? { kind: "name", value: rawTo.slice(5), node: null }   // forwarded by a v1 sibling
        : { kind: "id", value: rawTo, node: null };
      // Prefer the sender's role as the reply address when a v2 sibling tells us it (survives the sender restarting).
      const originNode = String(b.from_id).includes("@") ? String(b.from_id).slice(String(b.from_id).lastIndexOf("@") + 1) : "";
      if (b.from_name && originNode && NAME_RE.test(String(b.from_name))) b.from_id = `name:${b.from_name}@${originNode}`;
      try {
        const r = db.transaction(() => storeLocal({ from_id: String(b.from_id), to, text: b.text, sender_key: `mesh:${b.from_id}`, client_msg_id: null, origin: b.origin ?? null }))();
        if (!r.duplicate) wakeName(r.to_name);
        return Response.json({ ok: true, msg_uid: r.msg_uid, duplicate: r.duplicate });
      } catch (e: any) {
        const status = e instanceof HttpError ? e.status : 500;
        return Response.json({ ok: false, error: e.message, code: status === 404 ? "recipient_not_found" : status === 400 ? "bad_request" : undefined }, { status });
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
      siblings: [...siblings.values()].map((s) => ({ node: s.node, addr: s.addr, peers: s.peers, lastSeen: s.lastSeen, healthy: siblingHealthy.get(s.node) ?? null })),
      discovered_unenrolled: [...discoveredUnenrolled],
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
      case "/message-status": return Response.json(await handleStatus(body, req));
      case "/unregister": return Response.json(handleUnregister(body, req));
      default: return Response.json({ error: "not found" }, { status: 404 });
    }
  } catch (e: any) {
    const status = e instanceof HttpError ? e.status : 500;
    return Response.json({ ok: false, error: e?.message ?? String(e) }, { status });
  }
}

reconcileOrphans();
backfillCardNames();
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
