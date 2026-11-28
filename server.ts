#!/usr/bin/env bun
/**
 * claude-peers MCP server — PROTOCOL 2 client (reliability candidate, rc2).
 *
 * One per Claude Code / Codex session (stdio MCP). Talks to the local broker.
 *
 * Delivery contract (at-least-once to the session boundary):
 *   - Channel-capable clients: a background loop claims mail and pushes it; it is ACKed (by msg_uid) only after the
 *     notification was written to the MCP transport.
 *   - Clients without channel push: NO background claiming. Mail is claimed only when the agent calls
 *     check_messages, and ACKed only after the tool RESULT has been written to the MCP transport (never on
 *     cancellation or a failed write: then the lease expires and the mail comes back).
 *   - If the session dies between hand-over and ACK, the lease expires and the role's next session gets it again
 *     (same msg_uid, marked as a redelivery). Within one process, a msg_uid is handed over at most once.
 *   - Registration is idempotent (instance_id); the active identity is replaced only after a successful response,
 *     and recovery retries with backoff.
 */

import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { ListToolsRequestSchema, CallToolRequestSchema } from "@modelcontextprotocol/sdk/types.js";
import { randomUUID } from "node:crypto";
import { generateSummary, getGitBranch, getRecentFiles } from "./shared/summarize.ts";

const BROKER_PORT = parseInt(process.env.CLAUDE_PEERS_PORT ?? "7899", 10);
const BROKER_HOST = process.env.CLAUDE_PEERS_BROKER_HOST ?? "127.0.0.1";
const BROKER_URL = `http://${BROKER_HOST}:${BROKER_PORT}`;
const POLL_INTERVAL_MS = parseInt(process.env.CLAUDE_PEERS_POLL_MS ?? "1000", 10);
const HEARTBEAT_INTERVAL_MS = 15_000;
const BROKER_SCRIPT = new URL("./broker.ts", import.meta.url).pathname;
const SEEN_MAX = 5000;
const INSTANCE_ID = randomUUID(); // stable for this process: makes a retried /register idempotent
const ROLE_SECRET = process.env.CLAUDE_PEERS_ROLE_SECRET || undefined; // only for names enrolled in ~/.claude-peers-roles.json

type InMsg = { id: number; msg_uid?: string; from_id: string; to_name?: string | null; text: string; sent_at: string; attempt?: number };
const keyOf = (m: InMsg) => m.msg_uid ?? `v1:${m.id}`; // v1 brokers send no msg_uid

let myId: string | null = null;
let myToken: string | null = null;
let myName: string | null = (process.env.CLAUDE_PEERS_NAME ?? "").toLowerCase() || null;
let myCwd = process.cwd();
let myGitRoot: string | null = null;
let myTty: string | null = null;
let mySummary = "";
const seen = new Map<string, boolean>(); // msg key → ACK confirmed? (handed to the agent by THIS process: never twice)
const inFlight = new Set<string>();  // currently being handed over by one path (push or check_messages)

function log(msg: string) { console.error(`[claude-peers] ${msg}`); }
class BrokerError extends Error { constructor(public status: number, msg: string) { super(msg); } }

async function rawFetch<T>(path: string, body: Record<string, unknown>, token: string | null): Promise<T> {
  const res = await fetch(`${BROKER_URL}${path}`, {
    method: "POST",
    headers: { "Content-Type": "application/json", ...(token ? { Authorization: `Bearer ${token}` } : {}) },
    body: JSON.stringify(token ? { ...body, token } : body),
    signal: AbortSignal.timeout(10_000),
  });
  const text = await res.text();
  let json: any = {};
  try { json = text ? JSON.parse(text) : {}; } catch { json = { error: text }; }
  if (!res.ok) throw new BrokerError(res.status, `Broker error (${path}): ${res.status} ${json?.error ?? text}`);
  return json as T;
}

/** Authenticated call as this session. Network errors retry (callers pass idempotent bodies); if the broker no longer
 *  knows this session, re-register once and retry with the new identity. */
async function brokerFetch<T>(path: string, body: Record<string, unknown>, opts: { auth?: boolean; retries?: number } = {}): Promise<T> {
  const auth = opts.auth !== false;
  let reRegistered = false;
  let lastErr: unknown;
  for (let attempt = 0; attempt <= (opts.retries ?? 0) + (reRegistered ? 1 : 0); attempt++) {
    const b: Record<string, unknown> = { ...body };
    if (auth) { if ("id" in b) b.id = myId; if ("from_id" in b) b.from_id = myId; }
    try {
      return await rawFetch<T>(path, b, auth ? myToken : null);
    } catch (e) {
      lastErr = e;
      if (e instanceof BrokerError) {
        const aboutMe = !!myId && (e.message.includes(`Peer ${myId} not found`) || e.message.includes(`peer token required for ${myId}`));
        if (auth && aboutMe && !reRegistered) { await reRegister(`broker answered ${e.status} on ${path}`); reRegistered = true; continue; }
        throw e;
      }
      await new Promise((r) => setTimeout(r, 300 * (attempt + 1)));
    }
  }
  throw lastErr;
}

async function isBrokerAlive(): Promise<boolean> {
  try { return (await fetch(`${BROKER_URL}/health`, { signal: AbortSignal.timeout(2000) })).ok; } catch { return false; }
}
async function ensureBroker(): Promise<void> {
  if (await isBrokerAlive()) return;
  log("Starting broker daemon...");
  const proc = Bun.spawn([process.execPath, BROKER_SCRIPT], { stdio: ["ignore", "ignore", "inherit"] });
  proc.unref();
  for (let i = 0; i < 30; i++) { await new Promise((r) => setTimeout(r, 200)); if (await isBrokerAlive()) return; }
  throw new Error("Failed to start broker daemon after 6 seconds");
}
async function getGitRoot(cwd: string): Promise<string | null> {
  try {
    const proc = Bun.spawn(["git", "rev-parse", "--show-toplevel"], { cwd, stdout: "pipe", stderr: "ignore" });
    const text = await new Response(proc.stdout).text();
    return (await proc.exited) === 0 ? text.trim() : null;
  } catch { return null; }
}
function getTty(): string | null {
  try {
    const tty = new TextDecoder().decode(Bun.spawnSync(["ps", "-o", "tty=", "-p", String(process.ppid)]).stdout).trim();
    return tty && tty !== "?" && tty !== "??" ? tty : null;
  } catch { return null; }
}

/** Register; replaces the active identity only on success. Retries are idempotent via INSTANCE_ID. */
async function register(): Promise<void> {
  let lastErr: unknown;
  for (let attempt = 0; attempt < 5; attempt++) {
    try {
      const reg = await rawFetch<{ id: string; token: string | null; name: string | null; name_error?: string }>("/register", {
        pid: process.pid, cwd: myCwd, git_root: myGitRoot, tty: myTty, summary: mySummary, protocol: 2,
        name: myName ?? undefined, instance_id: INSTANCE_ID, role_secret: ROLE_SECRET, ...(myToken ? { token: myToken } : {}),
      }, null);
      myId = reg.id; myToken = reg.token;
      if (reg.name) myName = reg.name;
      if (reg.name_error) log(`name not bound: ${reg.name_error}`);
      if (!reg.token) log("WARNING: broker is protocol 1 — running without tokens/acks (old broker)");
      log(`Registered as peer ${myId}${myName ? ` (name ${myName})` : ""}`);
      return;
    } catch (e) {
      lastErr = e;
      await new Promise((r) => setTimeout(r, 500 * 2 ** attempt));
    }
  }
  throw lastErr;
}
let registering: Promise<void> | null = null;
async function reRegister(why: string) {
  if (!registering) {
    log(`re-registering: ${why}`);
    registering = register().catch((e) => {
      log(`re-registration failed, retrying in 30 s: ${String(e)}`);
      setTimeout(() => void reRegister("retry after failure"), 30_000);
    }).finally(() => { registering = null; });
  }
  await registering;
}

// Claude Code does not advertise channel support in its MCP capabilities, and only renders channel notifications when the
// session was launched with the channel enabled (`--dangerously-load-development-channels server:claude-peers`). So push
// is opt-in: CLAUDE_PEERS_CHANNEL=1 in that session's MCP env (or a client that advertises it). Otherwise mail is claimed
// only by check_messages — the path the fleet uses today.
const CHANNEL_OPT_IN = process.env.CLAUDE_PEERS_CHANNEL === "1";
function clientHasChannel(): boolean {
  if (CHANNEL_OPT_IN) return true;
  const caps = (mcp as unknown as { getClientCapabilities?: () => Record<string, unknown> | undefined }).getClientCapabilities?.();
  return "claude/channel" in ((caps?.experimental ?? {}) as Record<string, unknown>);
}

async function ack(msgs: InMsg[]) {
  const uids = msgs.map((m) => m.msg_uid).filter((u): u is string => !!u);
  if (!uids.length || !myToken) { for (const m of msgs) if (seen.has(keyOf(m))) seen.set(keyOf(m), true); return; } // v1: delivered at poll
  try {
    const r = await brokerFetch<{ acked?: number }>("/ack", { id: myId, msg_ids: uids }, { retries: 2 });
    if ((r.acked ?? 0) >= uids.length) for (const m of msgs) if (seen.has(keyOf(m))) seen.set(keyOf(m), true);
  } catch (e) { log(`ack failed (lease will expire; redelivery is suppressed in this process): ${String(e)}`); }
}
function evictSeen() {
  if (seen.size <= SEEN_MAX) return;
  for (const [k, confirmed] of seen) { if (seen.size <= SEEN_MAX) break; if (confirmed) seen.delete(k); } // never evict unconfirmed
}

/** Take ownership of messages for hand-over: skips ones already shown or being shown by the other path. */
function takeOwnership(msgs: InMsg[]): { mine: InMsg[]; dupes: InMsg[] } {
  const mine: InMsg[] = [], dupes: InMsg[] = [];
  for (const m of msgs) {
    const k = keyOf(m);
    if (seen.has(k)) dupes.push(m);
    else if (!inFlight.has(k)) { inFlight.add(k); mine.push(m); }
  }
  return { mine, dupes };
}
function markShown(msgs: InMsg[]) {
  for (const m of msgs) { const k = keyOf(m); inFlight.delete(k); if (!seen.has(k)) seen.set(k, false); }
  evictSeen();
}
function release(msgs: InMsg[]) { for (const m of msgs) inFlight.delete(keyOf(m)); }

// --- ACK after the response write ---

const pendingResponse = new Map<string | number, { batch: InMsg[]; aborted: boolean; writing: boolean }>();
function writeLine(json: string): Promise<void> {
  return new Promise((resolve, reject) => {
    try { process.stdout.write(json + "\n", (err) => (err ? reject(err) : resolve())); } catch (e) { reject(e); }
  });
}
class AckingTransport extends StdioServerTransport {
  async send(message: any, options?: any): Promise<void> {
    const entry = message && "id" in message ? pendingResponse.get(message.id) : undefined;
    if (entry) entry.writing = true;
    const isPush = message?.method === "notifications/claude/channel";
    try {
      // Per-write callback for anything whose delivery we ACK: the bytes reached stdout (or the write failed).
      if (entry || isPush) await writeLine(JSON.stringify(message));
      else await super.send(message, options);
    } catch (e) {
      if (entry) { pendingResponse.delete(message.id); release(entry.batch); }
      throw e;
    }
    if (!entry) return;
    pendingResponse.delete(message.id);
    if ("error" in message || entry.aborted) { release(entry.batch); return; } // cancelled meanwhile: lease brings it back
    markShown(entry.batch);
    void ack(entry.batch);
  }
}
// A cancelled request never gets a response written: drop its batch so the lease can bring it back.
setInterval(() => {
  if (pendingResponse.size > 100) for (const [k, e] of pendingResponse) { release(e.batch); pendingResponse.delete(k); }
}, 60_000);

// --- MCP ---

const mcp = new Server(
  { name: "claude-peers", version: "2.0.0-rc6" },
  {
    capabilities: { experimental: { "claude/channel": {} }, tools: {} },
    instructions: `You are connected to the claude-peers network (Claude Code and Codex sessions on this and other fleet machines).

When you receive a <channel source="claude-peers" ...> message, RESPOND IMMEDIATELY: pause, reply with send_message to its from_id, then resume.

Addressing: a peer id ("abcd1234"), a peer on another machine ("abcd1234@bravo"), or a stable role name ("name:mira-sprint-coordinator", optionally "@node"). Prefer names: mail to a name waits for that role's next session if the current one restarts.

Delivery is tracked: send_message returns a msg_uid; message_status shows SENT → DELIVERED → ACKNOWLEDGED → COMPLETED (or DEAD with a reason). When you finish the work a message asked for, call complete_message with its msg_uid. A message marked "redelivery" may already have been shown to a previous session of your role — check before redoing work.

Tools: list_peers, send_message, set_summary, check_messages, message_status, complete_message.
Put your role card in set_summary, including "name=<slug>", so others can address you by name.`,
  },
);

const TOOLS = [
  { name: "list_peers", description: "List reachable Claude Code / Codex sessions (this machine or the whole mesh). Shows id, node, name, cwd, summary.",
    inputSchema: { type: "object" as const, properties: { scope: { type: "string" as const, enum: ["machine", "directory", "repo"] } }, required: ["scope"] } },
  { name: "send_message", description: "Send a message to a peer by id, id@node, or name:<role>[@node]. Returns a msg_uid you can track with message_status.",
    inputSchema: { type: "object" as const, properties: { to_id: { type: "string" as const, description: "peer id, id@node, or name:<role>[@node]" },
      message: { type: "string" as const } }, required: ["to_id", "message"] } },
  { name: "set_summary", description: "Set your status/role card (visible to peers). Include name=<slug> to claim a stable name.",
    inputSchema: { type: "object" as const, properties: { summary: { type: "string" as const } }, required: ["summary"] } },
  { name: "check_messages", description: "Fetch new messages (pushed automatically when your client supports it). Each shows its msg_uid.",
    inputSchema: { type: "object" as const, properties: {} } },
  { name: "message_status", description: "Delivery state of messages you sent or received: sent, delivered, acknowledged, completed, queued_remote, forwarded, dead (+reason).",
    inputSchema: { type: "object" as const, properties: { msg_uids: { type: "array" as const, items: { type: "string" as const } } }, required: ["msg_uids"] } },
  { name: "complete_message", description: "Mark a message you received as COMPLETED (the work it asked for is done). The sender can see this via message_status.",
    inputSchema: { type: "object" as const, properties: { msg_uid: { type: "string" as const }, note: { type: "string" as const } }, required: ["msg_uid"] } },
];

const text = (t: string, isError = false) => ({ content: [{ type: "text" as const, text: t }], ...(isError ? { isError: true } : {}) });
const fmt = (m: InMsg) => `From ${m.from_id} (${m.sent_at}) [msg_uid ${keyOf(m)}]${m.attempt && m.attempt > 1 ? ` (redelivery #${m.attempt} — may already have been shown to an earlier session of this role)` : ""}:\n${m.text}`;

mcp.setRequestHandler(ListToolsRequestSchema, async () => ({ tools: TOOLS }));

mcp.setRequestHandler(CallToolRequestSchema, async (req, extra) => {
  const { name, arguments: args } = req.params as { name: string; arguments: any };
  if (!myId && name !== "list_peers") return text("Not registered with broker yet", true);
  try {
    switch (name) {
      case "list_peers": {
        const peers = await brokerFetch<any[]>("/list-peers", { scope: args?.scope ?? "machine", cwd: myCwd, git_root: myGitRoot, exclude_id: myId }, { auth: false });
        if (!peers.length) return text(`No other sessions found (scope: ${args?.scope}).`);
        return text(`Found ${peers.length} peer(s):\n\n` + peers.map((p) => [`ID: ${p.id}`, p.name ? `Name: name:${p.name}${p.node ? `@${p.node}` : ""}` : null,
          `Node: ${p.node ?? "?"}`, `CWD: ${p.cwd}`, p.summary ? `Summary: ${p.summary}` : null, `Last seen: ${p.last_seen}`, p.legacy ? "Client: legacy (v1)" : null]
          .filter(Boolean).join("\n  ")).join("\n\n"));
      }
      case "send_message": {
        // one client_msg_id per tool call: every retry below reuses it, so the broker sends it at most once
        const r = await brokerFetch<any>("/send-message", { from_id: myId, to_id: args.to_id, text: args.message, client_msg_id: randomUUID() }, { retries: 3 });
        if (!r.ok) return text(`Failed to send: ${r.error}`, true);
        const how: Record<string, string> = {
          queued: "stored in the recipient's mailbox",
          waiting_for_name: "stored; no live session holds that name right now — it will be delivered to the next one",
          queued_remote: "queued — that machine is not reachable right now; the broker retries with backoff",
          forwarded: "forwarded to the recipient's machine" };
        return text(`Sent to ${args.to_id}: ${how[r.status] ?? r.status ?? "ok"}. msg_uid ${r.msg_uid}${r.duplicate ? " (duplicate send suppressed)" : ""}`);
      }
      case "set_summary": {
        mySummary = String(args.summary ?? "");
        const r = await brokerFetch<any>("/set-summary", { id: myId, summary: mySummary, role_secret: ROLE_SECRET });
        if (r.name) myName = r.name;
        return text(`Summary updated.${r.name ? ` Stable name: name:${r.name}` : ""}${r.name_error ? ` (name not claimed: ${r.name_error})` : ""}`);
      }
      case "check_messages": {
        if (extra?.signal?.aborted) return text("cancelled", true);       // don't claim for a cancelled request
        const polled = await brokerFetch<{ messages: InMsg[] }>("/poll-messages", { id: myId });
        if (extra?.signal?.aborted) return text("cancelled", true);       // claimed but not ours: the lease returns it
        const { mine, dupes } = takeOwnership(polled.messages);
        extra?.signal?.addEventListener?.("abort", () => {
          const e = extra.requestId !== undefined ? pendingResponse.get(extra.requestId) : undefined;
          if (e && e.batch === mine && e.writing) e.aborted = true;   // mid-write: the write path releases instead of ACKing
          else if (e && e.batch === mine) { pendingResponse.delete(extra.requestId!); release(mine); } // the SDK won't write it
          else if (!e) release(mine);
        }, { once: true });
        if (dupes.length) void ack(dupes); // already shown in this process: confirm, never show twice
        if (!mine.length) return text("No new messages.");
        // Hand-over completes when the transport has written THIS response (see AckingTransport). Until then the batch
        // stays in flight; on cancellation or a failed write it is released and the lease brings it back.
        if (extra?.signal?.aborted) { release(mine); return text("cancelled", true); }
        if (extra?.requestId !== undefined) pendingResponse.set(extra.requestId, { batch: mine, aborted: false, writing: false });
        else { markShown(mine); void ack(mine); }
        return text(`${mine.length} new message(s):\n\n${mine.map(fmt).join("\n\n---\n\n")}`);
      }
      case "message_status": {
        const r = await brokerFetch<{ statuses: any[] }>("/message-status", { id: myId, msg_ids: args.msg_uids ?? [] });
        return text(r.statuses.map((s) => `${s.msg_uid}: ${String(s.status).toUpperCase()}${s.node ? ` @${s.node}` : ""}${s.detail ? ` — ${s.detail}` : ""}${s.at ? ` (${s.at})` : ""}`).join("\n"));
      }
      case "complete_message": {
        const r = await brokerFetch<any>("/complete", { id: myId, msg_id: args.msg_uid, note: args.note });
        return text(r.ok ? `Marked ${args.msg_uid} COMPLETED.` : `Could not complete ${args.msg_uid}: ${r.error}`, !r.ok);
      }
      default:
        throw new Error(`Unknown tool: ${name}`);
    }
  } catch (e) {
    return text(`Error (${name}): ${e instanceof Error ? e.message : String(e)}`, true);
  }
});

// --- Background push (channel-capable clients only): claim → push → ack ---

let polling = false;
async function pollAndPush() {
  if (!myId || polling || !clientHasChannel()) return; // channel-less: claim only in check_messages
  polling = true;
  try {
    const r = await brokerFetch<{ messages: InMsg[] }>("/poll-messages", { id: myId });
    if (!r.messages.length) return;
    const { mine, dupes } = takeOwnership(r.messages);
    if (dupes.length) await ack(dupes);
    let fromSummaries = new Map<string, string>();
    try {
      const peers = await brokerFetch<any[]>("/list-peers", { scope: "machine", cwd: myCwd, git_root: myGitRoot }, { auth: false });
      fromSummaries = new Map(peers.map((p) => [p.id, p.summary ?? ""]));
    } catch { /* non-critical */ }
    for (const m of mine) {
      try {
        await mcp.notification({ method: "notifications/claude/channel",
          params: { content: m.text, meta: { from_id: m.from_id, from_summary: fromSummaries.get(m.from_id) ?? "", sent_at: m.sent_at,
            msg_uid: keyOf(m), attempt: String(m.attempt ?? 1) } } });   // channel meta values must be strings
        markShown([m]);
        await ack([m]); // written to the transport: hand-over done
        log(`Pushed ${keyOf(m)} from ${m.from_id}`);
      } catch (e) {
        release([m]); // not handed over: the lease expires and it comes back
        log(`push failed for ${keyOf(m)}: ${String(e)}`);
      }
    }
  } catch (e) {
    log(`Poll error: ${e instanceof Error ? e.message : String(e)}`);
  } finally { polling = false; }
}

async function main() {
  await ensureBroker();
  myCwd = process.cwd();
  myGitRoot = await getGitRoot(myCwd);
  myTty = getTty();
  const summaryPromise = (async () => {
    try {
      const s = await generateSummary({ cwd: myCwd, git_root: myGitRoot, git_branch: await getGitBranch(myCwd), recent_files: await getRecentFiles(myCwd) });
      if (s) mySummary = s;
    } catch { /* optional */ }
  })();
  await Promise.race([summaryPromise, new Promise((r) => setTimeout(r, 3000))]);
  await register();
  if (!mySummary) summaryPromise.then(async () => { if (mySummary && myId) { try { await brokerFetch("/set-summary", { id: myId, summary: mySummary }); } catch { /* */ } } });

  await mcp.connect(new AckingTransport());
  const pollTimer = setInterval(pollAndPush, POLL_INTERVAL_MS);
  const hb = setInterval(async () => { if (myId) { try { await brokerFetch("/heartbeat", { id: myId }); } catch { /* */ } } }, HEARTBEAT_INTERVAL_MS);

  const cleanup = async () => {
    clearInterval(pollTimer); clearInterval(hb);
    // Unregister keeps our mail: a named session's mail waits for its successor.
    if (myId) { try { await brokerFetch("/unregister", { id: myId }); } catch { /* best effort */ } }
    process.exit(0);
  };
  process.on("SIGINT", cleanup);
  process.on("SIGTERM", cleanup);
  // Exit when the parent (Claude Code / Codex) goes away — avoids orphan servers holding claims.
  setInterval(() => { try { process.kill(process.ppid, 0); } catch { void cleanup(); } }, 10_000);
}

main().catch((e) => { log(`Fatal: ${e instanceof Error ? e.message : String(e)}`); process.exit(1); });
