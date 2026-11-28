#!/usr/bin/env bun
/**
 * claude-peers MCP server — PROTOCOL 2 client (reliability candidate).
 *
 * One per Claude Code / Codex session (stdio MCP). Talks to the local broker.
 * Changes vs the v1 fleet server:
 *   - registers as protocol 2 and keeps a per-session token (mailbox reads, acks and sends need it);
 *   - binds a stable NAME (env CLAUDE_PEERS_NAME, or the role card `name=<slug>` in set_summary) so
 *     mail addressed to `name:<slug>` survives this session restarting;
 *   - at-least-once inbound: poll claims, the server ACKs only after the message has been handed to the
 *     agent (channel push to a channel-capable client, or check_messages); duplicates are suppressed by
 *     msg_uid; sends carry a client_msg_id and are retried idempotently on network errors;
 *   - tools: message_status (SENT/DELIVERED/ACKNOWLEDGED/COMPLETED/DEAD) and complete_message;
 *   - re-registers (same name) if the broker forgot this session (e.g. its DB was reset).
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

type InMsg = { id: number; msg_uid: string; from_id: string; to_name?: string | null; text: string; sent_at: string; attempt?: number };

let myId: string | null = null;
let myToken: string | null = null;
let myName: string | null = (process.env.CLAUDE_PEERS_NAME ?? "").toLowerCase() || null;
let myCwd = process.cwd();
let myGitRoot: string | null = null;
let myTty: string | null = null;
let mySummary = "";
const seen = new Set<string>();     // msg_uids already handed to the agent (duplicate suppression)
const buffered: InMsg[] = [];        // claimed but not yet handed over (client without channel push)

function log(msg: string) { console.error(`[claude-peers] ${msg}`); }

class BrokerError extends Error { constructor(public status: number, msg: string) { super(msg); } }

async function brokerFetch<T>(path: string, body: Record<string, unknown>, opts: { auth?: boolean; retries?: number } = {}): Promise<T> {
  const auth = opts.auth !== false;
  const retries = opts.retries ?? 0;
  let reRegistered = false;
  let lastErr: unknown;
  for (let attempt = 0; attempt <= retries + (reRegistered ? 1 : 0); attempt++) {
    // Rebuild every attempt: after a re-registration our id and token are new.
    const b: Record<string, unknown> = { ...body };
    if (auth && reRegistered) { if ("id" in b) b.id = myId; if ("from_id" in b) b.from_id = myId; }
    if (auth && myId) b.token = myToken ?? undefined;
    try {
      const res = await fetch(`${BROKER_URL}${path}`, {
        method: "POST",
        headers: { "Content-Type": "application/json", ...(auth && myToken ? { Authorization: `Bearer ${myToken}` } : {}) },
        body: JSON.stringify(b),
        signal: AbortSignal.timeout(10_000),
      });
      const text = await res.text();
      let json: any = {};
      try { json = text ? JSON.parse(text) : {}; } catch { json = { error: text }; }
      if (!res.ok) throw new BrokerError(res.status, `Broker error (${path}): ${res.status} ${json?.error ?? text}`);
      return json as T;
    } catch (e) {
      lastErr = e;
      if (e instanceof BrokerError) {
        const aboutMe = !!myId && (e.message.includes(`Peer ${myId} not found`) || e.message.includes(`peer token required for ${myId}`));
        if ((e.status === 403 || e.status === 404) && aboutMe && path !== "/register" && auth && !reRegistered) {
          await reRegister(`broker answered ${e.status} on ${path}`);
          reRegistered = true;
          continue;
        }
        throw e;
      }
      await new Promise((r) => setTimeout(r, 300 * (attempt + 1))); // network error: idempotent retry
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
  for (let i = 0; i < 30; i++) {
    await new Promise((r) => setTimeout(r, 200));
    if (await isBrokerAlive()) return;
  }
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
    const proc = Bun.spawnSync(["ps", "-o", "tty=", "-p", String(process.ppid)]);
    const tty = new TextDecoder().decode(proc.stdout).trim();
    return tty && tty !== "?" && tty !== "??" ? tty : null;
  } catch { return null; }
}

let registering: Promise<void> | null = null;
async function register(priorToken: string | null = null): Promise<void> {
  const reg = await brokerFetch<{ id: string; token: string | null; name: string | null; name_error?: string; protocol?: number }>(
    "/register", { pid: process.pid, cwd: myCwd, git_root: myGitRoot, tty: myTty, summary: mySummary, protocol: 2, name: myName ?? undefined,
      token: priorToken ?? undefined },
    { auth: false, retries: 3 });
  myId = reg.id;
  myToken = reg.token;
  if (reg.name) myName = reg.name;
  if (reg.name_error) log(`name not bound: ${reg.name_error}`);
  if (!reg.token) log("WARNING: broker is protocol 1 — running without tokens/acks (old broker)");
  log(`Registered as peer ${myId}${myName ? ` (name ${myName})` : ""}`);
}
async function reRegister(why: string) {
  if (!registering) registering = (async () => { log(`re-registering: ${why}`); const prior = myToken; myId = null; myToken = null; await register(prior); })()
    .finally(() => { registering = null; });
  await registering;
}

function clientHasChannel(): boolean {
  const caps = (mcp as unknown as { getClientCapabilities?: () => Record<string, unknown> | undefined }).getClientCapabilities?.();
  const exp = (caps?.experimental ?? {}) as Record<string, unknown>;
  return "claude/channel" in exp;
}

async function ack(ids: (number | string)[]) {
  if (!ids.length || !myToken) return;
  try { await brokerFetch("/ack", { id: myId, msg_ids: ids }, { retries: 2 }); }
  catch (e) { log(`ack failed (will be redelivered and de-duplicated): ${String(e)}`); }
}

/** Returns only messages not seen before; remembers them. */
function fresh(msgs: InMsg[]): InMsg[] {
  const out: InMsg[] = [];
  for (const m of msgs) {
    const key = m.msg_uid ?? String(m.id);
    if (seen.has(key)) continue;
    seen.add(key);
    if (seen.size > SEEN_MAX) seen.delete(seen.values().next().value as string);
    out.push(m);
  }
  return out;
}

// --- MCP ---

const mcp = new Server(
  { name: "claude-peers", version: "2.0.0-rc1" },
  {
    capabilities: { experimental: { "claude/channel": {} }, tools: {} },
    instructions: `You are connected to the claude-peers network (Claude Code and Codex sessions on this and other fleet machines).

When you receive a <channel source="claude-peers" ...> message, RESPOND IMMEDIATELY: pause, reply with send_message to its from_id, then resume.

Addressing: a peer id ("abcd1234"), a peer on another machine ("abcd1234@bravo"), or a stable role name ("name:mira-sprint-coordinator", optionally "@node"). Prefer names: mail to a name waits for that role's next session if the current one restarts.

Delivery is tracked: send_message returns a msg_uid; message_status shows SENT → DELIVERED → ACKNOWLEDGED → COMPLETED (or DEAD with a reason). When you finish the work a message asked for, call complete_message with its msg_uid.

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
  { name: "check_messages", description: "Fetch new messages (normally pushed automatically). Each shows its msg_uid.",
    inputSchema: { type: "object" as const, properties: {} } },
  { name: "message_status", description: "Delivery state of messages you sent: sent, delivered, acknowledged, completed, queued_remote, forwarded, dead (+reason).",
    inputSchema: { type: "object" as const, properties: { msg_uids: { type: "array" as const, items: { type: "string" as const } } }, required: ["msg_uids"] } },
  { name: "complete_message", description: "Mark a message you received as COMPLETED (the work it asked for is done). The sender can see this via message_status.",
    inputSchema: { type: "object" as const, properties: { msg_uid: { type: "string" as const }, note: { type: "string" as const } }, required: ["msg_uid"] } },
];

const text = (t: string, isError = false) => ({ content: [{ type: "text" as const, text: t }], ...(isError ? { isError: true } : {}) });
const fmt = (m: InMsg) => `From ${m.from_id} (${m.sent_at}) [msg_uid ${m.msg_uid}]${m.attempt && m.attempt > 1 ? ` (redelivery #${m.attempt})` : ""}:\n${m.text}`;

mcp.setRequestHandler(ListToolsRequestSchema, async () => ({ tools: TOOLS }));

mcp.setRequestHandler(CallToolRequestSchema, async (req) => {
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
        const r = await brokerFetch<any>("/set-summary", { id: myId, summary: mySummary });
        if (r.name) myName = r.name;
        return text(`Summary updated.${r.name ? ` Stable name: name:${r.name}` : ""}${r.name_error ? ` (name not claimed: ${r.name_error})` : ""}`);
      }
      case "check_messages": {
        const polled = await brokerFetch<{ messages: InMsg[] }>("/poll-messages", { id: myId });
        const held = buffered.splice(0);
        // Buffered and freshly polled mail both pass the same dedupe, and BOTH get acked now that they are handed over.
        const all = fresh([...held, ...polled.messages]);
        await ack([...new Set([...held, ...polled.messages].map((m) => m.id))]);
        if (!all.length) return text("No new messages.");
        return text(`${all.length} new message(s):\n\n${all.map(fmt).join("\n\n---\n\n")}`);
      }
      case "message_status": {
        const r = await brokerFetch<{ statuses: any[] }>("/message-status", { msg_ids: args.msg_uids ?? [] }, { auth: false });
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

// --- Inbound loop: claim → hand over → ack ---

let polling = false;
async function pollAndPush() {
  if (!myId || polling) return;
  polling = true;
  try {
    const r = await brokerFetch<{ messages: InMsg[] }>("/poll-messages", { id: myId });
    if (!r.messages.length) return;
    const handedOver: number[] = [];
    const channel = clientHasChannel();
    for (const m of r.messages) {
      if (seen.has(m.msg_uid ?? String(m.id))) { handedOver.push(m.id); continue; } // duplicate: ack, do not show again
      if (!channel) {
        // no channel push: keep the claim alive by not acking; check_messages hands it over and acks
        if (!buffered.some((b) => b.msg_uid === m.msg_uid)) buffered.push(m);
        continue;
      }
      let fromSummary = "";
      try {
        const peers = await brokerFetch<any[]>("/list-peers", { scope: "machine", cwd: myCwd, git_root: myGitRoot }, { auth: false });
        fromSummary = peers.find((p) => p.id === m.from_id)?.summary ?? "";
      } catch { /* non-critical */ }
      await mcp.notification({ method: "notifications/claude/channel",
        params: { content: m.text, meta: { from_id: m.from_id, from_summary: fromSummary, sent_at: m.sent_at, msg_uid: m.msg_uid } } });
      fresh([m]);
      handedOver.push(m.id);
      log(`Pushed ${m.msg_uid} from ${m.from_id}`);
    }
    await ack(handedOver);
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

  await mcp.connect(new StdioServerTransport());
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
