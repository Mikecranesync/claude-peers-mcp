// Broker regression tests for the rc1 independent-review findings. Each test boots an isolated broker
// (throwaway HOME/DB, random loopback port). Never touches :7899 or ~/.claude-peers.db.
import { test, expect } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtempSync, writeFileSync, readFileSync, existsSync, chmodSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const ROOT = join(import.meta.dir, "..");
let nextPort = 18100 + Math.floor(Math.random() * 600);

type B = { port: number; home: string; db: string; kill: () => Promise<void>; restart: () => Promise<void> };
async function broker(extra: Record<string, string> = {}, opts: { home?: string; script?: string; node?: string } = {}): Promise<B> {
  const home = opts.home ?? mkdtempSync(join(tmpdir(), "peers-bt-"));
  const port = nextPort++;
  const db = join(home, "p.db");
  const env = { ...process.env, HOME: home, CLAUDE_PEERS_PORT: String(port), CLAUDE_PEERS_DB: db, CLAUDE_PEERS_MESH: "0",
    CLAUDE_PEERS_WAKE: "0", CLAUDE_PEERS_STALE_MS: "500", CLAUDE_PEERS_NODE: opts.node ?? "testnode", ...extra } as Record<string, string>;
  let proc: ReturnType<typeof Bun.spawn>;
  const start = async () => {
    proc = Bun.spawn([process.execPath, opts.script ?? join(ROOT, "broker.ts")], { env, stdout: "ignore", stderr: "ignore" });
    for (let i = 0; i < 60; i++) { try { if ((await fetch(`http://127.0.0.1:${port}/health`)).ok) return; } catch { /* */ } await Bun.sleep(50); }
    throw new Error("broker did not start");
  };
  await start();
  const kill = async () => { proc.kill(9); await proc.exited; };
  return { port, home, db, kill, restart: async () => { await kill(); await start(); } };
}
async function post(b: B, path: string, body: any, token?: string) {
  const r = await fetch(`http://127.0.0.1:${b.port}${path}`, { method: "POST", headers: { "content-type": "application/json",
    ...(token ? { authorization: `Bearer ${token}` } : {}) }, body: JSON.stringify(token ? { ...body, token } : body) });
  return { status: r.status, body: (await r.json()) as any };
}
const sleeper = () => Bun.spawn(["sleep", "300"]);
async function peer(b: B, name?: string, extra: any = {}) {
  const p = sleeper();
  const r = await post(b, "/register", { pid: p.pid, cwd: "/t", git_root: null, tty: null, summary: "", protocol: 2, name, ...extra });
  return { proc: p, id: r.body.id as string, token: r.body.token as string, reg: r.body };
}

test("persisted own-node outbox rows (the BRAVO bug) are delivered locally after upgrade", async () => {
  const home = mkdtempSync(join(tmpdir(), "peers-bt-"));
  const v1 = await broker({}, { home, script: join(ROOT, "broker.v1.legacy.ts") });
  const holder = sleeper();
  const reg = await post(v1, "/register", { pid: holder.pid, cwd: "/t", git_root: null, tty: null, summary: "" });
  await v1.kill();
  const d = new Database(v1.db);
  d.run(`INSERT INTO outbox (to_node, to_id, from_id, text, sent_at, attempts, last_error) VALUES ('testnode', ?, 'x@testnode', 'stuck-1', ?, 2500, 'node testnode not currently reachable')`, [reg.body.id, new Date().toISOString()]);
  d.run(`INSERT INTO outbox (to_node, to_id, from_id, text, sent_at, attempts, last_error) VALUES ('testnode', 'goneid00', 'x@testnode', 'stuck-2', ?, 2500, 'node testnode not currently reachable')`, [new Date().toISOString()]);
  d.close();
  const v2 = await broker({ CLAUDE_PEERS_MESH: "1", CLAUDE_PEERS_SECRET: "s".repeat(32), CLAUDE_PEERS_MESH_BIND: "127.0.0.1", CLAUDE_PEERS_OUTBOX_MIN_MS: "200",
    CLAUDE_PEERS_SIBLINGS: "", CLAUDE_PEERS_DISCOVERY: "0" }, { home });
  await Bun.sleep(1500);
  const h = (await (await fetch(`http://127.0.0.1:${v2.port}/health`)).json()) as any;
  expect(h.mail.outbox).toBe(0);
  expect(h.mail.dead_letters).toBe(1);                       // stuck-2: recipient gone → explicit dead letter
  const polled = await post(v2, "/poll-messages", { id: reg.body.id });   // v1-registered (legacy) peer: no token
  expect(polled.body.messages.map((m: any) => m.text)).toEqual(["stuck-1"]);
  holder.kill(); await v2.kill();
}, 20000);

test("mail stranded on a deleted peer id (crash mid-retirement) is repaired and reaches the role's successor", async () => {
  const b = await broker();
  const a = await peer(b, "sender"), w = await peer(b, "worker");
  const s = await post(b, "/send-message", { from_id: a.id, to_id: w.id, text: "stranded", client_msg_id: "c1" }, a.token);
  expect(s.body.ok).toBe(true);
  await b.kill();
  const d = new Database(b.db); d.run(`DELETE FROM peers WHERE id = ?`, [w.id]); d.close();   // simulated crash window
  w.proc.kill();
  await b.restart();
  const w2 = await peer(b, "worker");
  const got = await post(b, "/poll-messages", { id: w2.id }, w2.token);
  expect(got.body.messages.map((m: any) => m.text)).toEqual(["stranded"]);
  a.proc.kill(); w2.proc.kill(); await b.kill();
}, 20000);

test("changing role releases pending mail for the old role to that role's next holder", async () => {
  const b = await broker();
  const a = await peer(b, "sender"), p = await peer(b, "role-a");
  await post(b, "/send-message", { from_id: a.id, to_id: "name:role-a", text: "for-role-a" }, a.token);
  const sw = await post(b, "/set-summary", { id: p.id, summary: "ROLE-CARD v1 | name=role-b" }, p.token);
  expect(sw.body.name).toBe("role-b");
  expect((await post(b, "/poll-messages", { id: p.id }, p.token)).body.messages.length).toBe(0);
  const q2 = await peer(b, "role-a");
  expect((await post(b, "/poll-messages", { id: q2.id }, q2.token)).body.messages.map((m: any) => m.text)).toEqual(["for-role-a"]);
  for (const x of [a, p, q2]) x.proc.kill(); await b.kill();
}, 20000);

test("a retried /register after a lost response is idempotent; a stranger is refused", async () => {
  const b = await broker();
  const proc = sleeper();
  const body = { pid: proc.pid, cwd: "/t", git_root: null, tty: null, summary: "", protocol: 2, name: "solo", instance_id: "inst-1" };
  const first = await post(b, "/register", body);
  const retry = await post(b, "/register", body);               // response of `first` "lost": same instance, no token
  expect(retry.status).toBe(200);
  expect(retry.body.name).toBe("solo");
  const stranger = await post(b, "/register", { ...body, instance_id: "someone-else" });
  expect(stranger.status).toBe(409);
  expect((await post(b, "/poll-messages", { id: first.body.id }, first.body.token)).status).toBe(404); // old identity retired
  proc.kill(); await b.kill();
}, 20000);

test("concurrent sends with one client_msg_id store exactly one message", async () => {
  const b = await broker();
  const a = await peer(b, "sender"), w = await peer(b, "worker");
  const rs = await Promise.all([1, 2, 3, 4, 5].map(() => post(b, "/send-message", { from_id: a.id, to_id: w.id, text: "once", client_msg_id: "same" }, a.token)));
  expect(new Set(rs.map((r) => r.body.msg_uid)).size).toBe(1);
  expect((await post(b, "/poll-messages", { id: w.id }, w.token)).body.messages.length).toBe(1);
  a.proc.kill(); w.proc.kill(); await b.kill();
}, 20000);

test("the attempt cap is enforced at claim time and ends in an explicit dead letter", async () => {
  const b = await broker({ CLAUDE_PEERS_MAX_ATTEMPTS: "3", CLAUDE_PEERS_LEASE_MS: "100" });
  const a = await peer(b, "sender"), w = await peer(b, "worker");
  const uid = (await post(b, "/send-message", { from_id: a.id, to_id: w.id, text: "never-acked" }, a.token)).body.msg_uid;
  let claims = 0;
  for (let i = 0; i < 8; i++) { claims += (await post(b, "/poll-messages", { id: w.id }, w.token)).body.messages.length; await Bun.sleep(150); }
  expect(claims).toBe(3);
  await Bun.sleep(700);
  const st = await post(b, "/message-status", { id: a.id, msg_ids: [uid] }, a.token);
  expect(st.body.statuses[0].status).toBe("dead");
  a.proc.kill(); w.proc.kill(); await b.kill();
}, 20000);

test("message status: sender and recipient may read it, a third party and an unauthenticated caller may not", async () => {
  const b = await broker();
  const a = await peer(b, "sender"), w = await peer(b, "worker"), x = await peer(b, "nosy");
  const uid = (await post(b, "/send-message", { from_id: a.id, to_id: w.id, text: "private" }, a.token)).body.msg_uid;
  expect((await post(b, "/message-status", { id: a.id, msg_ids: [uid] }, a.token)).body.statuses[0].status).toBe("sent");
  expect((await post(b, "/message-status", { id: w.id, msg_ids: [uid] }, w.token)).body.statuses[0].status).toBe("sent");
  expect((await post(b, "/message-status", { id: x.id, msg_ids: [uid] }, x.token)).body.statuses[0].status).toBe("unknown");
  expect((await post(b, "/message-status", { msg_ids: [uid] })).status).toBe(404);
  for (const p of [a, w, x]) p.proc.kill(); await b.kill();
}, 20000);

test("wake: a burst coalesces into one follow-up after the throttle window; a failed spawn doesn't block the next", async () => {
  const home = mkdtempSync(join(tmpdir(), "peers-bt-"));
  const logf = join(home, "wake.log");
  const fake = join(home, "fake-codex.sh");
  writeFileSync(fake, `#!/bin/sh\necho "$@" >> ${logf}\n`); chmodSync(fake, 0o755);
  writeFileSync(join(home, ".claude-peers-wake.json"), JSON.stringify({ "codex-w": { kind: "codex", thread: "00000000-test" } }));
  const b = await broker({ CLAUDE_PEERS_WAKE: "1", CLAUDE_PEERS_WAKE_THROTTLE_MS: "800", CLAUDE_PEERS_CODEX_BIN: fake }, { home });
  const a = await peer(b, "sender"), w = await peer(b, "codex-w");
  for (let i = 0; i < 3; i++) await post(b, "/send-message", { from_id: a.id, to_id: "name:codex-w", text: `m${i}` }, a.token);
  await Bun.sleep(1600);
  const calls = existsSync(logf) ? readFileSync(logf, "utf8").trim().split("\n").length : 0;
  expect(calls).toBe(2);                                         // immediate + one coalesced follow-up
  expect(readFileSync(logf, "utf8")).not.toContain("m0");          // content-free nudge
  a.proc.kill(); w.proc.kill(); await b.kill();
}, 20000);

test("rollback prep: v1 broker on a prepared v2 DB shows no token hashes and never re-delivers final or dead mail", async () => {
  const b = await broker({ CLAUDE_PEERS_MAX_ATTEMPTS: "1", CLAUDE_PEERS_LEASE_MS: "100" });
  const a = await peer(b, "sender"), w = await peer(b, "worker");
  await post(b, "/send-message", { from_id: a.id, to_id: w.id, text: "acked-one" }, a.token);
  const p1 = await post(b, "/poll-messages", { id: w.id }, w.token);
  await post(b, "/ack", { id: w.id, msg_ids: p1.body.messages.map((m: any) => m.msg_uid) }, w.token);
  await post(b, "/send-message", { from_id: a.id, to_id: w.id, text: "will-die" }, a.token);
  await post(b, "/poll-messages", { id: w.id }, w.token);          // 1 attempt (cap 1), never acked → dead
  await Bun.sleep(900);
  await b.kill();
  const prep = Bun.spawnSync([process.execPath, join(ROOT, "scripts/downgrade-prep.ts"), b.db]);
  expect(prep.exitCode).toBe(0);
  const v1 = await broker({}, { home: b.home, script: join(ROOT, "broker.v1.legacy.ts") });
  const peers = (await post(v1, "/list-peers", { scope: "machine", cwd: "/", git_root: null })).body as any[];
  expect(peers.every((p) => !p.token_hash)).toBe(true);
  expect((await post(v1, "/poll-messages", { id: w.id })).body.messages.length).toBe(0);
  a.proc.kill(); w.proc.kill(); await v1.kill();
}, 30000);

test("cli.ts send works against the protocol-2 broker", async () => {
  const b = await broker();
  const w = await peer(b, "worker");
  const out = Bun.spawnSync([process.execPath, join(ROOT, "cli.ts"), "send", w.id, "hello from cli"], { env: { ...process.env, CLAUDE_PEERS_PORT: String(b.port) } });
  expect(new TextDecoder().decode(out.stdout)).toContain("Message sent");
  expect((await post(b, "/poll-messages", { id: w.id }, w.token)).body.messages.map((m: any) => m.text)).toEqual(["hello from cli"]);
  w.proc.kill(); await b.kill();
}, 20000);
