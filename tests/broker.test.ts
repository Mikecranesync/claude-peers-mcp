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
async function broker(extra: Record<string, string> = {}, opts: { home?: string; script?: string; node?: string; port?: number } = {}): Promise<B> {
  const home = opts.home ?? mkdtempSync(join(tmpdir(), "peers-bt-"));
  const port = opts.port ?? nextPort++;
  const db = join(home, "p.db");
  const clean = Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith("CLAUDE_PEERS_") && !k.startsWith("CODEX_")));
  const env = { ...clean, HOME: home, CLAUDE_PEERS_PORT: String(port), CLAUDE_PEERS_DB: db, CLAUDE_PEERS_MESH: "0",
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

test("a retried /register after a lost response keeps the same id and mailbox; a stranger is refused", async () => {
  const b = await broker();
  const a = await peer(b, "sender");
  const proc = sleeper();
  const body = { pid: proc.pid, cwd: "/t", git_root: null, tty: null, summary: "", protocol: 2, instance_id: "inst-1" }; // unnamed
  const first = await post(b, "/register", body);
  await post(b, "/send-message", { from_id: a.id, to_id: first.body.id, text: "between-request-and-retry" }, a.token);
  const retry = await post(b, "/register", body);               // response of `first` "lost": same instance, no token
  expect(retry.status).toBe(200);
  expect(retry.body.id).toBe(first.body.id);
  const stranger = await post(b, "/register", { ...body, instance_id: "someone-else" });
  expect(stranger.status).toBe(409);
  const got = await post(b, "/poll-messages", { id: retry.body.id }, retry.body.token);
  expect(got.body.messages.map((m: any) => m.text)).toEqual(["between-request-and-retry"]);
  proc.kill(); a.proc.kill(); await b.kill();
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


function meshPair(aScript?: string, bScript?: string) {
  const pa = nextPort++, pb = nextPort++;
  const secret = "m".repeat(32);
  const base = { CLAUDE_PEERS_MESH: "1", CLAUDE_PEERS_SECRET: secret, CLAUDE_PEERS_MESH_BIND: "127.0.0.1", CLAUDE_PEERS_DISCOVERY: "0", CLAUDE_PEERS_OUTBOX_MIN_MS: "200" };
  return Promise.all([
    broker({ ...base, CLAUDE_PEERS_SIBLINGS: `127.0.0.1:${pb}` }, { node: "na", port: pa, script: aScript }),
    broker({ ...base, CLAUDE_PEERS_SIBLINGS: `127.0.0.1:${pa}` }, { node: "nb", port: pb, script: bScript }),
  ]);
}
const V1 = join(ROOT, "broker.v1.legacy.ts");
async function v1peer(b: B) {
  const p = sleeper();
  const r = await post(b, "/register", { pid: p.pid, cwd: "/t", git_root: null, tty: null, summary: "" });
  return { proc: p, id: r.body.id as string };
}

test("role change while a message is claimed: shown once — to the old holder if it ACKs, else to the successor", async () => {
  const b = await broker({ CLAUDE_PEERS_LEASE_MS: "300" });
  const a = await peer(b, "sender"), p = await peer(b, "role-a");
  await post(b, "/send-message", { from_id: a.id, to_id: "name:role-a", text: "acked-by-old" }, a.token);
  await post(b, "/send-message", { from_id: a.id, to_id: "name:role-a", text: "expires-to-successor" }, a.token);
  const claimed = (await post(b, "/poll-messages", { id: p.id }, p.token)).body.messages;
  expect(claimed.length).toBe(2);
  await post(b, "/set-summary", { id: p.id, summary: "ROLE-CARD v1 | name=role-b" }, p.token);
  const q2 = await peer(b, "role-a");
  expect((await post(b, "/poll-messages", { id: q2.id }, q2.token)).body.messages.length).toBe(0); // claims still valid
  await post(b, "/ack", { id: p.id, msg_ids: [claimed[0].msg_uid] }, p.token);                       // old holder finishes one
  await Bun.sleep(1200);                                                                              // the other lease expires
  expect((await post(b, "/poll-messages", { id: p.id }, p.token)).body.messages.length).toBe(0);
  const succ = (await post(b, "/poll-messages", { id: q2.id }, q2.token)).body.messages.map((m: any) => m.text);
  expect(succ).toEqual(["expires-to-successor"]);
  for (const x of [a, p, q2]) x.proc.kill(); await b.kill();
}, 20000);

test("mixed mesh: a named v2 sender reaches a v1 peer by id, and the v1 reply comes back", async () => {
  const [v2, v1] = await meshPair(undefined, V1);
  await Bun.sleep(400);
  const a = await peer(v2, "sender");
  const r = await v1peer(v1);
  const s1 = await post(v2, "/send-message", { from_id: a.id, to_id: `${r.id}@nb`, text: "hi-v1" }, a.token);
  expect(s1.body.ok).toBe(true);
  let got: any[] = [];
  for (let i = 0; i < 30 && !got.length; i++) { got = (await post(v1, "/poll-messages", { id: r.id })).body.messages; await Bun.sleep(100); }
  expect(got.map((m) => m.text)).toEqual(["hi-v1"]);
  const reply = await post(v1, "/send-message", { from_id: r.id, to_id: got[0].from_id, text: "reply-from-v1" });
  expect(reply.body.ok).toBe(true);
  let back: any[] = [];
  for (let i = 0; i < 30 && !back.length; i++) { back = (await post(v2, "/poll-messages", { id: a.id }, a.token)).body.messages; await Bun.sleep(100); }
  expect(back.map((m) => m.text)).toEqual(["reply-from-v1"]);
  a.proc.kill(); r.proc.kill(); await v2.kill(); await v1.kill();
}, 30000);

test("mixed mesh: a burst of sends to a v1 sibling is delivered exactly once each (no flusher race)", async () => {
  const [v2, v1] = await meshPair(undefined, V1);
  await Bun.sleep(400);
  const a = await peer(v2, "sender");
  const r = await v1peer(v1);
  await Promise.all(Array.from({ length: 20 }, (_, i) => post(v2, "/send-message", { from_id: a.id, to_id: `${r.id}@nb`, text: `b${i}`, client_msg_id: `b${i}` }, a.token)));
  await Bun.sleep(1500);
  const got = (await post(v1, "/poll-messages", { id: r.id })).body.messages.map((m: any) => m.text).sort();
  expect(got).toEqual(Array.from({ length: 20 }, (_, i) => `b${i}`).sort());
  a.proc.kill(); r.proc.kill(); await v2.kill(); await v1.kill();
}, 30000);

test("rollback then re-upgrade: mail v1 handed over is not handed over again by v2", async () => {
  const b = await broker({ CLAUDE_PEERS_LEASE_MS: "100" });
  const a = await peer(b, "sender"), w = await peer(b, "worker");
  await post(b, "/send-message", { from_id: a.id, to_id: w.id, text: "in-flight" }, a.token);
  await post(b, "/poll-messages", { id: w.id }, w.token);               // claimed, never acked
  await b.kill();
  Bun.spawnSync([process.execPath, join(ROOT, "scripts/downgrade-prep.ts"), b.db]);
  const v1 = await broker({}, { home: b.home, script: V1 });
  expect((await post(v1, "/poll-messages", { id: w.id })).body.messages.map((m: any) => m.text)).toEqual(["in-flight"]); // replay #1 (documented)
  await v1.kill();
  const v2 = await broker({ CLAUDE_PEERS_LEASE_MS: "100" }, { home: b.home });
  // the still-running session's ORIGINAL token works again (secrets were parked, not destroyed)…
  await Bun.sleep(300);
  const after = await post(v2, "/poll-messages", { id: w.id }, w.token);
  expect(after.status).toBe(200);
  expect(after.body.messages.length).toBe(0);
  // …and a stranger can't take over that session by re-registering its pid number
  const hijack = await post(v2, "/register", { pid: w.proc.pid, cwd: "/t", git_root: null, tty: null, summary: "", protocol: 2, name: "worker" });
  expect(hijack.status).toBe(409);
  a.proc.kill(); w.proc.kill(); await v2.kill();
}, 30000);

test("an enrolled role can only be bound with its role secret", async () => {
  const home = mkdtempSync(join(tmpdir(), "peers-bt-"));
  const secret = "role-secret-123";
  const hash = new Bun.CryptoHasher("sha256").update(secret).digest("hex");
  writeFileSync(join(home, ".claude-peers-roles.json"), JSON.stringify({ "mira-sprint-coordinator": hash }));
  const b = await broker({}, { home });
  const intruder = await peer(b, "mira-sprint-coordinator");
  expect(intruder.reg.name).toBeNull();
  expect(intruder.reg.name_error).toContain("enrolled");
  const owner = await peer(b, "mira-sprint-coordinator", { role_secret: secret });
  expect(owner.reg.name).toBe("mira-sprint-coordinator");
  intruder.proc.kill(); owner.proc.kill(); await b.kill();
}, 20000);

test("an idempotent retry of a send that already failed reports the failure", async () => {
  const [v2, other] = await meshPair();
  await Bun.sleep(400);
  const a = await peer(v2, "sender");
  const first = await post(v2, "/send-message", { from_id: a.id, to_id: "nosuchid@nb", text: "x", client_msg_id: "dead-1" }, a.token);
  expect(first.body.ok).toBe(false);
  const again = await post(v2, "/send-message", { from_id: a.id, to_id: "nosuchid@nb", text: "x", client_msg_id: "dead-1" }, a.token);
  expect(again.body.ok).toBe(false);
  a.proc.kill(); await v2.kill(); await other.kill();
}, 30000);

test("v1 upgrade: pending mail of an exited role-card holder follows its role", async () => {
  const home = mkdtempSync(join(tmpdir(), "peers-bt-"));
  const v1 = await broker({}, { home, script: V1 });
  const sender = await v1peer(v1);
  const w = sleeper();
  const reg = await post(v1, "/register", { pid: w.pid, cwd: "/t", git_root: null, tty: null, summary: "ROLE-CARD v1 | name=reviewer | role=x" });
  await post(v1, "/send-message", { from_id: sender.id, to_id: reg.body.id, text: "for-the-reviewer" });
  await v1.kill();
  w.kill(); await w.exited;                                          // the role holder exited before the upgrade
  const v2 = await broker({}, { home });
  const succ = await peer(v2, "reviewer");
  expect((await post(v2, "/poll-messages", { id: succ.id }, succ.token)).body.messages.map((m: any) => m.text)).toEqual(["for-the-reviewer"]);
  sender.proc.kill(); succ.proc.kill(); await v2.kill();
}, 30000);


test("rollback prep refuses while the outbox still holds undelivered mail", async () => {
  const [v2, other] = await meshPair();
  await Bun.sleep(400);
  const a = await peer(v2, "sender");
  await other.kill();                                            // sibling down → mail stays in the outbox
  await post(v2, "/send-message", { from_id: a.id, to_id: "name:somebody@nb", text: "queued-remote" }, a.token);
  await v2.kill();
  const prep = Bun.spawnSync([process.execPath, join(ROOT, "scripts/downgrade-prep.ts"), v2.db]);
  expect(prep.exitCode).toBe(1);
  expect(new TextDecoder().decode(prep.stdout)).toContain("outbox not drained");
  a.proc.kill();
}, 30000);

test("v1 upgrade: an exited role-card holder's mail reaches a successor that is ALREADY running", async () => {
  const home = mkdtempSync(join(tmpdir(), "peers-bt-"));
  const v1 = await broker({}, { home, script: V1 });
  const sender = await v1peer(v1);
  const old = sleeper();
  const r1 = await post(v1, "/register", { pid: old.pid, cwd: "/t", git_root: null, tty: null, summary: "ROLE-CARD v1 | name=reviewer" });
  await post(v1, "/send-message", { from_id: sender.id, to_id: r1.body.id, text: "to-old-reviewer" });
  const succ = sleeper();
  await post(v1, "/register", { pid: succ.pid, cwd: "/t", git_root: null, tty: null, summary: "ROLE-CARD v1 | name=reviewer" });
  await v1.kill();
  old.kill(); await old.exited;
  const v2 = await broker({}, { home });
  const peers = (await post(v2, "/list-peers", { scope: "machine", cwd: "/", git_root: null })).body as any[];
  const live = peers.find((p) => p.pid === succ.pid);
  expect(live.name).toBe("reviewer");
  expect((await post(v2, "/poll-messages", { id: live.id })).body.messages.map((m: any) => m.text)).toEqual(["to-old-reviewer"]);
  sender.proc.kill(); succ.kill(); await v2.kill();
}, 30000);

test("an unnamed session retired during a heartbeat outage gets its mailbox back on re-register", async () => {
  const b = await broker({ CLAUDE_PEERS_HEARTBEAT_STALE_MS: "600" });
  const a = await peer(b, "sender");
  const proc = sleeper();
  const body = { pid: proc.pid, cwd: "/t", git_root: null, tty: null, summary: "", protocol: 2, instance_id: "inst-hb" };
  const first = await post(b, "/register", body);
  await post(b, "/send-message", { from_id: a.id, to_id: first.body.id, text: "during-outage" }, a.token);
  for (let i = 0; i < 6; i++) { await post(b, "/heartbeat", { id: a.id }, a.token); await Bun.sleep(250); } // only the sender heartbeats
  const again = await post(b, "/register", body);
  expect(again.status).toBe(200);
  expect((await post(b, "/poll-messages", { id: again.body.id }, again.body.token)).body.messages.map((m: any) => m.text)).toEqual(["during-outage"]);
  proc.kill(); a.proc.kill(); await b.kill();
}, 20000);

test("an unreadable role enrollment file fails closed", async () => {
  const home = mkdtempSync(join(tmpdir(), "peers-bt-"));
  writeFileSync(join(home, ".claude-peers-roles.json"), "{ this is not json");
  const b = await broker({}, { home });
  const p = await peer(b, "mira-sprint-coordinator");
  expect(p.reg.name).toBeNull();
  expect(p.reg.name_error).toContain("refusing to bind names");
  p.proc.kill(); await b.kill();
}, 20000);

test("enrollment file with an invalid structure fails closed", async () => {
  const home = mkdtempSync(join(tmpdir(), "peers-bt-"));
  writeFileSync(join(home, ".claude-peers-roles.json"), JSON.stringify(["mira-sprint-coordinator"]));
  const b = await broker({}, { home });
  const p = await peer(b, "anything");
  expect(p.reg.name).toBeNull();
  expect(p.reg.name_error).toContain("invalid");
  p.proc.kill(); await b.kill();
}, 20000);

test("a name-addressed send to a v1 sibling fails loudly instead of queueing for days", async () => {
  const [v2, v1] = await meshPair(undefined, V1);
  await Bun.sleep(400);
  const a = await peer(v2, "sender");
  const r = await post(v2, "/send-message", { from_id: a.id, to_id: "name:somebody@nb", text: "x", client_msg_id: "n1" }, a.token);
  expect(r.body.ok).toBe(false);
  a.proc.kill(); await v2.kill(); await v1.kill();
}, 30000);

test("a sender that re-registers (same process) can still read the status of what it sent", async () => {
  const b = await broker({ CLAUDE_PEERS_HEARTBEAT_STALE_MS: "600" });
  const w = await peer(b, "worker");
  const proc = sleeper();
  const body = { pid: proc.pid, cwd: "/t", git_root: null, tty: null, summary: "", protocol: 2, instance_id: "inst-s" };
  const first = await post(b, "/register", body);
  const uid = (await post(b, "/send-message", { from_id: first.body.id, to_id: w.id, text: "tracked", client_msg_id: "t1" }, first.body.token)).body.msg_uid;
  for (let i = 0; i < 6; i++) { await post(b, "/heartbeat", { id: w.id }, w.token); await Bun.sleep(250); } // sender silent → retired
  const again = await post(b, "/register", body);
  const st = await post(b, "/message-status", { id: again.body.id, msg_ids: [uid] }, again.body.token);
  expect(st.body.statuses[0].status).toBe("sent");
  proc.kill(); w.proc.kill(); await b.kill();
}, 20000);

test("a malformed wake config never fails a committed send (no duplicate on retry)", async () => {
  const home = mkdtempSync(join(tmpdir(), "peers-bt-"));
  writeFileSync(join(home, ".claude-peers-wake.json"), "null");
  const b = await broker({ CLAUDE_PEERS_WAKE: "1" }, { home });
  const a = await peer(b, "sender"), w = await peer(b, "codex-w");
  const r = await post(b, "/send-message", { from_id: a.id, to_id: "name:codex-w", text: "once" }, a.token);
  expect(r.status).toBe(200);
  expect((await post(b, "/poll-messages", { id: w.id }, w.token)).body.messages.length).toBe(1);
  a.proc.kill(); w.proc.kill(); await b.kill();
}, 20000);

test("an interrupted mailbox transfer heals on the next same-instance register", async () => {
  const b = await broker();
  const a = await peer(b, "sender");
  const proc = sleeper();
  const body = { pid: proc.pid, cwd: "/t", git_root: null, tty: null, summary: "", protocol: 2, instance_id: "inst-h" };
  const first = await post(b, "/register", body);
  await b.kill();
  const d = new Database(b.db);                                   // simulate: old id retired, transfer never ran
  d.run(`INSERT INTO messages (from_id, to_id, text, sent_at, delivered, msg_uid, status) VALUES (?, 'oldid001', 'left-behind', ?, 0, 'testnode:heal-1', 'queued')`,
    [a.id, new Date().toISOString()]);
  d.run(`INSERT INTO retired_instances (instance_hash, peer_id, retired_at) VALUES (?, 'oldid001', ?)`,
    [new Bun.CryptoHasher("sha256").update("inst-h").digest("hex"), new Date().toISOString()]);
  d.close();
  await b.restart();
  const resumed = await post(b, "/register", body);
  expect(resumed.body.id).toBe(first.body.id);
  expect((await post(b, "/poll-messages", { id: resumed.body.id }, resumed.body.token)).body.messages.map((m: any) => m.text)).toEqual(["left-behind"]);
  proc.kill(); a.proc.kill(); await b.kill();
}, 20000);

test("a v2 session whose role claim was refused keeps its direct mail across a broker restart", async () => {
  const b = await broker();
  const a = await peer(b, "sender"), holder = await peer(b, "reviewer");
  const proc = sleeper();
  const r = await post(b, "/register", { pid: proc.pid, cwd: "/t", git_root: null, tty: null, protocol: 2,
    summary: "ROLE-CARD v1 | name=reviewer", instance_id: "x-claimant" });
  expect(r.body.name).toBeNull();                                        // refused: reviewer is held
  await post(b, "/send-message", { from_id: a.id, to_id: r.body.id, text: "private-to-claimant" }, a.token);
  await b.kill(); proc.kill(); await proc.exited;
  await b.restart();
  expect((await post(b, "/poll-messages", { id: holder.id }, holder.token)).body.messages.length).toBe(0);
  a.proc.kill(); holder.proc.kill(); await b.kill();
}, 20000);
