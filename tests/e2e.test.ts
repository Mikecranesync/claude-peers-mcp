// End-to-end regression tests: real broker + real server.ts processes driven over MCP stdio,
// exactly as Claude Code / Codex drive them. Isolated port + throwaway HOME/DB; never touches :7899.
// Run: bun test tests/
import { test, expect, beforeAll, afterAll } from "bun:test";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const ROOT = join(import.meta.dir, "..");
const PORT = 17000 + Math.floor(Math.random() * 900);
const HOME = mkdtempSync(join(tmpdir(), "peers-e2e-"));
const clean = Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith("CLAUDE_PEERS_") && !k.startsWith("CODEX_")));
const env = { ...clean, HOME, CLAUDE_PEERS_PORT: String(PORT), CLAUDE_PEERS_DB: join(HOME, "p.db"),
  CLAUDE_PEERS_MESH: "0", CLAUDE_PEERS_WAKE: "0", CLAUDE_PEERS_LEASE_MS: "1500", CLAUDE_PEERS_STALE_MS: "1000",
  CLAUDE_PEERS_POLL_MS: "200", OPENAI_API_KEY: "" } as Record<string, string>;
let broker: ReturnType<typeof Bun.spawn>;

type Sess = { c: Client; t: StdioClientTransport; pushes: any[] };
async function session(name: string | null, opts: { channel?: boolean; script?: string; optIn?: boolean } = {}): Promise<Sess> {
  const t = new StdioClientTransport({ command: process.execPath, args: [opts.script ?? join(ROOT, "server.ts")],
    env: { ...env, ...(name ? { CLAUDE_PEERS_NAME: name } : {}), ...(opts.optIn ? { CLAUDE_PEERS_CHANNEL: "1" } : {}) }, stderr: "ignore" });
  const c = new Client({ name: "e2e", version: "1" }, { capabilities: opts.channel ? { experimental: { "claude/channel": {} } } : {} });
  const pushes: any[] = [];
  c.fallbackNotificationHandler = async (n: any) => { if (n.method === "notifications/claude/channel") pushes.push(n.params); };
  await c.connect(t);
  for (let i = 0; i < 50; i++) {           // wait for registration
    // a side-effect-free call: must not consume mail the test is about to check
    const r: any = await c.callTool({ name: opts.script ? "set_summary" : "message_status", arguments: opts.script ? { summary: "legacy" } : { msg_uids: [] } });
    if (!String(r.content[0].text).includes("Not registered")) break;
    await Bun.sleep(100);
  }
  return { c, t, pushes };
}
const call = async (s: Sess, name: string, args: any = {}) => String(((await s.c.callTool({ name, arguments: args })) as any).content[0].text);
const uidOf = (txt: string) => /msg_uid (\S+?)[.\s)\]]/.exec(txt + " ")?.[1] ?? "";
const status = async (s: Sess, uid: string) => (await call(s, "message_status", { msg_uids: [uid] })).split(": ")[1]?.split(/[ —(]/)[0];
// ACK is sent just after the tool result is handed back (not before), so give it a moment.
const statusSettled = async (s: Sess, uid: string, want: string) => {
  let st = "";
  for (let i = 0; i < 20; i++) { st = await status(s, uid); if (st === want) break; await Bun.sleep(100); }
  return st;
};

beforeAll(async () => {
  broker = Bun.spawn([process.execPath, join(ROOT, "broker.ts")], { env, stdout: "ignore", stderr: "ignore" });
  for (let i = 0; i < 50; i++) { try { if ((await fetch(`http://127.0.0.1:${PORT}/health`)).ok) return; } catch { /* */ } await Bun.sleep(100); }
  throw new Error("broker did not start");
});
afterAll(() => broker?.kill());

test("name-addressed mail: sent → acknowledged → completed, no duplicates", async () => {
  const alice = await session("alice"), bob = await session("bob");
  const uid = uidOf(await call(alice, "send_message", { to_id: "name:bob", message: "task-1" }));
  expect(uid).toContain(":");
  expect(await status(alice, uid)).toBe("SENT");
  expect(await call(bob, "check_messages")).toContain("task-1");
  expect(await statusSettled(alice, uid, "ACKNOWLEDGED")).toBe("ACKNOWLEDGED");
  expect(await call(bob, "check_messages")).toBe("No new messages.");
  expect(await call(bob, "complete_message", { msg_uid: uid, note: "done" })).toContain("COMPLETED");
  expect(await status(alice, uid)).toBe("COMPLETED");
  await alice.c.close(); await bob.c.close();
}, 20000);

test("mail to a role survives the recipient session restarting", async () => {
  const a = await session("sender2");
  let r = await session("worker2");
  await r.c.close();                                   // worker2 session ends (clean exit)
  await Bun.sleep(300);
  expect(await call(a, "send_message", { to_id: "name:worker2", message: "while-you-were-away" })).toMatch(/next one|stored/);
  r = await session("worker2");                         // successor session, same role
  expect(await call(r, "check_messages")).toContain("while-you-were-away");
  await a.c.close(); await r.c.close();
}, 20000);

test("channel-capable client gets one push and the broker records the ack", async () => {
  const a = await session("sender3"), r = await session("worker3", { channel: true });
  const uid = uidOf(await call(a, "send_message", { to_id: "name:worker3", message: "pushed!" }));
  for (let i = 0; i < 40 && r.pushes.length === 0; i++) await Bun.sleep(100);
  expect(r.pushes.map((p) => p.content)).toEqual(["pushed!"]);
  expect(r.pushes[0].meta.msg_uid).toBe(uid);
  for (let i = 0; i < 20 && (await status(a, uid)) !== "ACKNOWLEDGED"; i++) await Bun.sleep(100);
  expect(await status(a, uid)).toBe("ACKNOWLEDGED");
  await Bun.sleep(2000);                               // past the lease: must not be pushed again
  expect(r.pushes.length).toBe(1);
  await a.c.close(); await r.c.close();
}, 20000);

test("a second live session cannot take a held name", async () => {
  const one = await session("solo");
  const two = await session("solo");
  expect(await call(two, "set_summary", { summary: "ROLE-CARD v1 | name=solo | role=dup" })).toContain("name not claimed");
  const a = await session("sender4");
  await call(a, "send_message", { to_id: "name:solo", message: "for-the-real-solo" });
  expect(await call(one, "check_messages")).toContain("for-the-real-solo");
  expect(await call(two, "check_messages")).toBe("No new messages.");
  await one.c.close(); await two.c.close(); await a.c.close();
}, 20000);

test("unknown recipient fails loudly", async () => {
  const a = await session("sender5");
  expect(await call(a, "send_message", { to_id: "zzzzzzzz", message: "x" })).toContain("not found");
  expect(await call(a, "send_message", { to_id: "nobody@nonode", message: "x" })).toMatch(/not meshed|not found|queued/);
  await a.c.close();
}, 20000);

test("protocol-1 (old) server.ts still works against this broker", async () => {
  const old = join(ROOT, "server.v1.legacy.ts");
  if (!(await Bun.file(old).exists())) return;
  const legacy = await session(null, { script: old });
  const a = await session("sender6");
  const peers = await call(a, "list_peers", { scope: "machine" });
  const block = peers.split("\n\n").find((b) => b.includes("Client: legacy") && b.includes("Summary: legacy"));
  const legacyId = /ID: (\w+)/.exec(block ?? "")?.[1];
  expect(legacyId).toBeTruthy();
  expect(await call(a, "send_message", { to_id: legacyId, message: "hello-old-client" })).toContain("Sent to");
  expect(await call(legacy, "check_messages")).toContain("hello-old-client");
  await legacy.c.close(); await a.c.close();
}, 20000);

test("client without channel push: mail is claimed only by check_messages, shown once, then acked (no redelivery)", async () => {
  const a = await session("sender7"), r = await session("worker7");   // no channel capability
  const uid = uidOf(await call(a, "send_message", { to_id: "name:worker7", message: "buffered-once" }));
  await Bun.sleep(2200);                               // poll loop claims + buffers; lease (1.5 s) expires meanwhile
  expect(await status(a, uid)).toBe("SENT");             // nothing claimed it in the background
  expect(await call(r, "check_messages")).toContain("buffered-once");
  expect(await statusSettled(a, uid, "ACKNOWLEDGED")).toBe("ACKNOWLEDGED");
  await Bun.sleep(2200);                               // past another lease: must not come back
  expect(await call(r, "check_messages")).toBe("No new messages.");
  await a.c.close(); await r.c.close();
}, 20000);

test("new server.ts against an OLD (v1) broker, no channel: every message in a burst reaches check_messages", async () => {
  const port = PORT + 1;
  const home = mkdtempSync(join(tmpdir(), "peers-e2e-v1-"));
  const v1env = { ...env, HOME: home, CLAUDE_PEERS_PORT: String(port), CLAUDE_PEERS_DB: join(home, "v1.db") };
  const old = Bun.spawn([process.execPath, join(ROOT, "broker.v1.legacy.ts")], { env: v1env, stdout: "ignore", stderr: "ignore" });
  for (let i = 0; i < 50; i++) { try { if ((await fetch(`http://127.0.0.1:${port}/health`)).ok) break; } catch { /* */ } await Bun.sleep(100); }
  const t = new StdioClientTransport({ command: process.execPath, args: [join(ROOT, "server.ts")], env: v1env, stderr: "ignore" });
  const c = new Client({ name: "e2e", version: "1" }, { capabilities: {} });
  await c.connect(t);
  const r: Sess = { c, t, pushes: [] };
  let myId = "";
  for (let i = 0; i < 50 && !myId; i++) {
    const peers = (await (await fetch(`http://127.0.0.1:${port}/list-peers`, { method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ scope: "machine", cwd: "/", git_root: null }) })).json()) as any[];
    myId = peers[0]?.id ?? ""; if (!myId) await Bun.sleep(100);
  }
  for (const m of ["one", "two", "three"]) await fetch(`http://127.0.0.1:${port}/send-message`, { method: "POST", headers: { "content-type": "application/json" },
    body: JSON.stringify({ from_id: "test", to_id: myId, text: m }) });
  await Bun.sleep(1500);                                // a background poller would have drained these by now
  const got = await call(r, "check_messages");
  for (const m of ["one", "two", "three"]) expect(got).toContain(m);
  await c.close(); old.kill();
}, 20000);

test("channel push opted in by env (Claude Code doesn't advertise the capability): pushed once, string metadata", async () => {
  const a = await session("sender8"), r = await session("worker8", { optIn: true });   // client advertises nothing
  await call(a, "send_message", { to_id: "name:worker8", message: "opt-in push" });
  for (let i = 0; i < 40 && r.pushes.length === 0; i++) await Bun.sleep(100);
  expect(r.pushes.map((p) => p.content)).toEqual(["opt-in push"]);
  expect(Object.values(r.pushes[0].meta).every((v) => typeof v === "string")).toBe(true);
  await a.c.close(); await r.c.close();
}, 20000);
