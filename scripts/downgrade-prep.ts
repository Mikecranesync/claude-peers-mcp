#!/usr/bin/env bun
/**
 * Prepare a protocol-2 claude-peers database for rollback to the v1 broker (ecfc92e).
 *
 * Run with the broker STOPPED, on a WAL-consistent copy first:
 *   sqlite3 ~/.claude-peers.db ".backup /tmp/peers-rollback.db" && bun scripts/downgrade-prep.ts /tmp/peers-rollback.db
 * then, if the report is acceptable, on the real file (broker still stopped), then start the v1 broker.
 *
 * What it does (one transaction):
 *   - final mail (acknowledged / completed / dead) → delivered = 1, so v1 never shows it again;
 *   - clears token_hash / instance_hash, so v1's `SELECT * FROM peers` listings can't expose them
 *     (v1 does not enforce tokens anyway: this is the authentication downgrade);
 * What it reports and leaves alone:
 *   - claimed (in-flight) mail: v1 will deliver it again → possible replay (at-least-once);
 *   - mail waiting for a name (to_id = ''): v1 cannot route it → listed so an operator can resend it;
 *   - outbox rows: v1 retries them without backoff or expiry.
 */
import { Database } from "bun:sqlite";

const path = process.argv[2];
if (!path) { console.error("usage: bun scripts/downgrade-prep.ts <db>"); process.exit(2); }
const db = new Database(path);
const cols = (t: string) => (db.query(`PRAGMA table_info(${t})`).all() as { name: string }[]).map((c) => c.name);
if (!cols("messages").includes("status")) { console.log(JSON.stringify({ ok: true, note: "already a v1 database" })); process.exit(0); }

const report = db.transaction(() => {
  const outboxCount = (db.query(`SELECT COUNT(*) AS n FROM outbox`).get() as { n: number }).n;
  if (outboxCount > 0 && !process.argv.includes("--force-undrained-outbox")) {
    return { ok: false, refused: "outbox not drained", outbox_rows: db.query(`SELECT to_node, to_id, to_name, attempts, sent_at FROM outbox`).all(),
      hint: "let v2 deliver or dead-letter these first (or re-run with --force-undrained-outbox: v1 will retry them without names, origin or backoff)" };
  }
  const finalized = db.run(`UPDATE messages SET delivered = 1 WHERE status IN ('acked','completed','dead') AND delivered = 0`).changes;
  const peerCols = cols("peers");
  let tokens = 0;
  if (peerCols.includes("token_hash")) {
    // Park secrets where v1's SELECT * FROM peers can't see them; a v2 re-upgrade restores them.
    db.run(`CREATE TABLE IF NOT EXISTS peer_secrets_backup (peer_id TEXT PRIMARY KEY, token_hash TEXT, instance_hash TEXT)`);
    db.run(`INSERT OR REPLACE INTO peer_secrets_backup (peer_id, token_hash, instance_hash)
      SELECT id, token_hash, ${peerCols.includes("instance_hash") ? "instance_hash" : "NULL"} FROM peers WHERE token_hash IS NOT NULL`);
    tokens = db.run(`UPDATE peers SET token_hash = NULL${peerCols.includes("instance_hash") ? ", instance_hash = NULL" : ""}`).changes;
  }
  const inFlight = db.query(`SELECT msg_uid, to_id, sent_at FROM messages WHERE status = 'claimed'`).all();
  const waitingForName = db.query(`SELECT msg_uid, to_name, from_id, sent_at FROM messages WHERE status IN ('queued','claimed') AND to_id = ''`).all();
  const outbox = db.query(`SELECT to_node, to_id, attempts, sent_at FROM outbox`).all();
  return { ok: true, finalized_marked_delivered: finalized, peer_secrets_cleared: tokens,
    in_flight_will_redeliver: inFlight.length, waiting_for_name_unroutable_in_v1: waitingForName, outbox_rows: outbox };
})();
console.log(JSON.stringify(report, null, 1));
if (!(report as any).ok) process.exit(1);
