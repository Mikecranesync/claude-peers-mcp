# claude-peers protocol 2 — reliability upgrade candidate

Branch `candidate/reliability-v2` on `Mikecranesync/claude-peers-mcp`. Base: `ecfc92e` (what CHARLIE runs live;
BRAVO runs byte-identical `broker.ts`/`server.ts` as *uncommitted edits* on upstream `fc26491`; ALPHA was offline).
Version string: `2.0.0-rc6`, protocol 2. Status: **candidate — not deployed**. rc1 had an independent Codex review
(0 BLOCKER / 10 HIGH / 9 MEDIUM); rc2 fixed all 19 (§3b). The second review, of rc2, found 0 BLOCKER / 8 HIGH / 12 MEDIUM;
rc3 fixed all 8 HIGH and 10 of the 12 MEDIUM, and documented the other 2 as accepted risks (§3c). The third review, of rc3,
found 0 BLOCKER / 7 HIGH / 9 MEDIUM / 1 LOW; rc4 fixed all 7 HIGH, the LOW and 5 MEDIUM. The fourth review, of rc4 (asked for new issues only), found 0 BLOCKER / 3 HIGH /
5 MEDIUM / 1 LOW, all narrow; rc5 fixes all of them (§3e). Remaining risks are listed in §8.

| review | of | BLOCKER | HIGH | MEDIUM | LOW |
|---|---|---|---|---|---|
| 1 | rc1 | 0 | 10 | 9 | 0 |
| 2 | rc2 | 0 | 8 | 12 | 0 |
| 3 | rc3 | 0 | 7 | 9 | 1 |
| 4 | rc4 (new issues only) | 0 | 3 | 5 | 1 |
| 5 | rc5 (new issues only) | 0 | 3 | 4 | 1 |

## 1. What we run today (inventory, 2026-11-28)

| | CHARLIE | BRAVO | ALPHA |
|---|---|---|---|
| Claude Code | 2.1.332 | 2.1.332 | unreachable |
| Codex CLI | 0.171.0-alpha.13.2 (+ Desktop app-server, managed daemon `app-server --remote-control --listen unix://`) | 0.167.0 | — |
| claude-peers broker | `~/claude-peers-mcp` @ `ecfc92e`, launchd `com.factorylm.claude-peers-broker`, bun 1.4.0, binds 127.0.0.1 + 100.70.49.126:7899 | same code, uncommitted on `fc26491`, launchd same label, bind 100.86.236.11:7899 | listed as a sibling, unreachable |
| peer-hub | `~/.claude/peer-roster/peer-hub.py` (launchd `com.factorylm.peer-hub`, id `dq07ojsp`) | — | — |
| doorbell | launchd `com.factorylm.mira-doorbell` (600 s, only while `AWAY`), Desktop task `mira-coordination-doorbell` | none | — |
| MCP config | `~/.claude.json` + `~/.codex/config.toml` → `bun ~/claude-peers-mcp/server.ts`, port 7899 | same | — |

Upstream: `louislva/claude-peers-mcp` main is still `640183f` (Apr 2026) — **we are not behind upstream main**; our 4
commits (mesh, local bind, channel-less buffer) are ahead of it. The useful upstream work lives in **unmerged PRs**
(#82 *don't destroy undelivered messages when a peer restarts*, #69/#60/#25/#15 ack-based delivery, #41 auto
re-register, #58 orphan server exit, #34 SIGPIPE) and in the `hinescreative` fork (leases, claim fingerprints,
batched acks, redelivery dedupe, wake edge, Codex server). Neither is drop-in: hinescreative is a single central
broker (no local-first mesh, different identity model, 1,346-line broker). **This candidate ports the ideas, not the
code**, onto our mesh fork, keeping our mesh, bind and buffer fixes.

## 2. Defects found (proven, not inferred)

1. **Mail deleted when a recipient restarts.** `cleanStalePeers` runs `DELETE FROM messages WHERE to_id = ? AND delivered = 0`
   for every dead session. Any message sent to a session that restarts before reading it is gone, with `ok:true` to the sender.
2. **At-most-once reads.** `/poll-messages` marks rows delivered when it returns them. A server that crashes (or a client
   without channel support) between poll and hand-over loses the message.
3. **Own-node-qualified ids loop forever.** On BRAVO, 5 messages to `c3lv6a0e@bravo` sent *from* BRAVO sat in the outbox
   with ~2,500 retries each since 2026-11-27 14:24 (`node bravo not currently reachable`): the broker treats its own node as
   remote. This is the "reviewer is unreachable" incident of 2026-11-27. CHARLIE's outbox has 1 row to ALPHA at 196,171 attempts
   (no backoff, no expiry).
4. **No idempotency.** A retried send is delivered and executed twice.
5. **No local auth.** Any local process can poll another session's mailbox or send as it.
6. **Ids die with the process.** Every restart is a new id; mail to the old id is lost (the coordinator hit this 2026-11-28 01:33Z).
7. **Codex has no wake path** (MCP servers can't push into a Codex thread); idle Codex workers only see mail when nudged.
8. **Orphan MCP servers** (e.g. 19-day-old `server.ts` processes) never exit when their parent goes away.

## 3. What changed

Broker (`broker.ts`, protocol 2):
- **Durable mail.** A message is never deleted because its recipient died or unregistered. It is re-addressed to the
  recipient's stable **name** and waits for the next session holding that name. Mail for an unnamed dead session, or
  for a name nobody claims within the TTL (7 days), is **dead-lettered with a reason** (`/health`, `/message-status`). Nothing is silent.
- **Leased at-least-once delivery** (protocol-2 clients): poll **claims** with a lease (60 s); `/ack` confirms; unacked
  mail is redelivered; after 25 attempts it is dead-lettered. Every message has a global `msg_uid`; sends carry `client_msg_id`
  (idempotent retries, deduped per sender name).
- **States:** SENT → DELIVERED (claimed) → ACKNOWLEDGED → COMPLETED, or QUEUED_REMOTE / FORWARDED / DEAD (+reason).
  `/message-status` follows a forwarded message to the far node (`/mesh/status`).
- **Names.** `name:<slug>` or `name:<slug>@<node>`. Bound at `/register` (`name`) or from the role card already used by
  the fleet (`ROLE-CARD v1 | name=<slug> | …` in `set_summary`). A live holder keeps its name; a second claimant gets a
  `name_error` (409), so two sessions can't both take one role.
- **Per-peer tokens** for protocol-2 peers: mailbox reads, acks, completion and sending-as require the token issued at
  register. Protocol-1 (old `server.ts`) peers keep working unchanged; set `CLAUDE_PEERS_REQUIRE_TOKEN=1` once every
  session runs the new server.
- **Outbox:** exponential backoff (5 s → 10 min), immediate retry when a sibling comes back, idempotent mesh delivery
  (`origin` uid), TTL dead-letter. Own-node-qualified ids resolve locally.
- **Wake hook:** new mail for a name listed in `~/.claude-peers-wake.json` runs
  `codex queue --thread <uuid> --message "<fixed text>" [--resume]` — native Codex CLI (`codex queue`, v0.149+). The text is
  fixed and **content-free** (no message content enters the Codex turn), throttled per name (60 s), argv-only spawn (no shell).
- Schema migration is **additive** (new columns/tables only); v1 rows are kept (`delivered=1` → acknowledged).

Server (`server.ts`, protocol 2 client):
- registers protocol 2 with `CLAUDE_PEERS_NAME` (optional); claims a name from the role card;
- acks **after** hand-over (channel push to a channel-capable client, or `check_messages`), dedupes by `msg_uid`;
- idempotent send retries; re-registers (same name) if the broker forgot it; exits when its parent exits;
- new tools `message_status`, `complete_message`; `send_message` returns a `msg_uid`.
- `server.v1.legacy.ts` is the unchanged old server, kept for the compatibility test.

## 3b. rc2 — fixes for the independent review of rc1

| # | rc1 finding (severity) | rc2 fix | test |
|---|---|---|---|
| 1 | check_messages acked before the result reached the client (H) | ACK only after the result is returned and the request wasn't cancelled; otherwise the lease expires and the message comes back | e2e "claimed only by check_messages" |
| 2 | client_msg_id dedupe raced the remote await; origin differed per retry (H) | reserve the client id and persist the outbox row in one transaction **before** any I/O; one origin for every attempt; local insert + dedupe in one transaction | broker "concurrent sends" + harness S8 |
| 3 | push and check_messages could both hand over one message (H) | single hand-over owner per msg_uid (`inFlight`/`seen`); channel-less clients no longer claim in the background | e2e |
| 4 | v2 server on a v1 broker dropped all but one buffered message (H) | buffering removed; key = msg_uid or `v1:<row id>` | e2e "against an OLD broker" |
| 5 | crash mid-retirement stranded mail (H) | delete + re-address in one transaction; startup `reconcileOrphans()` | broker "stranded … repaired" |
| 6 | role change kept the old role's mail (H) | changing name releases old-role mail to that role, atomically | broker "changing role" |
| 7 | lost /register response wedged the session (H) | `instance_id` makes register idempotent; identity replaced only on success; recovery retries | broker "retried /register" |
| 8 | persisted own-node outbox rows stayed stuck after upgrade (H) | outbox rows for the own node are delivered locally (or dead-lettered with a reason) | broker "own-node outbox rows" (seeded v1 DB) |
| 9 | rollback could resurrect dead mail and expose token hashes (H) | `scripts/downgrade-prep.ts` + revised §7 | broker "rollback prep" |
| 10 | discovery sent the mesh bearer to any tailnet device (H, also in base) | credentials only to **configured** siblings; discovered addresses are reported in `/health` (`discovered_unenrolled`) | code review (no network test) |
| 11 | pid recycling (M) | protocol-2 peers also need a heartbeat within 5 min | — |
| 12 | role-card names not backfilled (M) | startup binds unambiguous role-card names | — |
| 13 | ack by row id after DB reset (M) | protocol-2 acks by msg_uid, only for rows *claimed* by the caller | harness |
| 14 | attempt cap bypassable; idle client burned attempts (M) | cap enforced in the claim query; no background claims for channel-less clients | broker "attempt cap" |
| 15 | outbox TTL / backoff reset / blanket 404 (M) | TTL checked before delivery; backoff reset when a sibling turns healthy; terminal only on explicit `recipient_not_found` (or v1 wording) | — |
| 16 | wake throttle dropped follow-ups; failed spawn consumed it (M) | coalesced follow-up at the end of the window if mail still waits; failed spawn resets; wake after adoption | broker "wake" (fake codex) |
| 17 | /message-status readable by anyone with a uid (M) | authenticated; only sender or recipient | broker + harness checks |
| 18 | `cli.ts send` broke (M) | CLI registers for the send | broker "cli.ts send" |
| 19 | claims broader than tests (M) | §4/§8 rewritten to state exactly what is measured | — |

7 of the 10 new broker tests fail on rc1 and pass on rc2. The other 3 cover new tooling (the downgrade script and the CLI fix) and
local idempotency, which rc1 already had.

## 3c. rc3 — fixes for the independent review of rc2

| rc2 finding | rc3 fix | regression test (fails on rc2) |
|---|---|---|
| H check_messages ACK raced the response write | ACK only once the transport has **written** the response (`AckingTransport`); on cancellation or a failed write, release the claim | — (needs a blocked transport; covered by construction) |
| H immediate send and background flusher could both deliver to a v1 sibling | one in-flight delivery per outbox row (`delivering`) | "burst to a v1 sibling" (race not deterministic: passes on rc2 too) |
| H idempotency key changed with role or re-registration | key = stable process `instance_id` | — |
| H a retried /register re-issued the id and stranded unnamed mail | same instance → **same peer id and mailbox**, new token | "retried /register … same id and mailbox" ✔ |
| H role change during a claimed hand-over → shown twice | claimed mail stays with the old holder until its ACK or lease expiry, then returns to the role; a peer only claims mail for its current role | "role change while a message is claimed" ✔ |
| H any local process could take an offline role | optional **role enrollment** (`~/.claude-peers-roles.json`, `CLAUDE_PEERS_ROLE_SECRET`) | "enrolled role … role secret" ✔ |
| H v1 recipient couldn't reply to a named v2 sender | reply address is id-qualified (v1-compatible) plus `from_name` for v2; v2 accepts `name:` forwarded by v1 | "mixed mesh … v1 reply comes back" ✔ |
| H rollback → re-upgrade replayed mail | migration marks every `delivered=1` row final | "rollback then re-upgrade" ✔ |
| M attempt/expiry/ack/complete edges | expired mail not claimable; outbox TTL sweep independent of backoff; atomic dead-letter; protocol-2 ACK by msg_uid only; complete only after claim/ack | harness + broker tests |
| M retry of a dead send reported success | the retry returns the recorded failure | "retry of a send that already failed" ✔ |
| M v1 role-card holder exited before upgrade | names of exited holders recovered before retirement | "pending mail of an exited role-card holder" ✔ |
| M wake on empty adoption / sync spawn failure | wake after adoption only if mail waits; sync failure clears throttle | wake test |
| M status for legacy callers | `/message-status` requires a protocol-2 session | status test |
| M two brokers on one DB | unique index on names; holder check + bind in one IMMEDIATE transaction | — |
| M seen-cache eviction could re-show unACKed mail | evict only entries whose ACK was confirmed | — |
| M pre-upgrade backup via `cp` | `sqlite3 .backup` (§6) | — |
| M re-upgrade locked healthy sessions out for ~5 min | a registration with cleared secrets may re-enroll | "rollback then re-upgrade" ✔ |

**Accepted risks (documented, not fixed):**
1. *PID start-time identity.* Liveness is pid plus a 5-minute heartbeat for protocol-2 sessions. A recycled pid can hold a
   stale **legacy** role until that session's process exits. This only applies during the compatibility window.
2. *Local trust boundary.* Tokens protect against mistakes and other tools, not against a hostile process running as the same OS
   user, which can read `~/.claude-peers.db` directly. Roles that matter (the coordinator) can be enrolled with a role secret.

## 3d. rc4 — fixes for the independent review of rc3

| rc3 finding | rc4 fix | test |
|---|---|---|
| H ACK before the stdout write completed | check_messages responses are written with the per-write callback; ACK only after it fires | — (construction) |
| H cancelled check_messages suppressed mail for the rest of the session | check cancellation before and after the poll; release on abort | — (construction) |
| H v1 sibling could get a row twice (stale row after the delivery guard) | re-read the row after taking the guard; forward + delete committed together | burst-to-v1 test |
| H exited v1 role-card holder's mail stranded when the successor was already running | that mail is re-addressed to the role and adopted by the live holder | "successor that is ALREADY running" ✔ |
| H re-upgrade let a stranger take over a live session by pid | secrets are parked in `peer_secrets_backup` (invisible to v1) and restored, so the "cleared credentials" path is gone | "rollback then re-upgrade" (hijack → 409) ✔ |
| H rollback with an undrained outbox could replay or strand mail | downgrade-prep refuses while the outbox has rows (unless `--force-undrained-outbox`) | "refuses while the outbox…" ✔ |
| H stalled hand-over past the lease after a role change | **accepted, documented**: lease is 60 s and a hand-over takes milliseconds; receivers must treat a repeated `msg_uid` as already seen | — |
| L sibling peer lists passed through every field | only public fields are kept | — |
| M zero-ACK batch became evictable | only confirmed ACKs are evictable | — |
| M unnamed session lost its mailbox after a heartbeat outage | the same process instance gets its mailbox back | "heartbeat outage" ✔ |
| M name address to a v1 sibling queued for 7 days | sent as `name:x` to v1 (rejected loudly); 400s carry `bad_request` | — |
| M a successor woke before old-role mail became claimable | the sweep wakes the role when it returns mail | — |
| M unreadable enrollment file dropped protection | fails closed (503 on bind) | "unreadable role enrollment file" ✔ |

## 3e. rc5 — fixes for the review of rc4

- H channel pushes ACKed before stdout finished → pushes now use the per-write callback as well.
- H cancellation during the response write still ACKed → the abort is recorded on the pending batch; the write path releases instead of ACKing.
- H crash between peer insert and mailbox transfer → one transaction, and a same-instance resume heals an interrupted transfer (test ✔).
- M enrollment read errors and invalid structure → fail closed; only a missing file means "no enrolled roles" (tests ✔).
- M re-upgrade with a pre-bound successor → departed legacy holders' mail is recovered regardless (covered by the backfill path).
- M first name-send to a v1 sibling looked queued → name sends always carry `name:<slug>` in `to_id`; v1 rejects loudly (test ✔).
- M status hidden from a re-registered sender → authorised by the stable process identity (test ✔).
- M a malformed wake config could fail a committed send → validated and isolated (test ✔).
- L test-count claims → corrected below.

## 3f. rc6 — fixes for the review of rc5

- H Claude Code (2.1.332) does not advertise `claude/channel` and rejects non-string channel metadata → push is **opt-in**
  (`CLAUDE_PEERS_CHANNEL=1` for a session launched with the channel enabled), and all metadata is sent as strings (e2e test ✔).
  Default for the fleet: mail is claimed by `check_messages`, which is how sessions read mail today (standing order + doorbell).
- H cancellation before the SDK writes stranded a batch → released immediately; mid-write cancellations are settled by the write path.
- H a refused v2 claimant's direct mail could move to the role holder after a restart → summary-based recovery is limited to legacy rows (test ✔).
- M a failed `codex queue` wake is retried after the window; expiring claims wake their holder.
- M forwarded-status lookups run in parallel with per-call bounds.
- M tests drop inherited `CLAUDE_PEERS_*` / `CODEX_*` variables from the calling shell.

## 4. Measurements (identical harness, CHARLIE, loopback-isolated brokers, failure injection)

`tests/harness/harness.py` — two meshed brokers (n1/n2) with throwaway HOME/DB, fake sessions, 15 scenarios, final
35 s sweep so late delivery isn't counted as loss.

| | baseline `ecfc92e` | candidate `2.0.0-rc1` |
|---|---|---|
| synthetic messages | 173 | 183 (+3 scenarios that only exist in protocol 2) |
| accepted by broker | 170 | 180 |
| **silent losses** | **30 (17.6 %)** | **0** |
| **duplicate executions** | **10** | **0** (10 redeliveries suppressed by the client in the lost-ack scenario) |
| explicit rejections (unknown recipient) | 3 | 3 |
| partition (far node down then back) p50 | 24.6 s | 1.4 s |
| cross-node normal p50 | delivered only after next 30 s sibling refresh | 0.32 s |
| security checks | 4/7 pass (mailbox readable and sender spoofable without auth) | 14/14 pass at rc2 and rc3 (adds: eviction by spoofed pid refused, status hidden from third parties, status requires auth) |

Per scenario (baseline → candidate): recipient restart 10 lost → 0; crash after poll 10 lost → 0; own-node id 5 stuck → 0;
remote recipient restart 5 lost → 0; retry 10 duplicates → 0; offline-by-name unsupported → 5/5; broker restart 0 → 0;
3 simultaneous senders 0 → 0; 3 concurrent pollers on one mailbox 0 dupes → 0.

Automated tests (`bun test tests/`): **36/36 pass** at rc6 (27 broker regression + 9 end-to-end; 34 at rc5, 29 at rc4, 25 at rc3, 18 at rc2) — 8 end-to-end (real `server.ts` processes over MCP stdio) + 10 broker
regression tests. End-to-end coverage: — sent→acknowledged→completed;
mail to a role survives the recipient restarting; channel push exactly once + ack; second live claimant refused;
unknown recipient fails loudly; **old v1 server.ts still works against the new broker**.

Codex wake (`tests/harness/codex_wake.py`, throwaway Codex thread, never a live worker): 3/3 trials woke the idle thread;
broker hook fired 0.26–1.0 s after send; Codex turn started 0.26–3.1 s; reply 1.5–4.6 s; the thread called
`check_messages` each time. `codex queue` talks to the local app-server daemon over a unix socket — no GitHub API use
(the account-wide counter moved by 7 during the 70 s window from other running workers).

## 5. Compatibility

- Old `server.ts` processes (every running Claude/Codex session until it restarts) work against the new broker with the
  old semantics (at-most-once, no token) — tested. They also gain durable mail (no deletion on restart).
- New `server.ts` against an **old** broker: registers, gets no token, logs a warning, and runs without acks — it degrades
  to v1 behaviour rather than failing. (Upgrade brokers first anyway.)
- Mixed mesh (one node v2, one v1): `/mesh/deliver` payload is a superset; v1 siblings ignore `origin`/`to_name`
  (name-addressed mail to a v1 node fails loudly with "not found"). Upgrade all nodes in one window.
- DB: additive migration; a v1 broker can still open a v2 DB (it ignores new columns), which is what makes rollback safe.
- peer-hub, `coord.py`, doorbell: unchanged API paths; `coord.py` keeps working as a protocol-1 client. (Moving `coord.py`
  to protocol 2 is a follow-up: it would gain acks + status.)

## 6. Rollout (needs Mike's yes — it restarts a live service)

Per node, CHARLIE then BRAVO (ALPHA when back), in a quiet minute:
1. WAL-consistent backup, then verify it: `sqlite3 ~/.claude-peers.db ".backup ~/.claude-peers.db.bak-$(date +%Y%m%d%H%M)"` and
   `sqlite3 <backup> "PRAGMA integrity_check"` → `ok`.
2. `cd ~/claude-peers-mcp && git fetch fork && git checkout <pinned sha>` (BRAVO first: `git stash` the uncommitted edits — they equal `ecfc92e`).
3. `launchctl kickstart -k gui/$UID/com.factorylm.claude-peers-broker` (broker restart; ~1 s; sessions retry).
4. Verify: `curl -s 127.0.0.1:7899/health` shows `"protocol":2`; `/health` on the sibling shows the other node; the stuck
   BRAVO outbox drains (its 5 rows resolve locally on first flush).
5. New sessions pick up the new `server.ts` automatically (same path); existing sessions keep the old one until they restart.
6. Optional, after a day with zero dead letters: add `~/.claude-peers-wake.json` names for Codex workers (thread uuids from
   the coordinator's board), then `CLAUDE_PEERS_REQUIRE_TOKEN=1` once `list-peers` shows no `legacy:true` sessions.

## 7. Rollback (revised in rc2)

1. Stop the broker: `launchctl bootout gui/$UID/com.factorylm.claude-peers-broker` (sessions keep retrying).
2. WAL-consistent snapshot: `sqlite3 ~/.claude-peers.db ".backup ~/.claude-peers.db.pre-rollback"`.
3. `bun scripts/downgrade-prep.ts ~/.claude-peers.db`. This marks final and dead mail delivered and clears token hashes. It reports
   in-flight mail (v1 will deliver it again), mail waiting for a name (v1 cannot route it: resend it by hand), and outbox rows.
4. `git checkout ecfc92e` (CHARLIE) / `git checkout fc26491 && git stash pop` (BRAVO), then `launchctl bootstrap …` the same plist.
5. Accept the downgrade: v1 has no tokens (any local process can read any mailbox again), at-most-once reads, and deletes mail
   for dead sessions. Writes made after step 2 are lost if you restore that snapshot instead.

### Old rollback note (rc1, superseded)

`git checkout ecfc92e` (CHARLIE) / `git checkout fc26491 && git stash pop` (BRAVO), then the same `kickstart -k`.
The v1 broker opens the v2 DB unchanged. Undelivered v2 mail stays readable (`delivered=0`, `to_id` set) except mail
waiting for a name (`to_id=''`), which a v1 broker can't route — check `/health` `waiting_for_name` is 0 before rolling
back, or restore the DB backup from step 1.

## 8. Limitations / not done

**Residual risks after three independent review rounds (rc4):**
- Stalled hand-over past a 60 s lease, after a role change, can let two sessions see one message (labelled as a redelivery; receivers
  must be idempotent by `msg_uid`).
- Two broker processes on one DB are prevented only by operations (one launchd job, one port), not by a DB lock.
- A slow sibling can delay outbox mail to other siblings (the flush is sequential); backoff resets on recovery at the 30 s refresh.
- PID start-time is not checked (legacy sessions during the compatibility window).
- Same-OS-user processes are inside the trust boundary (they can read the DB file); enroll important roles.
- The MCP cancellation and stdout-write paths are fixed by construction, but have no fault-injection test.

What the numbers do and don't cover: the harness drives the broker HTTP API with fake sessions (a sleep process plus a Python
client with its own dedupe). The e2e tests drive the real `server.ts`. Neither crashes a real Claude Code or Codex process mid
hand-over. Guarantee: **at-least-once to the session boundary** — a message can be shown twice only if a session dies after
hand-over and before its ACK, and the redelivery is labelled. With a **v1 sibling** in the mesh, cross-node retries are
at-least-once without dedupe (v1 ignores `origin`).


- **Claude idle wake:** sessions launched with channel support get an immediate push. Idle sessions *without* it still need
  the native Claude Code `ListAgents`/`SendMessage` doorbell (unchanged). Claude Code exports `CLAUDE_CODE_MESSAGING_SOCKET`
  to MCP servers, but its wire protocol is undocumented, so the candidate does not use it.
- **Codex Desktop-owned threads:** `codex queue` was measured on a thread run by the local app-server daemon. Whether a
  thread that is *open in the Codex Desktop app* picks up a queued message without `--resume` (and whether `--resume` would
  run it a second time in the daemon) was **not tested** — it needs one supervised test on a real worker before wake
  entries are added for Desktop threads.
- Codex sessions don't expose their thread id to MCP servers, so wake targets are a config file the coordinator keeps.
- `COMPLETED` is set only when the receiving agent calls `complete_message`; agents must be told to (rule update).
- ALPHA was offline: not inventoried, not tested.
- Cross-machine tests used two brokers on one host over loopback (the mesh code path is the same as over Tailscale).
