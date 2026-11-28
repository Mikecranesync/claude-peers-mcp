#!/usr/bin/env python3
"""claude-peers reliability harness.

Starts two isolated brokers (nodes n1, n2) from a given implementation dir on
loopback ports with throwaway HOME/DB, meshes them with a test secret, and runs
synthetic scenarios with failure injection. It never touches the live broker
(127.0.0.1:7899) or ~/.claude-peers.db.

Message states recorded per message:
  SENT          broker accepted the send (ok:true)
  DELIVERED     the recipient's poll returned it (claimed)
  ACKNOWLEDGED  recipient acked it (protocol 2 only; protocol 1 = implicit at poll)
  COMPLETED     recipient marked it done (protocol 2 /complete)
A SILENT LOSS is a message the broker accepted (ok:true) that the intended
recipient never received by the end of the scenario and that no status call
reports as failed/dead-lettered.
"""
import argparse, json, os, shutil, signal, subprocess, sys, tempfile, threading, time, uuid
import urllib.request, urllib.error

SECRET = "harness-secret-0123456789abcdef"
BUN = shutil.which("bun") or os.path.expanduser("~/.bun/bin/bun")


def http(port, path, body=None, token=None, timeout=5):
    url = f"http://127.0.0.1:{port}{path}"
    data = None if body is None else json.dumps(body).encode()
    h = {"content-type": "application/json"}
    if token:
        h["authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, data=data, headers=h, method="GET" if body is None else "POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read() or b"{}")
        except Exception:
            return e.code, {}
    except Exception as e:
        return 0, {"error": str(e)}


class Broker:
    def __init__(self, impl, node, port, sibling_port, env_extra):
        self.impl, self.node, self.port, self.sib = impl, node, port, sibling_port
        self.home = tempfile.mkdtemp(prefix=f"peers-{node}-")
        self.env_extra = env_extra
        with open(os.path.join(self.home, ".claude-peers-mesh.json"), "w") as f:
            json.dump({"enabled": True, "node": node, "secret": SECRET, "bind": "127.0.0.1",
                       "port": port, "siblings": [f"127.0.0.1:{sibling_port}"], "discovery": False}, f)
        self.proc = None

    def start(self):
        env = dict(os.environ, HOME=self.home, CLAUDE_PEERS_PORT=str(self.port),
                   CLAUDE_PEERS_DB=os.path.join(self.home, "peers.db"))
        env.pop("CLAUDE_PEERS_SECRET", None)
        env.update(self.env_extra)
        log = open(os.path.join(self.home, "broker.log"), "a")
        self.proc = subprocess.Popen([BUN, os.path.join(self.impl, "broker.ts")], env=env,
                                     stdout=log, stderr=log, start_new_session=True)
        for _ in range(100):
            s, b = http(self.port, "/health")
            if s == 200:
                return b
            time.sleep(0.1)
        raise RuntimeError(f"broker {self.node} did not start; see {self.home}/broker.log")

    def kill(self, sig=signal.SIGKILL):
        if self.proc and self.proc.poll() is None:
            os.killpg(self.proc.pid, sig)
            self.proc.wait(5)

    def restart(self):
        self.kill()
        return self.start()


class Peer:
    """A fake session: a sleep process for liveness plus a broker registration."""
    def __init__(self, broker, name, proto):
        self.b, self.name, self.proto = broker, name, proto
        self.proc = subprocess.Popen(["sleep", "3600"])
        self.seen = {}        # token -> count (after client dedupe)
        self.raw = {}         # token -> count (raw broker returns)
        self.seen_ids = set()
        self.register()

    def register(self):
        body = {"pid": self.proc.pid, "cwd": "/tmp/harness", "git_root": None, "tty": None,
                "summary": f"harness {self.name}"}
        if self.proto >= 2:
            body.update({"protocol": 2, "name": self.name})
        s, r = http(self.b.port, "/register", body)
        assert s == 200, (s, r)
        self.last_reg = r
        self.id, self.token = r["id"], r.get("token")
        return r

    def die(self):
        self.proc.kill(); self.proc.wait()

    def restart(self):
        """Session restart: new process, re-register (same name under protocol 2)."""
        self.die()
        self.proc = subprocess.Popen(["sleep", "3600"])
        return self.register()

    def poll(self, crash=False, received_at=None):
        body = {"id": self.id}
        if self.proto >= 2:
            body["token"] = self.token
        s, r = http(self.b.port, "/poll-messages", body, token=self.token)
        msgs = r.get("messages", []) if s == 200 else []
        if crash:
            return msgs  # client crashed before handling/acking
        ack = []
        for m in msgs:
            tok = extract(m.get("text", ""))
            self.raw[tok] = self.raw.get(tok, 0) + 1
            key = m.get("msg_uid") or m.get("id")
            if self.proto >= 2 and key in self.seen_ids:
                ack.append(m.get("msg_uid") or m["id"]); continue          # client-side dedupe
            self.seen_ids.add(key)
            self.seen[tok] = self.seen.get(tok, 0) + 1
            if received_at is not None and tok not in received_at:
                received_at[tok] = time.time()
            ack.append(m.get("msg_uid") or m["id"])
        if self.proto >= 2 and ack:
            http(self.b.port, "/ack", {"id": self.id, "token": self.token, "msg_ids": ack}, token=self.token)
        return msgs

    def stop(self):
        try: self.die()
        except Exception: pass


import re
_TOK = re.compile(r"HX-[A-Za-z0-9]+")


def extract(text):
    m = _TOK.search(text)
    return m.group(0) if m else text[:15]


class Run:
    def __init__(self, impl, label, lease_ms):
        self.impl, self.label = impl, label
        env = {"CLAUDE_PEERS_LEASE_MS": str(lease_ms), "CLAUDE_PEERS_STALE_MS": "2000",
               "CLAUDE_PEERS_OUTBOX_MIN_MS": "500", "CLAUDE_PEERS_WAKE": "0"}
        self.n1 = Broker(impl, "n1", 17801, 17802, env)
        self.n2 = Broker(impl, "n2", 17802, 17801, env)
        h = self.n1.start(); self.n2.start()
        self.proto = int(h.get("protocol", 1))
        self.results, self.checks, self.peers, self.pending = [], [], [], []

    def peer(self, broker, name):
        p = Peer(broker, name, self.proto); self.peers.append(p); return p

    def send(self, broker, frm, to, tok, client_id=None, extra=""):
        body = {"from_id": frm.id, "to_id": to, "text": f"{tok} {extra}"}
        if self.proto >= 2:
            body.update({"token": frm.token, "client_msg_id": client_id or tok})
        t0 = time.time()
        s, r = http(broker.port, "/send-message", body, token=frm.token)
        return {"tok": tok, "t0": t0, "http": s, "ok": bool(r.get("ok")), "error": r.get("error"), "frm": frm,
                "msg_id": r.get("msg_id"), "queued": r.get("queued", False)}

    def drain(self, peer, received_at, seconds, until=None):
        end = time.time() + seconds
        while time.time() < end:
            peer.poll(received_at=received_at)
            if until and until():
                break
            time.sleep(0.15)

    def record(self, scenario, sends, receiver, received_at, expect_delivery=True, note=""):
        self.pending.append((scenario, sends, receiver, received_at, expect_delivery))
        return []

    def finalize(self, grace_s=35):
        """Final sweep: drain every receiver for grace_s so slow retries count as late, not lost."""
        receivers = []
        for _, _, rcv, ra, _ in self.pending:
            if all(rcv is not r for r, _ in receivers):
                receivers.append((rcv, ra))
        end = time.time() + grace_s
        while time.time() < end:
            for rcv, _ in receivers:
                # each receiver's per-scenario received_at dicts all get filled below
                merged = {}
                rcv.poll(received_at=merged)
                for sc, sends, r2, ra, _ in self.pending:
                    if r2 is rcv:
                        mine = {s["tok"] for s in sends}
                        for tok, t in merged.items():
                            if tok in mine and tok not in ra:
                                ra[tok] = t
            time.sleep(0.5)
        for args in self.pending:
            self._record(*args)

    def _record(self, scenario, sends, receiver, received_at, expect_delivery=True):
        rows = []
        for s in sends:
            tok = s["tok"]
            got = receiver.seen.get(tok, 0)
            raw = receiver.raw.get(tok, 0)
            lat = (received_at[tok] - s["t0"]) * 1000 if tok in received_at else None
            status = None
            if self.proto >= 2 and s.get("msg_id") is not None:
                f = s["frm"]
                st, sr = http(f.b.port, "/message-status", {"id": f.id, "token": f.token, "msg_ids": [s["msg_id"]]}, token=f.token)
                status = (sr.get("statuses") or [{}])[0].get("status") if st == 200 else None
            silent = s["ok"] and got == 0 and expect_delivery and status not in ("dead", "failed")
            rows.append({"scenario": scenario, "tok": tok, "sent": s["ok"], "explicit_error": s["error"],
                         "delivered": got > 0, "raw_returns": raw, "executions": got,
                         "duplicate_raw": max(0, raw - 1), "duplicate_exec": max(0, got - 1),
                         "latency_ms": lat, "broker_status": status, "silent_loss": silent})
        self.results += rows
        return rows

    def stop(self):
        for p in self.peers: p.stop()
        self.n1.kill(); self.n2.kill()


def toks(prefix, n):
    return [f"HX-{prefix}{uuid.uuid4().hex[:10]}"[:15] for _ in range(n)]


def scenarios(R):
    out = {}
    A = R.peer(R.n1, "sender-a"); B = R.peer(R.n1, "worker-b"); C = R.peer(R.n2, "worker-c")
    D = R.peer(R.n1, "sender-d"); E = R.peer(R.n1, "sender-e")

    # S1 local basic, receiver busy (polls only after all sends)
    ra = {}; sends = [R.send(R.n1, A, B.id, t) for t in toks("a", 30)]
    R.drain(B, ra, 3, until=lambda: len(ra) >= 30)
    out["S1_local_basic"] = R.record("S1_local_basic", sends, B, ra)

    # S2 simultaneous sends from 3 senders
    ra = {}; sends = []; lock = threading.Lock()
    def burst(frm, pre):
        for t in toks(pre, 10):
            r = R.send(R.n1, frm, B.id, t)
            with lock: sends.append(r)
    th = [threading.Thread(target=burst, args=(p, x)) for p, x in ((A, "b"), (D, "c"), (E, "d"))]
    [t.start() for t in th]
    poller_stop = time.time() + 4
    while any(t.is_alive() for t in th) or time.time() < poller_stop:
        B.poll(received_at=ra); time.sleep(0.05)
        if len(ra) >= 30 and not any(t.is_alive() for t in th): break
    [t.join() for t in th]
    out["S2_concurrent"] = R.record("S2_concurrent", sends, B, ra)

    # S3 cross-node delivery n1 -> n2
    ra = {}; sends = [R.send(R.n1, A, f"{C.id}@n2", t) for t in toks("e", 20)]
    R.drain(C, ra, 5, until=lambda: len(ra) >= 20)
    out["S3_cross_node"] = R.record("S3_cross_node", sends, C, ra)

    # S4 cross-node with partition: n2 down during sends, back up after
    R.n2.kill()
    ra = {}; sends = [R.send(R.n1, A, f"{C.id}@n2", t) for t in toks("f", 10)]
    time.sleep(1); R.n2.start()
    R.drain(C, ra, 45, until=lambda: len(ra) >= 10)
    out["S4_partition"] = R.record("S4_partition", sends, C, ra)

    # S5 recipient session restarts before reading (agent restart)
    ra = {}; sends = [R.send(R.n1, A, B.id, t) for t in toks("g", 10)]
    B.die(); time.sleep(3.5)
    # trigger stale cleanup paths
    http(R.n1.port, "/list-peers", {"scope": "machine", "cwd": "/tmp", "git_root": None})
    time.sleep(32 if R.proto < 2 else 3)
    B.proc = subprocess.Popen(["sleep", "3600"]); B.register()
    R.drain(B, ra, 3, until=lambda: len(ra) >= 10)
    out["S5_recipient_restart"] = R.record("S5_recipient_restart", sends, B, ra)

    # S6 recipient crashes after poll, before handling
    ra = {}; sends = [R.send(R.n1, A, B.id, t) for t in toks("h", 10)]
    B.poll(crash=True)
    time.sleep(2.5)  # > test lease
    R.drain(B, ra, 3, until=lambda: len(ra) >= 10)
    out["S6_crash_after_poll"] = R.record("S6_crash_after_poll", sends, B, ra)

    # S7 broker restart with undelivered mail
    ra = {}; sends = [R.send(R.n1, A, B.id, t) for t in toks("i", 10)]
    R.n1.restart()
    R.drain(B, ra, 3, until=lambda: len(ra) >= 10)
    out["S7_broker_restart"] = R.record("S7_broker_restart", sends, B, ra)

    # S8 sender retries every send once (lost response) with same client id
    ra = {}; sends = []
    for t in toks("j", 10):
        r1 = R.send(R.n1, A, B.id, t, client_id=t); R.send(R.n1, A, B.id, t, client_id=t)
        sends.append(r1)
    R.drain(B, ra, 2)
    out["S8_retry_dedupe"] = R.record("S8_retry_dedupe", sends, B, ra)

    # S9 send to own-node-qualified id (the BRAVO stuck-outbox bug)
    ra = {}; sends = [R.send(R.n1, A, f"{B.id}@n1", t) for t in toks("k", 5)]
    R.drain(B, ra, 3, until=lambda: len(ra) >= 5)
    out["S9_self_qualified"] = R.record("S9_self_qualified", sends, B, ra)

    # S10 unknown recipient must fail loudly
    sends = [R.send(R.n1, A, "zzzzzzzz", t) for t in toks("l", 3)]
    rows = R.record("S10_unknown", sends, B, {}, expect_delivery=False)
    out["S10_unknown"] = rows
    R.checks.append({"check": "unknown_recipient_rejected", "pass": all(not s["ok"] and s["error"] for s in sends)})

    # S11 offline recipient addressed by stable name, registers later
    ra = {}
    if R.proto >= 2:
        sends = [R.send(R.n1, A, "name:late-worker", t) for t in toks("m", 5)]
        L = R.peer(R.n1, "late-worker")
        R.drain(L, ra, 3, until=lambda: len(ra) >= 5)
        out["S11_offline_by_name"] = R.record("S11_offline_by_name", sends, L, ra)
    else:
        sends = [R.send(R.n1, A, "late-worker", t) for t in toks("m", 5)]
        R.checks.append({"check": "offline_by_name_supported", "pass": False,
                         "detail": "protocol 1 has no name addressing; sends rejected: " +
                         str(sum(1 for s in sends if not s["ok"]))})

    # S12 cross-node with recipient restart on the far node
    ra = {}; sends = [R.send(R.n1, A, f"{C.id}@n2", t) for t in toks("n", 5)]
    time.sleep(0.5)
    C.die(); time.sleep(3.5)
    http(R.n2.port, "/list-peers", {"scope": "machine", "cwd": "/tmp", "git_root": None})
    time.sleep(32 if R.proto < 2 else 3)
    C.proc = subprocess.Popen(["sleep", "3600"]); C.register()
    R.drain(C, ra, 3, until=lambda: len(ra) >= 5)
    out["S12_remote_restart"] = R.record("S12_remote_restart", sends, C, ra)

    # S13 receiver handled the mail but its ack was lost → redelivery must not re-execute
    ra = {}; sends = [R.send(R.n1, A, B.id, t) for t in toks("o", 10)]
    if R.proto >= 2:
        s_, r_ = http(R.n1.port, "/poll-messages", {"id": B.id, "token": B.token}, token=B.token)
        for m in r_.get("messages", []):              # process without acking
            tok = extract(m["text"]); B.raw[tok] = B.raw.get(tok, 0) + 1
            B.seen_ids.add(m.get("msg_uid")); B.seen[tok] = B.seen.get(tok, 0) + 1; ra.setdefault(tok, time.time())
        time.sleep(2.5)
    R.drain(B, ra, 3)
    out["S13_lost_ack"] = R.record("S13_lost_ack", sends, B, ra)

    # S14 two pollers on one mailbox at once (duplicated session / two server processes)
    ra = {}; sends = [R.send(R.n1, A, B.id, t) for t in toks("p", 20)]
    stop = time.time() + 3
    def poller():
        while time.time() < stop:
            B.poll(received_at=ra); time.sleep(0.01)
    ths = [threading.Thread(target=poller) for _ in range(3)]
    [t.start() for t in ths]; [t.join() for t in ths]
    out["S14_concurrent_pollers"] = R.record("S14_concurrent_pollers", sends, B, ra)

    # S15 a legacy (protocol-1, old server.ts) client against this broker
    if R.proto >= 2:
        Lg = Peer(R.n1, "legacy-x", 1); R.peers.append(Lg)
        ra = {}; sends = [R.send(R.n1, A, Lg.id, t) for t in toks("q", 5)]
        R.drain(Lg, ra, 2, until=lambda: len(ra) >= 5)
        out["S15_legacy_client"] = R.record("S15_legacy_client", sends, Lg, ra)
        s_, r_ = http(R.n1.port, "/send-message", {"from_id": Lg.id, "to_id": A.id, "text": "HX-legacyreply1"})
        R.checks.append({"check": "legacy_client_can_send", "pass": bool(r_.get("ok")), "http": s_})
        # conflicting assignment: a second live session claims an existing live name
        X = Peer(R.n1, "worker-b", 2); R.peers.append(X)
        rr = X.last_reg
        R.checks.append({"check": "duplicate_live_name_refused", "pass": rr.get("name") is None and "held" in (rr.get("name_error") or ""),
                         "detail": rr.get("name_error")})
        # completion state is visible to the sender
        r1 = R.send(R.n1, A, B.id, "HX-complete0001")
        _, pr = http(R.n1.port, "/poll-messages", {"id": B.id, "token": B.token}, token=B.token)
        mids = [m["id"] for m in pr.get("messages", []) if "HX-complete0001" in m["text"]]
        uids = [m["msg_uid"] for m in pr.get("messages", []) if "HX-complete0001" in m["text"]]
        http(R.n1.port, "/ack", {"id": B.id, "token": B.token, "msg_ids": uids}, token=B.token)
        st1 = http(R.n1.port, "/message-status", {"id": A.id, "token": A.token, "msg_ids": [r1["msg_id"]]}, token=A.token)[1]["statuses"][0]["status"]
        http(R.n1.port, "/complete", {"id": B.id, "token": B.token, "msg_id": mids[0] if mids else -1, "note": "done"}, token=B.token)
        st2 = http(R.n1.port, "/message-status", {"id": A.id, "token": A.token, "msg_ids": [r1["msg_id"]]}, token=A.token)[1]["statuses"][0]["status"]
        R.checks.append({"check": "states_ack_then_complete", "pass": (st1, st2) == ("acknowledged", "completed"), "detail": [st1, st2]})
        # cross-node status
        r2 = R.send(R.n1, A, f"{C.id}@n2", "HX-xstatus00001")
        st3 = http(R.n1.port, "/message-status", {"id": A.id, "token": A.token, "msg_ids": [r2["msg_id"]]}, token=A.token)[1]["statuses"][0]["status"]
        R.checks.append({"check": "cross_node_status_visible", "pass": st3 in ("sent", "delivered", "acknowledged"), "detail": st3})
        # dead-letter is explicit: unknown remote recipient
        r3 = R.send(R.n1, A, "nosuchid@n2", "HX-deadletter01")
        R.checks.append({"check": "unknown_remote_rejected_loudly", "pass": not r3["ok"] and bool(r3["error"]), "detail": r3["error"]})

    # Security checks
    s, _ = http(R.n1.port, "/mesh/deliver", {"from_id": "x", "to_id": B.id, "text": "HX-evil0000000"})
    R.checks.append({"check": "mesh_requires_secret", "pass": s in (401, 403), "http": s})
    s, _ = http(R.n1.port, "/mesh/deliver", {"from_id": "x", "to_id": B.id, "text": "HX-evil1111111"}, token="wrong" * 8)
    R.checks.append({"check": "mesh_rejects_wrong_secret", "pass": s in (401, 403), "http": s})
    R.send(R.n1, A, B.id, "HX-steal0000000")
    s, r = http(R.n1.port, "/poll-messages", {"id": B.id})   # no token: impersonation attempt
    stolen = any("HX-steal" in m.get("text", "") for m in r.get("messages", []))
    R.checks.append({"check": "mailbox_read_requires_peer_token", "pass": not stolen, "http": s})
    s, r = http(R.n1.port, "/send-message", {"from_id": B.id, "to_id": A.id, "text": "HX-spoof0000000"})
    R.checks.append({"check": "send_as_other_peer_rejected", "pass": not r.get("ok"), "http": s})

    if R.proto >= 2:
        s, r = http(R.n1.port, "/register", {"pid": B.proc.pid, "cwd": "/tmp", "git_root": None, "tty": None,
                                            "summary": "", "protocol": 2, "name": "worker-b"})
        tok = "HX-afterspoof01"; R.send(R.n1, A, "name:worker-b", tok)
        got = any(tok in m.get("text", "") for m in B.poll())
        R.checks.append({"check": "evict_by_pid_spoof_refused", "pass": s == 409 and got, "http": s})

    if R.proto >= 2:
        rr = R.send(R.n1, A, B.id, "HX-private00001")
        s_, sr = http(R.n1.port, "/message-status", {"id": E.id, "token": E.token, "msg_ids": [rr["msg_id"]]}, token=E.token)
        R.checks.append({"check": "status_hidden_from_third_party", "pass": (sr.get("statuses") or [{}])[0].get("status") == "unknown"})
        s_, sr = http(R.n1.port, "/message-status", {"msg_ids": [rr["msg_id"]]})
        R.checks.append({"check": "status_requires_auth", "pass": s_ in (403, 404), "http": s_})

    # Stale peer detection
    D.die(); time.sleep(3.5)
    _, peers = http(R.n1.port, "/list-peers", {"scope": "machine", "cwd": "/tmp", "git_root": None})
    ids = [p.get("id") for p in (peers if isinstance(peers, list) else peers.get("peers", []))]
    R.checks.append({"check": "stale_peer_hidden", "pass": D.id not in ids})
    return out


def summarize(R, wall):
    rows = R.results
    def agg(rs):
        lat = sorted(x["latency_ms"] for x in rs if x["latency_ms"] is not None)
        pct = lambda q: round(lat[min(len(lat) - 1, int(q * len(lat)))], 1) if lat else None
        return {"messages": len(rs), "sent_ok": sum(x["sent"] for x in rs),
                "delivered": sum(x["delivered"] for x in rs),
                "silent_losses": sum(x["silent_loss"] for x in rs),
                "explicit_errors": sum(1 for x in rs if x["explicit_error"]),
                "duplicate_raw": sum(x["duplicate_raw"] for x in rs),
                "duplicate_exec": sum(x["duplicate_exec"] for x in rs),
                "p50_ms": pct(.5), "p95_ms": pct(.95), "max_ms": pct(1.0)}
    by = {}
    for x in rows: by.setdefault(x["scenario"], []).append(x)
    return {"label": R.label, "impl": R.impl, "protocol": R.proto, "wall_s": round(wall, 1),
            "total": agg(rows), "by_scenario": {k: agg(v) for k, v in by.items()}, "checks": R.checks}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--impl", required=True); ap.add_argument("--label", required=True)
    ap.add_argument("--out", required=True); ap.add_argument("--lease-ms", type=int, default=1500)
    a = ap.parse_args()
    t0 = time.time(); R = Run(os.path.abspath(a.impl), a.label, a.lease_ms)
    try:
        scenarios(R)
        R.finalize()
    finally:
        R.stop()
    summ = summarize(R, time.time() - t0)
    json.dump({"summary": summ, "rows": R.results}, open(a.out, "w"), indent=1)
    print(json.dumps(summ, indent=1))
