#!/usr/bin/env python3
"""Codex wake-up latency through the candidate broker's wake hook.

Isolated broker (port 17950, throwaway HOME/DB). A fake peer holds the name
`codex-wake-test`; the wake config maps that name to a THROWAWAY Codex thread
(created for this test, never a live worker). Each trial sends one message to
name:codex-wake-test and measures:
  t_hook   send → broker ran `codex queue` (broker log)
  t_turn   send → the Codex thread recorded a new user turn (rollout file grows)
  t_reply  send → the Codex thread produced its assistant reply
GitHub API usage is read before and after (gh api rate_limit; that call itself is free).
"""
import json, os, subprocess, sys, tempfile, time, glob
sys.path.insert(0, os.path.dirname(__file__))
from harness import http, BUN

THREAD = sys.argv[1]
IMPL = os.path.abspath(sys.argv[2])
TRIALS = int(sys.argv[3]) if len(sys.argv) > 3 else 3
PORT = 17950

def gh_used():
    try:
        out = subprocess.run(["gh", "api", "rate_limit", "--jq", ".resources.core.used"], capture_output=True, text=True, timeout=20)
        return int(out.stdout.strip())
    except Exception:
        return None

rollout = glob.glob(os.path.expanduser(f"~/.codex/sessions/**/*{THREAD}.jsonl"), recursive=True)[0]
home = tempfile.mkdtemp(prefix="peers-wake-")
json.dump({"codex-wake-test": {"kind": "codex", "thread": THREAD, "resume": True}}, open(f"{home}/.claude-peers-wake.json", "w"))
env = dict(os.environ, HOME=home, CODEX_HOME=os.environ.get("CODEX_HOME", os.path.expanduser("~/.codex")), CLAUDE_PEERS_PORT=str(PORT), CLAUDE_PEERS_DB=f"{home}/p.db", CLAUDE_PEERS_MESH="0",
           CLAUDE_PEERS_WAKE_THROTTLE_MS="1000", CLAUDE_PEERS_CODEX_BIN=subprocess.run(["which", "codex"], capture_output=True, text=True).stdout.strip())
logf = open(f"{home}/broker.log", "w")
broker = subprocess.Popen([BUN, f"{IMPL}/broker.ts"], env=env, stdout=logf, stderr=logf)
for _ in range(50):
    if http(PORT, "/health")[0] == 200: break
    time.sleep(0.1)

holder = subprocess.Popen(["sleep", "600"]); sender = subprocess.Popen(["sleep", "600"])
_, rh = http(PORT, "/register", {"pid": holder.pid, "cwd": "/tmp", "git_root": None, "tty": None, "summary": "", "protocol": 2, "name": "codex-wake-test"})
_, rs = http(PORT, "/register", {"pid": sender.pid, "cwd": "/tmp", "git_root": None, "tty": None, "summary": "", "protocol": 2, "name": "wake-sender"})

gh0 = gh_used()
trials = []
for i in range(TRIALS):
    lines0 = sum(1 for _ in open(rollout))
    loglen0 = os.path.getsize(f"{home}/broker.log")
    t0 = time.time()
    s, r = http(PORT, "/send-message", {"from_id": rs["id"], "token": rs["token"], "to_id": "name:codex-wake-test",
                                        "text": f"wake trial {i}", "client_msg_id": f"wake-{i}-{t0}"}, token=rs["token"])
    t_hook = t_turn = t_reply = None
    while time.time() - t0 < 90:
        if t_hook is None and "via codex queue" in open(f"{home}/broker.log").read()[loglen0:]:
            t_hook = time.time() - t0
        new = open(rollout).read().splitlines()[lines0:]
        if t_turn is None and any('"role":"user"' in l and "claude-peers" in l for l in new):
            t_turn = time.time() - t0
        if t_turn is not None and any('"type":"agent_message"' in l or ('"role":"assistant"' in l) for l in new):
            t_reply = time.time() - t0
            break
        time.sleep(0.25)
    trials.append({"trial": i, "send_ok": r.get("ok"), "t_hook_s": t_hook and round(t_hook, 2),
                   "t_turn_s": t_turn and round(t_turn, 2), "t_reply_s": t_reply and round(t_reply, 2)})
    print(trials[-1], flush=True)
    time.sleep(3)
gh1 = gh_used()
print(json.dumps({"thread": THREAD, "trials": trials, "github_api_calls_used_during_test": (gh1 - gh0) if gh0 is not None and gh1 is not None else None}))
broker.kill(); holder.kill(); sender.kill()
