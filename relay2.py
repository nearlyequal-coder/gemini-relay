#!/usr/bin/env python3
"""gemini-relay v2: HTTP mailbox (serve) + agy runner (worker).

One file, two roles, stdlib only.
  relay2.py serve  [--data DIR] [--host H] [--port P]
  relay2.py worker [--base URL] [--data-none]   (needs RELAY_TOKEN)
  relay2.py run    [--data DIR] ...            (serve + worker, one machine)

Design: DESIGN.md (v2 section). The serve process is the single writer of
all session files; state.json is the source of truth. Muse talks to serve
with single curl requests; long-polling via GET status?wait=25.
"""
import argparse
import difflib
import hashlib
import hmac
import json
import os
import re
import secrets
import subprocess
import sys
import threading
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

JST = timezone(timedelta(hours=9))
SID_RE = re.compile(r"^[A-Za-z0-9_-]{4,64}$")
MAX_BODY = 512 * 1024
TERMINAL = {"COMPLETED", "NEED_HUMAN", "LIMIT_REACHED", "STAGNATED",
            "ABORTED", "EXPIRED", "ERROR"}


def now_iso():
    return datetime.now(JST).isoformat(timespec="seconds")


def now_ts():
    return datetime.now(JST).timestamp()


# ---------------------------------------------------------------- store
class Store:
    """All session state lives under <data>/sessions/<sid>/. Serve only."""

    def __init__(self, data_dir):
        self.data_dir = data_dir
        self.root = os.path.join(data_dir, "sessions")
        os.makedirs(self.root, exist_ok=True)
        self.cond = threading.Condition()
        self.locks = {}

    def _lock(self, sid):
        with self.cond:
            return self.locks.setdefault(sid, threading.Lock())

    def sdir(self, sid):
        return os.path.join(self.root, sid)

    def _atomic(self, path, data):
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)

    def _read_state(self, sid):
        p = os.path.join(self.sdir(sid), "state.json")
        if not os.path.exists(p):
            return None
        with open(p, encoding="utf-8") as f:
            return json.load(f)

    def _write_state(self, sid, state):
        self._atomic(os.path.join(self.sdir(sid), "state.json"),
                     json.dumps(state, ensure_ascii=False, indent=2) + "\n")

    def _touch(self, sid, state):
        """Persist + wake long-pollers. Caller holds the session lock."""
        self._write_state(sid, state)
        with self.cond:
            self.cond.notify_all()

    # -- lifecycle ------------------------------------------------------
    def create(self, sid, brief, max_turns, ttl_sec):
        if not SID_RE.match(sid or ""):
            return None, "bad session_id"
        with self._lock(sid):
            if os.path.exists(self.sdir(sid)):
                return None, "exists"
            os.makedirs(self.sdir(sid))
            self._atomic(os.path.join(self.sdir(sid), "000_brief.md"),
                         brief.rstrip() + "\n")
            st = {"session_id": sid, "status": "WAITING_GEMINI",
                  "max_turns": max_turns, "current_turn": 0,
                  "next_expected_turn": 1, "next_actor": "gemini",
                  "lease_until": None, "stop_reason": None,
                  "created_at": now_iso(),
                  "expires_at": datetime.fromtimestamp(
                      now_ts() + ttl_sec, JST).isoformat(timespec="seconds"),
                  "turns": []}
            self._touch(sid, st)
            return st, None

    def get(self, sid):
        if not SID_RE.match(sid or ""):
            return None
        with self._lock(sid):
            st = self._read_state(sid)
            if st is None:
                return None
            self._reap(sid, st)
            return st

    def _reap(self, sid, st):
        """Lease expiry + absolute TTL. Caller holds the session lock."""
        changed = False
        if st["status"] == "RUNNING_GEMINI" and st.get("lease_until"):
            if now_ts() > st["lease_until"]:
                st["status"] = "WAITING_GEMINI"
                st["lease_until"] = None
                changed = True
        if st["status"] not in TERMINAL:
            exp = datetime.fromisoformat(st["expires_at"]).timestamp()
            if now_ts() > exp:
                st["status"] = "EXPIRED"
                st["stop_reason"] = "ttl"
                changed = True
                self._summary(sid, st)
        if changed:
            self._touch(sid, st)

    def claim(self, sid, lease_sec):
        with self._lock(sid):
            st = self._read_state(sid)
            if st is None:
                return None, 404
            self._reap(sid, st)
            if st["status"] != "WAITING_GEMINI":
                return None, 409
            st["status"] = "RUNNING_GEMINI"
            st["lease_until"] = now_ts() + lease_sec
            self._touch(sid, st)
            return st, 200

    @staticmethod
    def _signal(text):
        lines = [ln.strip() for ln in text.strip().splitlines() if ln.strip()]
        if not lines:
            return None
        if lines[-1] == "[DONE]":
            return "DONE"
        if lines[-1] == "[NEED_HUMAN]":
            return "NEED_HUMAN"
        return None

    def post_turn(self, sid, turn_number, actor, content, idem_key):
        with self._lock(sid):
            st = self._read_state(sid)
            if st is None:
                return None, 404, "no session"
            self._reap(sid, st)
            sha = hashlib.sha256(content.encode("utf-8")).hexdigest()
            for t in st["turns"]:
                if t["turn"] == turn_number:
                    if t["sha256"] == sha and t["actor"] == actor:
                        return st, 200, "duplicate-ok"
                    return None, 409, "turn exists with different content"
            if st["status"] in TERMINAL:
                return None, 409, f"terminal: {st['status']}"
            if turn_number != st["next_expected_turn"]:
                return None, 409, "wrong turn_number"
            if actor != st["next_actor"]:
                return None, 409, "wrong actor"
            if actor == "gemini" and st["status"] != "RUNNING_GEMINI":
                return None, 409, "gemini turn requires claim"
            fname = f"{turn_number:03d}_{actor}.md"
            self._atomic(os.path.join(self.sdir(sid), fname),
                         content.rstrip() + "\n")
            sig = self._signal(content)
            st["turns"].append(
                {"turn": turn_number, "actor": actor, "file": fname,
                 "idempotency_key": idem_key or f"{sid}:{turn_number}:{actor}",
                 "sha256": sha, "signal": sig, "created_at": now_iso()})
            st["current_turn"] = turn_number
            st["lease_until"] = None
            # stop conditions, judged centrally here
            prev = [t for t in st["turns"][:-1] if t["actor"] == actor]
            stop = None
            if sig == "DONE":
                stop = ("COMPLETED", "done_tag")
            elif sig == "NEED_HUMAN":
                stop = ("NEED_HUMAN", "need_human_tag")
            elif turn_number >= st["max_turns"]:
                stop = ("LIMIT_REACHED", "max_turns")
            elif prev and len(content) > 50:
                ptxt = self.read_turn(sid, prev[-1]["turn"]) or ""
                if difflib.SequenceMatcher(None, ptxt, content).ratio() >= 0.90:
                    stop = ("STAGNATED", "similarity>=0.90")
            if stop:
                st["status"], st["stop_reason"] = stop
                st["next_actor"] = None
                self._summary(sid, st)
            else:
                st["next_actor"] = "Muse" if actor == "gemini" else "gemini"
                st["next_expected_turn"] = turn_number + 1
                st["status"] = ("WAITING_CLAUDE" if actor == "gemini"
                                else "WAITING_GEMINI")
            self._touch(sid, st)
            return st, 202, "accepted"

    def abort(self, sid, reason):
        with self._lock(sid):
            st = self._read_state(sid)
            if st is None:
                return None, 404
            if st["status"] not in TERMINAL:
                st["status"] = "ABORTED"
                st["stop_reason"] = reason or "abort"
                st["next_actor"] = None
                self._summary(sid, st)
                self._touch(sid, st)
            return st, 200

    def read_turn(self, sid, n):
        st = self._read_state(sid)
        if st:
            for t in st["turns"]:
                if t["turn"] == n:
                    p = os.path.join(self.sdir(sid), t["file"])
                    if os.path.exists(p):
                        with open(p, encoding="utf-8") as f:
                            return f.read()
        for name in (f"{n:03d}_gemini.md", f"{n:03d}_claude.md",
                     f"{n:03d}_claude.md", f"{n:03d}_brief.md"):
            p = os.path.join(self.sdir(sid), name)
            if os.path.exists(p):
                with open(p, encoding="utf-8") as f:
                    return f.read()
        return None

    def transcript(self, sid):
        st = self._read_state(sid)
        if st is None:
            return None
        parts = []
        brief = self.read_turn(sid, 0)
        if brief is not None:
            parts.append(("# 指示 (000_brief)", brief))
        for t in st["turns"]:
            body = self.read_turn(sid, t["turn"]) or ""
            parts.append((f"# ターン{t['turn']} ({t['actor']})", body))
        return "\n\n".join(h + "\n" + b for h, b in parts) + "\n"

    def _summary(self, sid, st):
        lines = [f"# セッション {sid} 最終まとめ", "",
                 f"- 状態: {st['status']}（理由: {st.get('stop_reason')}）",
                 f"- ターン数: {st['current_turn']} / 上限 {st['max_turns']}",
                 f"- 開始: {st['created_at']}", ""]
        for t in st["turns"]:
            body = (self.read_turn(sid, t["turn"]) or "").strip()
            lines += [f"## ターン{t['turn']}（{t['actor']}）", "", body, ""]
        self._atomic(os.path.join(self.sdir(sid), "FINAL_SUMMARY.md"),
                     "\n".join(lines))

    def list_sessions(self):
        out = []
        if os.path.isdir(self.root):
            for sid in sorted(os.listdir(self.root)):
                st = self.get(sid)
                if st:
                    out.append({"session_id": sid, "status": st["status"],
                                "current_turn": st["current_turn"],
                                "next_actor": st["next_actor"]})
        return out


# ---------------------------------------------------------------- serve
class Cfg:
    def __init__(self, args):
        self.data = args.data
        self.host = args.host
        self.port = args.port
        self.base = args.base.rstrip("/")
        self.lease_sec = args.lease_sec
        self.agy_command = args.agy_command
        self.agy_timeout = args.agy_timeout
        self.poll_sec = args.poll_sec


def load_token(data_dir):
    env = os.environ.get("RELAY_TOKEN")
    if env:
        return env
    p = os.path.join(data_dir, "token.txt")
    if os.path.exists(p):
        with open(p, encoding="utf-8") as f:
            return f.read().strip()
    tok = secrets.token_urlsafe(32)
    os.makedirs(data_dir, exist_ok=True)
    with open(p, "w", encoding="utf-8") as f:
        f.write(tok + "\n")
    os.chmod(p, 0o600)
    return tok


def make_handler(store, token):
    class H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *a):
            pass

        def _auth(self):
            h = self.headers.get("Authorization", "")
            return h.startswith("Bearer ") and hmac.compare_digest(
                h[7:], token)

        def _send(self, code, body, ctype="application/json"):
            if isinstance(body, (dict, list)):
                body = json.dumps(body, ensure_ascii=False).encode("utf-8")
            elif isinstance(body, str):
                body = body.encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _json_body(self):
            n = int(self.headers.get("Content-Length") or 0)
            if n > MAX_BODY:
                return None, "too large"
            raw = self.rfile.read(n) if n else b""
            try:
                return json.loads(raw.decode("utf-8", "strict")), None
            except Exception:
                return None, "bad json/utf-8"

        def _parts(self):
            return [p for p in self.path.split("?")[0].split("/") if p]

        def do_GET(self):
            if not self._auth():
                return self._send(401, {"error": "unauthorized"})
            parts = self._parts()
            if parts == ["v1", "health"]:
                return self._send(200, {"ok": True, "at": now_iso()})
            if parts == ["v1", "sessions"]:
                return self._send(200, store.list_sessions())
            if len(parts) >= 3 and parts[:2] == ["v1", "sessions"]:
                sid = parts[2]
                st = store.get(sid)
                if st is None:
                    return self._send(404, {"error": "no session"})
                if len(parts) == 4 and parts[3] == "status":
                    wait = 0
                    q = self.path.split("?", 1)
                    if len(q) == 2:
                        for kv in q[1].split("&"):
                            if kv.startswith("wait="):
                                wait = min(int(kv[5:] or 0), 60)
                    if wait and st["status"] not in TERMINAL:
                        with store.cond:
                            store.cond.wait(timeout=wait)
                        st = store.get(sid) or st
                    return self._send(200, {
                        "session_id": sid, "status": st["status"],
                        "current_turn": st["current_turn"],
                        "max_turns": st["max_turns"],
                        "next_expected_turn": st["next_expected_turn"],
                        "next_actor": st["next_actor"],
                        "is_terminal": st["status"] in TERMINAL,
                        "stop_reason": st["stop_reason"],
                        "suggested_poll_sec": 10})
                if len(parts) == 4 and parts[3] == "transcript":
                    return self._send(200, store.transcript(sid) or "",
                                      "text/markdown; charset=utf-8")
                if len(parts) == 5 and parts[3] == "turns":
                    body = store.read_turn(sid, int(parts[4]))
                    if body is None:
                        return self._send(404, {"error": "no turn"})
                    if "text/markdown" in self.headers.get("Accept", ""):
                        return self._send(200, body,
                                          "text/markdown; charset=utf-8")
                    return self._send(200, {"turn": int(parts[4]),
                                            "content": body})
            return self._send(404, {"error": "not found"})

        def do_POST(self):
            if not self._auth():
                return self._send(401, {"error": "unauthorized"})
            parts = self._parts()
            body, err = self._json_body()
            if err:
                return self._send(400, {"error": err})
            if parts == ["v1", "sessions"]:
                sid = body.get("session_id", "")
                brief = body.get("brief", "")
                if not brief.strip():
                    return self._send(400, {"error": "empty brief"})
                st, e = store.create(sid, brief,
                                     int(body.get("max_turns", 6)),
                                     int(body.get("ttl_sec", 86400)))
                if e:
                    return self._send(409, {"error": e})
                return self._send(202, {"session_id": sid,
                                        "status": st["status"]})
            if len(parts) == 4 and parts[:2] == ["v1", "sessions"]:
                sid, action = parts[2], parts[3]
                if action == "claim":
                    st, code = store.claim(sid, int(body.get(
                        "lease_sec", 600)))
                    if st is None:
                        return self._send(code, {"error": "cannot claim"})
                    return self._send(200, {"status": st["status"],
                                            "lease_until": st["lease_until"]})
                if action == "abort":
                    st, code = store.abort(sid, body.get("reason", "abort"))
                    if st is None:
                        return self._send(code, {"error": "no session"})
                    return self._send(200, {"status": st["status"]})
                if action == "turns":
                    content = body.get("content", "")
                    if not isinstance(content, str) or not content.strip():
                        return self._send(400, {"error": "empty content"})
                    st, code, msg = store.post_turn(
                        sid, int(body.get("turn_number", -1)),
                        body.get("actor", ""), content,
                        body.get("idempotency_key", ""))
                    if st is None:
                        return self._send(code, {"error": msg})
                    return self._send(code, {"status": st["status"],
                                             "message": msg})
            return self._send(404, {"error": "not found"})

    return H


def serve(cfg, token):
    store = Store(cfg.data)
    httpd = ThreadingHTTPServer((cfg.host, cfg.port), make_handler(store, token))
    print(f"serve on http://{cfg.host}:{cfg.port} data={cfg.data}",
          flush=True)
    httpd.serve_forever()


# ---------------------------------------------------------------- worker
def http_json(cfg, method, path, payload=None, timeout=40):
    url = cfg.base + path
    data = None
    headers = {"Authorization": "Bearer " + os.environ["RELAY_TOKEN"]}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers,
                                 method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read().decode("utf-8")
            return r.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", "replace")
        try:
            return e.code, json.loads(raw)
        except Exception:
            return e.code, {"error": raw}


def http_text(cfg, path, timeout=40):
    req = urllib.request.Request(cfg.base + path, headers={
        "Authorization": "Bearer " + os.environ["RELAY_TOKEN"],
        "Accept": "text/markdown"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8")


def extract_text(out):
    out = out.strip()
    if not out:
        return ""
    try:
        obj = json.loads(out)
    except Exception:
        return out
    if isinstance(obj, dict):
        for key in ("response", "text", "output", "result", "content"):
            v = obj.get(key)
            if isinstance(v, str) and v.strip():
                return v
        msgs = obj.get("messages")
        if isinstance(msgs, list):
            texts = [m.get("content", "") for m in msgs
                     if isinstance(m, dict)]
            texts = [t for t in texts if isinstance(t, str) and t.strip()]
            if texts:
                return texts[-1]
    return out


def run_agy(cfg, transcript, sid):
    prompt = (
        "以下は AI 同士の指示リレーの履歴です。あなたは Gemini として、"
        "最新の指示に答えてください。\n"
        "・作業は読み取り専用モードで実行されます。ファイルの作成・変更は"
        "できません。本文のみで回答してください。\n"
        "・成果物（文章・データ・コード等）は必ず返答本文に書いてください。"
        "ファイルへの書き出しや、ツールの実行結果だけでターンを終えないで"
        "ください。\n"
        "・ツールを使う場合でも、最後は必ず本文の回答で締めてください。\n"
        "・課題が完了したら、最終行に単独で [DONE] と書いてください。\n"
        "・人間の判断が必要になったら、最終行に単独で [NEED_HUMAN] と"
        "書いてください。\n\n" + transcript)
    import shlex
    cmd = cfg.agy_command.replace("{prompt}", shlex.quote(prompt))
    p = subprocess.run(cmd, shell=True, capture_output=True, text=True,
                       timeout=cfg.agy_timeout)
    if p.returncode != 0:
        raise RuntimeError(f"agy exit {p.returncode}: {p.stderr[-300:]}")
    text = extract_text(p.stdout)
    if not text.strip():
        raise RuntimeError("agy produced empty output")
    return text


def worker_loop(cfg):
    print(f"worker polling {cfg.base}", flush=True)
    while True:
        try:
            code, sessions = http_json(cfg, "GET", "/v1/sessions")
            if code == 200 and isinstance(sessions, list):
                for s in sessions:
                    if s.get("status") != "WAITING_GEMINI":
                        continue
                    sid = s["session_id"]
                    code, r = http_json(cfg, "POST",
                                        f"/v1/sessions/{sid}/claim",
                                        {"lease_sec": cfg.lease_sec})
                    if code != 200:
                        continue
                    print(f"[{sid}] claimed turn "
                          f"{s['current_turn'] + 1}", flush=True)
                    try:
                        transcript = http_text(
                            cfg, f"/v1/sessions/{sid}/transcript")
                        text = run_agy(cfg, transcript, sid)
                        n = s["current_turn"] + 1
                        code, r = http_json(
                            cfg, "POST", f"/v1/sessions/{sid}/turns",
                            {"turn_number": n, "actor": "gemini",
                             "content": text,
                             "idempotency_key": f"{sid}:{n}:gemini"})
                        print(f"[{sid}] posted turn {n}: {code} {r}",
                              flush=True)
                    except Exception as e:
                        print(f"[{sid}] worker error: {e}", flush=True)
                        http_json(cfg, "POST", f"/v1/sessions/{sid}/abort",
                                  {"reason": f"agy_failed: {e}"[:200]})
        except Exception as e:
            print(f"worker poll error: {e}", flush=True)
        time.sleep(cfg.poll_sec)


# ---------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["serve", "worker", "run"])
    ap.add_argument("--data", default=os.path.expanduser("~/gemini-relay-data"))
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8765)
    ap.add_argument("--base", default="http://127.0.0.1:8765")
    ap.add_argument("--lease-sec", type=int, default=600)
    ap.add_argument("--agy-timeout", type=int, default=900)
    ap.add_argument("--poll-sec", type=int, default=5)
    ap.add_argument("--agy-command", default=(
        "agy -p {prompt} --mode plan --sandbox "
        "--settings " + os.path.expanduser(
            "~/gemini-relay/agy-allowlist.json") +
        " --output-format json --print-timeout 900s"))
    args = ap.parse_args()
    cfg = Cfg(args)
    if args.cmd in ("serve", "run"):
        token = load_token(cfg.data)
        os.environ["RELAY_TOKEN"] = token
        if args.cmd == "serve":
            serve(cfg, token)
            return 0
        t = threading.Thread(target=serve, args=(cfg, token), daemon=True)
        t.start()
        time.sleep(0.5)
    if not os.environ.get("RELAY_TOKEN"):
        tf = os.path.join(args.data, "token.txt")
        if not os.path.exists(tf):
            print("ERROR: RELAY_TOKEN is not set and no token file",
                  file=sys.stderr)
            return 2
        with open(tf, encoding="utf-8") as f:
            os.environ["RELAY_TOKEN"] = f.read().strip()
    worker_loop(cfg)
    return 0


if __name__ == "__main__":
    sys.exit(main())
