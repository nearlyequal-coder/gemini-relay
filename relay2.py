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
import random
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
# Phase 6: model slug syntax, validated on the serve side at session
# creation (first layer of the injection defence; the worker also
# checks the slug against the live `agy models` catalog and passes it
# through shlex.quote).
MODEL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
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
        # Phase 7: worker liveness. Serve records the last contact
        # from any request carrying the worker role header; session
        # creation and re-submission are refused while no worker has
        # been seen within worker_alive_sec (0 disables the gate).
        # The timestamp is persisted (throttled) so a serve restart
        # does not manufacture a false "never seen" state for long.
        self.worker_alive_sec = 0.0
        self._worker_seen_path = os.path.join(data_dir,
                                              "worker_status.json")
        self.worker_last_seen = None
        self._worker_seen_written = 0.0
        try:
            if os.path.exists(self._worker_seen_path):
                with open(self._worker_seen_path,
                          encoding="utf-8") as f:
                    self.worker_last_seen = float(
                        json.load(f)["last_seen"])
        except Exception:
            self.worker_last_seen = None

    # -- worker liveness (Phase 7) --------------------------------------
    def note_worker_contact(self):
        t = now_ts()
        self.worker_last_seen = t
        if t - self._worker_seen_written >= 5:
            self._worker_seen_written = t
            try:
                self._atomic(self._worker_seen_path,
                             json.dumps({"last_seen": t}) + "\n")
            except Exception:
                pass

    def worker_status(self):
        """(alive, age_sec, last_seen_ts) under the configured
        threshold. alive is None when the gate is disabled."""
        last = self.worker_last_seen
        age = None if last is None else max(now_ts() - last, 0.0)
        if not self.worker_alive_sec:
            return None, age, last
        return (age is not None and age <= self.worker_alive_sec), \
            age, last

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
    def create(self, sid, brief, max_turns, ttl_sec, model=None):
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
                  "model": model, "failure_class": None,
                  "lease_epoch": 0, "attempt_id": None, "lease_sec": None,
                  "claimed_at": None, "last_heartbeat_at": None,
                  "failure_history": [], "diagnostic_attempt": False,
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

    # Phase 7: an attempt that held the lease for at least this
    # long before its heartbeats stopped counts as a worker that
    # vanished mid-run (WORKER_UNREACHABLE); a shorter attempt is
    # an early exit (EARLY_EXIT). The worker heartbeat interval is
    # 60s, so 180s leaves room for two missed heartbeats.
    EARLY_EXIT_SEC = 180

    def _record_failure(self, st, failure_class, source, summary):
        """Append one failure record to the session history.
        Caller holds the session lock."""
        hist = st.setdefault("failure_history", [])
        hist.append({
            "attempt_id": st.get("attempt_id"),
            "lease_epoch": st.get("lease_epoch"),
            "claimed_at": st.get("claimed_at"),
            "last_heartbeat_at": st.get("last_heartbeat_at"),
            "ended_at": now_iso(),
            "failure_class": failure_class,
            "source": source,
            "summary": (summary or "")[:200]})
        return hist

    def _should_halt(self, st):
        """Phase 7 halt rule, evaluated on failure_history: a
        diagnostic attempt (granted by an explicit resume) halts on
        any further failure; otherwise two consecutive failures of
        the same class, or three lease-expiry failures in total,
        halt the session for diagnosis."""
        hist = st.get("failure_history") or []
        fails = [h for h in hist if h.get("failure_class")]
        if not fails:
            return False
        if st.get("diagnostic_attempt"):
            return True
        # Consecutive same-class run at the tail of the history;
        # a resume event closes the previous run.
        consec = 0
        last_class = fails[-1].get("failure_class")
        for h in reversed(hist):
            if h.get("event") == "resumed":
                break
            if not h.get("failure_class"):
                continue
            if h.get("failure_class") == last_class:
                consec += 1
            else:
                break
        if consec >= 2:
            return True
        expiry_fails = sum(1 for h in fails
                           if h.get("source") == "lease_expiry")
        return expiry_fails >= 3

    def _reap(self, sid, st):
        """Lease expiry + absolute TTL. Caller holds the session lock."""
        changed = False
        if st["status"] == "RUNNING_GEMINI" and st.get("lease_until"):
            if now_ts() > st["lease_until"]:
                # Phase 7: a lease that expires with no turn posted
                # is a failed attempt, not a silent reset. Classify
                # it from the attempt's observed lifetime and record
                # it; repeated failures halt the session instead of
                # re-leasing forever.
                claimed = st.get("claimed_at")
                last_hb = st.get("last_heartbeat_at")
                base = last_hb if last_hb is not None else claimed
                duration = (base - claimed) if (
                    base is not None and claimed is not None) else 0
                fclass = ("EARLY_EXIT" if duration < self.EARLY_EXIT_SEC
                          else "WORKER_UNREACHABLE")
                self._record_failure(
                    st, fclass, "lease_expiry",
                    f"lease expired with no turn posted "
                    f"(attempt lifetime {int(duration)}s)")
                st["lease_until"] = None
                if self._should_halt(st):
                    st["status"] = "HALTED_FOR_DIAGNOSIS"
                    st["stop_reason"] = (
                        f"halted after repeated {fclass} failures; "
                        f"explicit resume required")
                    st["next_actor"] = None
                    self._summary(sid, st)
                else:
                    st["status"] = "WAITING_GEMINI"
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

    @staticmethod
    def _log(line):
        print(line, flush=True)

    def claim(self, sid, lease_sec, supports_model=False):
        with self._lock(sid):
            st = self._read_state(sid)
            if st is None:
                return None, 404
            self._reap(sid, st)
            if st["status"] != "WAITING_GEMINI":
                return None, 409
            # Phase 6 claim fence: a session created with a model
            # must never be claimed by a worker that does not declare
            # model support -- an old worker would silently run it
            # with the default model. Sessions without a model are
            # claimable by any worker, as before.
            if st.get("model") is not None and not supports_model:
                self._log(f"RELAY sid={sid} result=409 "
                          f"reason=model_unsupported_worker turn=- "
                          f"actor=gemini")
                return None, 409
            epoch = int(st.get("lease_epoch") or 0) + 1
            st["lease_epoch"] = epoch
            st["attempt_id"] = f"a{epoch}-{secrets.token_hex(3)}"
            st["lease_sec"] = lease_sec
            st["status"] = "RUNNING_GEMINI"
            st["lease_until"] = now_ts() + lease_sec
            # Phase 7: a fresh attempt never inherits the previous
            # attempt's heartbeat timestamp.
            st["claimed_at"] = now_ts()
            st["last_heartbeat_at"] = None
            self._touch(sid, st)
            return st, 200

    def extend_lease(self, sid, lease_epoch, attempt_id):
        """Heartbeat: extend lease_until only for the current epoch."""
        with self._lock(sid):
            st = self._read_state(sid)
            if st is None:
                return None, 404, "no session"
            self._reap(sid, st)
            if st["status"] != "RUNNING_GEMINI":
                self._log(f"RELAY sid={sid} result=409 "
                          f"reason=not_running turn=- actor=gemini "
                          f"epoch={lease_epoch} attempt={attempt_id}")
                return None, 409, "not_running"
            if lease_epoch is None or int(lease_epoch) != int(
                    st.get("lease_epoch") or 0):
                self._log(f"RELAY sid={sid} result=409 "
                          f"reason=stale_lease_epoch turn=- actor=gemini "
                          f"epoch={lease_epoch} attempt={attempt_id}")
                return None, 409, "stale_lease_epoch"
            if attempt_id is not None and attempt_id != st.get(
                    "attempt_id"):
                # Not a rejection: the epoch matched, so the lease is
                # extended, but the mismatch is logged so a stale or
                # confused heartbeat sender can be traced afterwards.
                self._log(f"RELAY sid={sid} "
                          f"result=heartbeat-attempt-mismatch "
                          f"turn=- actor=gemini epoch={lease_epoch} "
                          f"attempt={attempt_id} "
                          f"current_attempt={st.get('attempt_id')}")
            width = min(int(st.get("lease_sec") or 600), 600)
            st["lease_until"] = now_ts() + width
            st["last_heartbeat_at"] = now_ts()
            self._touch(sid, st)
            return st, 200, "extended"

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

    def post_turn(self, sid, turn_number, actor, content, idem_key,
                  lease_epoch=None, attempt_id=None, model=None):
        with self._lock(sid):
            st = self._read_state(sid)
            if st is None:
                return None, 404, "no session"
            sha = hashlib.sha256(content.encode("utf-8")).hexdigest()
            # Phase 1 verification order (step 1): an already-accepted
            # turn (same turn number, actor and sha256) is duplicate-ok
            # regardless of the current session state or lease state.
            # This check runs before _reap()/state checks on purpose.
            for t in st["turns"]:
                if t["turn"] == turn_number:
                    if t["sha256"] == sha and t["actor"] == actor:
                        self._log(f"RELAY sid={sid} result=duplicate-ok "
                                  f"turn={turn_number} actor={actor}")
                        return st, 200, "duplicate-ok"
                    self._log(f"RELAY sid={sid} result=409 "
                              f"reason=turn_exists_with_different_content "
                              f"turn={turn_number} actor={actor}")
                    return None, 409, "turn exists with different content"
            # Step 2: only for not-yet-accepted posts, validate state,
            # lease_epoch and lease expiry.
            self._reap(sid, st)

            def conflict(msg, code=None):
                reason = (code or msg).replace(" ", "_").replace(":", "")
                self._log(f"RELAY sid={sid} result=409 reason={reason} "
                          f"turn={turn_number} actor={actor}")
                return None, 409, msg

            if st["status"] in TERMINAL:
                return conflict(f"terminal: {st['status']}",
                                code=f"terminal_{st['status']}")
            if turn_number != st["next_expected_turn"]:
                return conflict("wrong turn_number")
            if actor != st["next_actor"]:
                return conflict("wrong actor")
            if actor == "gemini":
                if st["status"] != "RUNNING_GEMINI":
                    return conflict("gemini turn requires claim",
                                    code="gemini_turn_requires_claim")
                cur_epoch = int(st.get("lease_epoch") or 0)
                if lease_epoch is None:
                    # Tightened fencing: once a session carries a
                    # lease_epoch (>= 1), a gemini post without one is
                    # rejected. Sessions in the old format (no
                    # lease_epoch, i.e. 0) still pass, for backward
                    # compatibility with pre-Phase-1 state files.
                    if cur_epoch >= 1:
                        return conflict("stale_lease_epoch")
                elif int(lease_epoch) != cur_epoch:
                    return conflict("stale_lease_epoch")
                if st.get("lease_until") and now_ts() > st["lease_until"]:
                    return conflict("lease_expired")
            # Phase 7: judge the stop condition before mutating, so
            # the worker-liveness gate below can refuse a Muse
            # turn that would hand the session back to a dead
            # worker (the same gate as session creation).
            sig_pre = self._signal(content)
            prev_pre = [t for t in st["turns"] if t["actor"] == actor]
            stop_pre = None
            if sig_pre == "DONE":
                stop_pre = ("COMPLETED", "done_tag")
            elif sig_pre == "NEED_HUMAN":
                stop_pre = ("NEED_HUMAN", "need_human_tag")
            elif turn_number >= st["max_turns"]:
                stop_pre = ("LIMIT_REACHED", "max_turns")
            elif prev_pre and len(content) > 50:
                ptxt = self.read_turn(sid, prev_pre[-1]["turn"]) or ""
                if difflib.SequenceMatcher(
                        None, ptxt, content).ratio() >= 0.90:
                    stop_pre = ("STAGNATED", "similarity>=0.90")
            if actor == "Muse" and stop_pre is None:
                alive, age, _last = self.worker_status()
                if alive is False:
                    self._log(
                        f"RELAY sid={sid} result=503 "
                        f"reason=worker_unreachable turn={turn_number} "
                        f"actor={actor} worker_age_sec="
                        f"{None if age is None else int(age)}")
                    return None, 503, (
                        "WORKER_UNREACHABLE: no worker contact within "
                        f"{int(self.worker_alive_sec)}s; turn not "
                        "posted, retry after the worker is back")
            fname = f"{turn_number:03d}_{actor}.md"
            self._atomic(os.path.join(self.sdir(sid), fname),
                         content.rstrip() + "\n")
            sig = self._signal(content)
            st["turns"].append(
                {"turn": turn_number, "actor": actor, "file": fname,
                 "idempotency_key": idem_key or f"{sid}:{turn_number}:{actor}",
                 "sha256": sha, "signal": sig, "created_at": now_iso(),
                 "attempt_id": attempt_id, "lease_epoch": lease_epoch,
                 "model": model})
            st["current_turn"] = turn_number
            st["lease_until"] = None
            # Phase 7: an accepted turn consumes the diagnostic
            # attempt granted by a resume.
            st["diagnostic_attempt"] = False
            # stop conditions, judged centrally (computed above,
            # before the liveness gate)
            stop = stop_pre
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

    def abort(self, sid, reason, status=None, failure_class=None,
              lease_epoch=None, attempt_id=None):
        with self._lock(sid):
            st = self._read_state(sid)
            if st is None:
                return None, 404
            # Phase 7: a caller that names its lease (the current
            # worker does) is fenced against the live attempt: a
            # late abort from an already-replaced attempt must not
            # kill the session its successor is running. Callers
            # that name no lease keep the historical behaviour.
            if (st["status"] == "RUNNING_GEMINI"
                    and lease_epoch is not None
                    and int(lease_epoch) != int(st.get("lease_epoch")
                                                or 0)):
                self._log(f"RELAY sid={sid} result=409 "
                          f"reason=stale_lease_epoch action=abort "
                          f"epoch={lease_epoch} "
                          f"attempt={attempt_id}")
                return None, 409
            if st["status"] not in TERMINAL:
                # Phase 6: the caller may route the stop to a
                # specific terminal status (ABORTED for
                # invalid_model, NEED_HUMAN for model_unavailable)
                # and attach a machine-readable failure_class.
                # Anything else falls back to the historical ABORTED.
                st["status"] = (status if status in
                                ("ABORTED", "NEED_HUMAN") else "ABORTED")
                st["stop_reason"] = reason or "abort"
                if failure_class is not None:
                    st["failure_class"] = failure_class
                st["next_actor"] = None
                # Phase 7: an abort that ends a claimed attempt is
                # recorded in the same failure history as a lease
                # expiry, so the status output shows every failure
                # in one schema.
                if st.get("lease_epoch"):
                    derived = failure_class
                    if derived is None:
                        r = reason or ""
                        if "timeout" in r:
                            derived = "TIMEOUT"
                        elif r.startswith("agy_failed"):
                            derived = "EXECUTION_ERROR"
                        else:
                            derived = "ABORTED"
                    self._record_failure(st, derived, "abort",
                                         reason or "abort")
                self._summary(sid, st)
                self._touch(sid, st)
            return st, 200

    def resume(self, sid, reason):
        """Phase 7: explicit resume from HALTED_FOR_DIAGNOSIS.

        Requires a live worker (same gate as creation). The failure
        history is kept; a resume event is appended, and exactly one
        diagnostic attempt is granted: any further failure halts
        the session again (see _should_halt)."""
        with self._lock(sid):
            st = self._read_state(sid)
            if st is None:
                return None, 404, "no session"
            self._reap(sid, st)
            if st["status"] != "HALTED_FOR_DIAGNOSIS":
                return None, 409, "not halted"
            alive, age, _last = self.worker_status()
            if alive is False:
                return None, 503, (
                    "WORKER_UNREACHABLE: no worker contact within "
                    f"{int(self.worker_alive_sec)}s; resume refused")
            hist = st.setdefault("failure_history", [])
            hist.append({"event": "resumed", "at": now_iso(),
                         "reason": (reason or "")[:200]})
            st["status"] = "WAITING_GEMINI"
            st["stop_reason"] = None
            st["next_actor"] = "gemini"
            st["lease_until"] = None
            st["diagnostic_attempt"] = True
            self._touch(sid, st)
            return st, 200, "resumed"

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
                     f"{n:03d}_brief.md"):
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
                 f"- モデル: {st.get('model') or 'default'}",
                 f"- ターン数: {st['current_turn']} / 上限 {st['max_turns']}",
                 f"- 試行回数: {st.get('lease_epoch') or 0}",
                 f"- 開始: {st['created_at']}", ""]
        hist = [h for h in (st.get("failure_history") or [])
                if h.get("failure_class")]
        if hist:
            lines += ["## 失敗履歴", ""]
            for h in hist:
                lines.append(
                    f"- {h.get('ended_at')}: {h.get('failure_class')}"
                    f"（{h.get('source')}、試行 {h.get('attempt_id')}）"
                    f" {h.get('summary') or ''}")
            lines.append("")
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
                                "next_expected_turn":
                                    st["next_expected_turn"],
                                "next_actor": st["next_actor"],
                                "model": st.get("model")})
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
        self.worker_alive_sec = float(getattr(
            args, "worker_alive_sec", 90))
        self.agy_models_command = getattr(
            args, "agy_models_command", "agy models")
        self.model_cache_ttl = float(getattr(
            args, "model_cache_ttl_sec", 300))
        self.model_miss_cooldown = float(getattr(
            args, "model_miss_cooldown_sec", 45))
        self.model_fetch_timeout = float(getattr(
            args, "model_fetch_timeout_sec", 20))
        self.agy_timeout = args.agy_timeout
        self.poll_sec = args.poll_sec
        self.heartbeat_sec = getattr(args, "heartbeat_sec", 60)
        self.spool_dir = os.path.expanduser(
            getattr(args, "spool_dir", "~/gemini-relay-spool"))
        delays = getattr(args, "post_retry_delays", "30,120") or ""
        self.retry_delays = [float(x) for x in str(delays).split(",")
                             if x.strip() != ""]
        self.retry_jitter = getattr(args, "retry_jitter_sec", 5.0)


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

        def _note_role(self):
            # Phase 7: only requests explicitly carrying the worker
            # role header count as worker contact. The worker sends
            # it on every call (poll, claim, heartbeat, post); the
            # Muse side never sends it.
            if self.headers.get("X-Relay-Role") == "worker":
                store.note_worker_contact()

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
            self._note_role()
            parts = self._parts()
            if parts == ["v1", "health"]:
                alive, age, last = store.worker_status()
                return self._send(200, {
                    "ok": True, "at": now_iso(),
                    "worker_last_seen_at": (
                        None if last is None else datetime.fromtimestamp(
                            last, JST).isoformat(timespec="seconds")),
                    "worker_age_sec": (
                        None if age is None else round(age, 1)),
                    "worker_alive": alive})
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
                    hist = st.get("failure_history") or []
                    fails = [h for h in hist if h.get("failure_class")]
                    return self._send(200, {
                        "session_id": sid, "status": st["status"],
                        "current_turn": st["current_turn"],
                        "max_turns": st["max_turns"],
                        "next_expected_turn": st["next_expected_turn"],
                        "next_actor": st["next_actor"],
                        "is_terminal": st["status"] in TERMINAL,
                        "stop_reason": st["stop_reason"],
                        "model": st.get("model"),
                        "failure_class": st.get("failure_class"),
                        "lease_epoch": st.get("lease_epoch"),
                        "attempt_id": st.get("attempt_id"),
                        "attempt_count": st.get("lease_epoch") or 0,
                        "failure_history": hist,
                        "last_failure_class": (
                            fails[-1]["failure_class"] if fails
                            else None),
                        "last_failure_summary": (
                            fails[-1].get("summary") if fails
                            else None),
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
            self._note_role()
            parts = self._parts()
            body, err = self._json_body()
            if err:
                return self._send(400, {"error": err})
            if parts == ["v1", "sessions"]:
                # Phase 7: never accept work for a dead worker.
                alive, age, last = store.worker_status()
                if alive is False:
                    return self._send(503, {
                        "error": "WORKER_UNREACHABLE",
                        "worker_last_seen_at": (
                            None if last is None else
                            datetime.fromtimestamp(
                                last, JST).isoformat(
                                    timespec="seconds")),
                        "worker_age_sec": (
                            None if age is None else round(age, 1))})
                sid = body.get("session_id", "")
                brief = body.get("brief", "")
                if not brief.strip():
                    return self._send(400, {"error": "empty brief"})
                # Phase 6: only an omitted key or an explicit null
                # means "no model specified". An empty/blank string
                # or a non-string is a client bug (e.g. an unset
                # shell variable) and is rejected with 400 instead of
                # silently falling back to the default model; a
                # string must also pass the slug syntax check.
                model = body.get("model")
                if model is not None:
                    if (not isinstance(model, str)
                            or not model.strip()
                            or not MODEL_RE.match(model)):
                        return self._send(400, {"error": "bad model"})
                st, e = store.create(sid, brief,
                                     int(body.get("max_turns", 6)),
                                     int(body.get("ttl_sec", 86400)),
                                     model=model)
                if e:
                    return self._send(409, {"error": e})
                return self._send(202, {"session_id": sid,
                                        "status": st["status"],
                                        "model": st.get("model")})
            if len(parts) == 4 and parts[:2] == ["v1", "sessions"]:
                sid, action = parts[2], parts[3]
                if action == "claim":
                    st, code = store.claim(
                        sid, int(body.get("lease_sec", 600)),
                        supports_model=body.get(
                            "supports_model") is True)
                    if st is None:
                        return self._send(code, {"error": "cannot claim"})
                    return self._send(200, {"status": st["status"],
                                            "lease_until": st["lease_until"],
                                            "lease_epoch": st.get(
                                                "lease_epoch"),
                                            "attempt_id": st.get(
                                                "attempt_id"),
                                            "model": st.get("model")})
                if action == "heartbeat":
                    le = body.get("lease_epoch")
                    st, code, msg = store.extend_lease(
                        sid, int(le) if le is not None else None,
                        body.get("attempt_id"))
                    if st is None:
                        return self._send(code, {"error": msg})
                    return self._send(200, {"status": st["status"],
                                            "lease_until": st["lease_until"],
                                            "lease_epoch": st.get(
                                                "lease_epoch"),
                                            "message": msg})
                if action == "abort":
                    le = body.get("lease_epoch")
                    st, code = store.abort(
                        sid, body.get("reason", "abort"),
                        status=body.get("status"),
                        failure_class=body.get("failure_class"),
                        lease_epoch=int(le) if le is not None else None,
                        attempt_id=body.get("attempt_id"))
                    if st is None:
                        return self._send(code, {"error": "no session"})
                    return self._send(200, {"status": st["status"]})
                if action == "resume":
                    st, code, msg = store.resume(
                        sid, body.get("reason", ""))
                    if st is None:
                        return self._send(code, {"error": msg})
                    return self._send(200, {"status": st["status"],
                                            "message": msg})
                if action == "turns":
                    content = body.get("content", "")
                    if not isinstance(content, str) or not content.strip():
                        return self._send(400, {"error": "empty content"})
                    le = body.get("lease_epoch")
                    st, code, msg = store.post_turn(
                        sid, int(body.get("turn_number", -1)),
                        body.get("actor", ""), content,
                        body.get("idempotency_key", ""),
                        lease_epoch=int(le) if le is not None else None,
                        attempt_id=body.get("attempt_id"),
                        model=body.get("model"))
                    if st is None:
                        return self._send(code, {"error": msg})
                    return self._send(code, {"status": st["status"],
                                             "message": msg})
            return self._send(404, {"error": "not found"})

    return H


def serve(cfg, token):
    store = Store(cfg.data)
    store.worker_alive_sec = float(getattr(cfg, "worker_alive_sec", 90))
    httpd = ThreadingHTTPServer((cfg.host, cfg.port), make_handler(store, token))
    print(f"serve on http://{cfg.host}:{cfg.port} data={cfg.data}",
          flush=True)
    httpd.serve_forever()


# ---------------------------------------------------------------- worker
def http_json(cfg, method, path, payload=None, timeout=40):
    url = cfg.base + path
    data = None
    # Phase 7: every worker-side request carries the worker role
    # header; serve uses it (and only it) as worker-liveness
    # contact. These helpers are used by the worker side only.
    headers = {"Authorization": "Bearer " + os.environ["RELAY_TOKEN"],
               "X-Relay-Role": "worker"}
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
        "X-Relay-Role": "worker",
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


class LeaseLost(Exception):
    """Heartbeat returned 409: this attempt no longer owns the lease."""


class LeaseHeartbeat(threading.Thread):
    """Sends lease-extension heartbeats until stopped.

    A 409 response sets lease_lost (the running agy must be terminated
    and no spool saved). Connection errors and 5xx are logged only;
    the agy run continues and the next cycle retries.
    """

    def __init__(self, cfg, sid, lease_epoch, attempt_id):
        super().__init__(daemon=True)
        self.cfg = cfg
        self.sid = sid
        self.lease_epoch = lease_epoch
        self.attempt_id = attempt_id
        self._stop = threading.Event()
        self.lease_lost = False

    def stop(self):
        self._stop.set()

    def run(self):
        interval = max(float(self.cfg.heartbeat_sec), 0.05)
        while not self._stop.wait(interval):
            try:
                code, r = http_json(
                    self.cfg, "POST",
                    f"/v1/sessions/{self.sid}/heartbeat",
                    {"lease_epoch": self.lease_epoch,
                     "attempt_id": self.attempt_id}, timeout=15)
            except Exception as e:
                print(f"[{self.sid}] heartbeat error (continuing): {e}",
                      flush=True)
                continue
            if code == 409:
                print(f"[{self.sid}] heartbeat 409 {r}: lease lost",
                      flush=True)
                self.lease_lost = True
                return
            if code >= 500:
                print(f"[{self.sid}] heartbeat {code} (continuing): {r}",
                      flush=True)
                continue
            if code != 200:
                print(f"[{self.sid}] heartbeat {code} (continuing): {r}",
                      flush=True)


def build_prompt(transcript):
    return (
        "以下は AI 同士の指示リレーの履歴です。あなたは回答担当の AI "
        "として、最新の指示に答えてください。\n"
        "・作業は読み取り専用モードで実行されます。ファイルの作成・変更は"
        "できません。本文のみで回答してください。\n"
        "・成果物（文章・データ・コード等）は必ず返答本文に書いてください。"
        "ファイルへの書き出しや、ツールの実行結果だけでターンを終えないで"
        "ください。\n"
        "・ツールを使う場合でも、最後は必ず本文の回答で締めてください。\n"
        "・課題が完了したら、最終行に単独で [DONE] と書いてください。\n"
        "・人間の判断が必要になったら、最終行に単独で [NEED_HUMAN] と"
        "書いてください。\n\n" + transcript)


# ------------------------------------------------------------------
# Phase 6: model routing (catalog check + CLI failure classification)

# Patterns that mark a CLI failure as model_unavailable (quota
# exhausted / model-side unavailable). EMPTY on purpose: the actual
# agy output for quota exhaustion has never been measured, and a
# guessed pattern could misclassify plain network/timeout failures.
# Until a real sample is captured from the worker logs, every
# ambiguous CLI failure falls back to the generic agy_failed class
# (the conservative side, per the Phase 6 plan).
MODEL_UNAVAILABLE_PATTERNS = []

# Patterns for the case where agy itself rejects the model slug.
# These ARE measured (2026-12-22, on the user's Mac, running
# `agy -p "test" --model invalid-model-probe-xyz
# --output-format json`): exit code 1, stderr starting with
# 'error: invalid model selection (...): model <slug> is not
# recognized as a known model or custom model in settings', and a
# JSON stdout whose status is "ERROR" and whose error field carries
# the same wording. See phase6/agy-error-measurement-20261222.md.
AGY_INVALID_MODEL_PATTERNS = [
    r"invalid model selection",
    r"is not recognized as a known model or custom model",
]


class AgyFailure(Exception):
    """agy exited nonzero. Carries the exit code and the output
    tails so the caller can classify the failure and log the
    evidence. str() keeps the historical 'agy exit N: <tail>'
    format."""

    def __init__(self, returncode, stderr_tail, stdout_tail=""):
        super().__init__(f"agy exit {returncode}: {stderr_tail}")
        self.returncode = returncode
        self.stderr_tail = stderr_tail
        self.stdout_tail = stdout_tail


def classify_cli_failure(returncode, stderr_text, stdout_text="",
                         unavailable_patterns=None,
                         invalid_patterns=None):
    """Classify a failed agy run as 'invalid_model' (agy-side
    detection), 'model_unavailable', or the generic 'agy_failed'.

    Patterns are injectable for unit tests; None means the module
    defaults. The measured invalid-model wording is searched in
    both stderr and the raw stdout (the JSON error field carries
    the same text). model_unavailable patterns default to empty,
    so nothing is classified as such until a real quota-exhaustion
    sample has been measured and added.
    """
    if invalid_patterns is None:
        invalid_patterns = AGY_INVALID_MODEL_PATTERNS
    if unavailable_patterns is None:
        unavailable_patterns = MODEL_UNAVAILABLE_PATTERNS
    blob = (stderr_text or "") + "\n" + (stdout_text or "")
    for pat in invalid_patterns:
        if re.search(pat, blob):
            return "invalid_model"
    for pat in unavailable_patterns:
        if re.search(pat, blob):
            return "model_unavailable"
    return "agy_failed"


def parse_models_output(text):
    """Extract model slugs from `agy models` output.

    The exact output format is not pinned down, so parsing is
    liberal: JSON (a list of strings, or of objects with an
    id/slug/name field) is tried first; otherwise every
    whitespace-separated token that fully matches the slug syntax
    AND contains a separator (-, _ or .) is collected, which keeps
    plain display-name words ('Gemini', 'Available', ...) out.
    Returns a set; an empty set means the output could not be
    understood, which the caller treats as a catalog fetch failure
    (never as 'the catalog is empty').
    """
    slugs = set()
    text = (text or "").strip()
    if not text:
        return slugs
    try:
        obj = json.loads(text)
    except Exception:
        obj = None
    if isinstance(obj, list):
        for item in obj:
            if isinstance(item, str) and MODEL_RE.match(item):
                slugs.add(item)
            elif isinstance(item, dict):
                for key in ("id", "slug", "name", "model"):
                    v = item.get(key)
                    if isinstance(v, str) and MODEL_RE.match(v):
                        slugs.add(v)
                        break
        return slugs
    for line in text.splitlines():
        for tok in re.split(r"\s+", line.strip()):
            tok = tok.strip(",;:()[]{}<>\"'")
            if MODEL_RE.match(tok) and any(c in tok for c in "-_."):
                slugs.add(tok)
    return slugs


class ModelCatalog:
    """Worker-side view of the `agy models` catalog, cached in
    process. check(slug) returns one of:
      'ok'       slug is in the catalog; run it
      'invalid'  the catalog was force-refetched after the miss
                 cooldown and the slug is definitively absent
      'deferred' slug is missing from the cached catalog; the miss
                 cooldown has not elapsed yet, so no verdict
      'unknown'  the catalog could not be fetched and no usable
                 cache exists; the caller must NOT treat this as
                 invalid (skip the session this poll cycle instead)
    A fetch failure (timeout, nonzero exit, empty/unparseable
    output) never produces 'invalid'.
    """

    def __init__(self, cfg):
        self.cfg = cfg
        self.cache = None
        self.cache_at = 0.0
        self._miss = {}   # slug -> {"at": float, "refetched": bool}
        self._stale_warned_at = 0.0

    def _fetch(self):
        """Run the models command once. Returns a non-empty set of
        slugs, or None on any failure."""
        try:
            p = subprocess.run(
                self.cfg.agy_models_command, shell=True,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True, timeout=self.cfg.model_fetch_timeout)
        except Exception as e:
            print(f"model catalog: fetch failed: {e}", flush=True)
            return None
        if p.returncode != 0:
            print(f"model catalog: fetch exit {p.returncode}: "
                  f"{(p.stderr or '')[-200:]}", flush=True)
            return None
        slugs = parse_models_output(p.stdout or "")
        if not slugs:
            print("model catalog: fetch produced no slugs "
                  "(empty or unparseable output)", flush=True)
            return None
        return slugs

    def _catalog(self):
        """Best current catalog: a fresh fetch when the cache has
        expired; on fetch failure, fall back to the last good cache
        rather than risk judging valid slugs against nothing."""
        now = time.time()
        if (self.cache is not None
                and now - self.cache_at <= self.cfg.model_cache_ttl):
            return self.cache
        fresh = self._fetch()
        if fresh is not None:
            self.cache, self.cache_at = fresh, now
            return fresh
        if self.cache is not None:
            if now - self._stale_warned_at > 60:
                self._stale_warned_at = now
                print("model catalog: fetch failed; using stale "
                      "cache", flush=True)
            return self.cache
        return None

    def check(self, slug):
        cat = self._catalog()
        if cat is None:
            return "unknown"
        if slug in cat:
            self._miss.pop(slug, None)
            return "ok"
        now = time.time()
        m = self._miss.get(slug)
        if m is None:
            self._miss[slug] = {"at": now, "refetched": False}
            print(f"model catalog: {slug} not in catalog; one "
                  f"forced refetch after the miss cooldown",
                  flush=True)
            return "deferred"
        if not m["refetched"]:
            if now - m["at"] < self.cfg.model_miss_cooldown:
                return "deferred"
            fresh = self._fetch()
            if fresh is None:
                # Cannot confirm either way; stay deferred and
                # retry after another cooldown.
                m["at"] = now
                return "deferred"
            self.cache, self.cache_at = fresh, time.time()
            m["refetched"] = True
            if slug in fresh:
                self._miss.pop(slug, None)
                return "ok"
            return "invalid"
        return "invalid"


def build_agy_command(cfg, prompt_text, model=None):
    """Assemble the agy command line, injecting the model per the
    Phase 6 rules:
      - no model requested: the template is used as-is and no
        --model is added (a {model} placeholder, if present, is
        replaced by nothing)
      - a {model} placeholder is present: it is replaced by the
        shlex-quoted slug
      - otherwise the slug is appended as `--model <quoted slug>`
      - if there is no placeholder and the template already
        contains --model, requesting a model is a configuration
        error (duplicate --model)
    The slug always goes through shlex.quote because the command
    runs with shell=True.
    """
    import shlex
    cmd = cfg.agy_command
    if "{model}" in cmd:
        cmd = cmd.replace("{model}",
                          shlex.quote(model) if model else "")
    elif model:
        if "--model" in cmd:
            raise RuntimeError(
                "agy command already contains --model; refusing to "
                "add a duplicate")
        cmd = cmd + " --model " + shlex.quote(model)
    return cmd.replace("{prompt}", shlex.quote(prompt_text))


def run_agy(cfg, transcript, sid, heartbeat=None, model=None):
    """Run agy under lease supervision.

    If the heartbeat reports the lease is lost (409), the agy process
    is terminated and LeaseLost is raised; the caller must not spool.
    A nonzero exit raises AgyFailure (exit code + output tails).
    """
    cmd = build_agy_command(cfg, build_prompt(transcript), model)
    p = subprocess.Popen(cmd, shell=True, stdout=subprocess.PIPE,
                         stderr=subprocess.PIPE, text=True)
    started = time.time()
    try:
        while p.poll() is None:
            if heartbeat is not None and heartbeat.lease_lost:
                p.terminate()
                try:
                    p.wait(timeout=5)
                except Exception:
                    p.kill()
                raise LeaseLost("lease lost during agy run")
            if time.time() - started > cfg.agy_timeout:
                p.kill()
                raise RuntimeError(
                    f"agy timeout after {cfg.agy_timeout}s")
            time.sleep(0.1)
        out, err = p.communicate()
    except LeaseLost:
        raise
    except Exception:
        try:
            p.kill()
        except Exception:
            pass
        raise
    if p.returncode != 0:
        raise AgyFailure(p.returncode, (err or "")[-300:],
                         (out or "")[-2000:])
    text = extract_text(out or "")
    if not text.strip():
        raise RuntimeError("agy produced empty output")
    return text


# -- spool ------------------------------------------------------------
def _spool_name(sid, turn, attempt_id):
    safe = re.sub(r"[^A-Za-z0-9_-]", "_", str(attempt_id or "noattempt"))
    return f"{sid}_turn{turn}_{safe}.json"


def spool_save(cfg, sid, turn, attempt_id, lease_epoch, idem_key, content,
               model=None):
    os.makedirs(cfg.spool_dir, exist_ok=True)
    obj = {"session_id": sid, "turn_number": turn, "actor": "gemini",
           "attempt_id": attempt_id, "lease_epoch": lease_epoch,
           "idempotency_key": idem_key, "content": content,
           "model": model,
           "sha256": hashlib.sha256(content.encode("utf-8")).hexdigest(),
           "saved_at": now_iso()}
    path = os.path.join(cfg.spool_dir, _spool_name(sid, turn, attempt_id))
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(json.dumps(obj, ensure_ascii=False))
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    return path


def _spool_archive(cfg, path, subdir):
    dest_dir = os.path.join(cfg.spool_dir, subdir)
    os.makedirs(dest_dir, exist_ok=True)
    dest = os.path.join(dest_dir, os.path.basename(path))
    if os.path.exists(path):
        os.replace(path, dest)
    return dest


def _spool_error(cfg, obj, message):
    os.makedirs(cfg.spool_dir, exist_ok=True)
    rec = {"at": now_iso(), "session_id": obj.get("session_id"),
           "turn_number": obj.get("turn_number"),
           "attempt_id": obj.get("attempt_id"),
           "idempotency_key": obj.get("idempotency_key"),
           "error": str(message)[:500]}
    with open(os.path.join(cfg.spool_dir, "spool-errors.jsonl"),
              "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def deliver_spool(cfg, path, obj, lease_epoch, attempt_id, stats,
                  heartbeat=None):
    """Post a spooled result with bounded retries. Returns outcome:
    'ok' (200/202 incl. duplicate-ok), 'conflict' (terminal 409,
    spool retired to failed/), 'fatal' (400/401/403/404, spool
    retired to failed/), 'exhausted' (retry budget used up; the
    spool file and an error record are left in place, no abort).
    The heartbeat (if given) keeps running until this returns.
    """
    sid = obj["session_id"]
    payload = {"turn_number": obj["turn_number"], "actor": "gemini",
               "content": obj["content"],
               "idempotency_key": obj["idempotency_key"],
               "lease_epoch": lease_epoch, "attempt_id": attempt_id,
               "model": obj.get("model")}
    delays = list(cfg.retry_delays)
    attempt = 0
    while True:
        attempt += 1
        if heartbeat is not None and heartbeat.lease_lost:
            _spool_archive(cfg, path, "sent")
            return "conflict"
        try:
            code, r = http_json(cfg, "POST",
                                f"/v1/sessions/{sid}/turns", payload)
            err = None
        except Exception as e:
            code, r, err = None, {}, e
        if code in (200, 202):
            _spool_archive(cfg, path, "sent")
            print(f"[{sid}] posted turn {obj['turn_number']}: {code} {r} "
                  f"(post_attempt={attempt})", flush=True)
            return "ok"
        if code == 409:
            # A definitive 409 is terminal for this spool: retire it
            # to failed/ (with an error record) so a later worker
            # startup never re-claims/reposts it. Note the serve side
            # checks duplicates before state, so an already-accepted
            # turn still returns 200 duplicate-ok above, not 409.
            stats["post_conflicts"] += 1
            _spool_error(cfg, obj, f"post 409: {r}")
            _spool_archive(cfg, path, "failed")
            print(f"[{sid}] post turn {obj['turn_number']}: 409 {r} "
                  f"(terminal, retired to failed/)", flush=True)
            return "conflict"
        if code in (400, 401, 403, 404):
            _spool_error(cfg, obj, f"post {code}: {r}")
            _spool_archive(cfg, path, "failed")
            print(f"[{sid}] post turn {obj['turn_number']}: {code} {r} "
                  f"(fatal, not retried)", flush=True)
            return "fatal"
        # retryable: connection error / response loss / 5xx
        reason = err if err is not None else f"http {code}: {r}"
        if attempt > len(delays):
            _spool_error(cfg, obj,
                         f"post retries exhausted: {reason}")
            print(f"[{sid}] post turn {obj['turn_number']}: retries "
                  f"exhausted ({reason}); spool kept for human review",
                  flush=True)
            return "exhausted"
        delay = delays[attempt - 1] + random.uniform(
            0, max(float(cfg.retry_jitter), 0.0))
        stats["post_retries"] += 1
        print(f"[{sid}] post turn {obj['turn_number']} failed "
              f"({reason}); resend {attempt} after {delay:.1f}s "
              f"(same idempotency_key, no CLI rerun)", flush=True)
        # heartbeat thread keeps the lease alive during this wait
        end = time.time() + delay
        while time.time() < end:
            if heartbeat is not None and heartbeat.lease_lost:
                _spool_archive(cfg, path, "sent")
                return "conflict"
            time.sleep(min(0.5, max(end - time.time(), 0)))


def rescan_spools(cfg, stats):
    """At worker startup, deliver leftover spools before any new
    polling/claim. Never re-runs the CLI for a spooled result."""
    if not os.path.isdir(cfg.spool_dir):
        return
    entries = []
    for name in sorted(os.listdir(cfg.spool_dir)):
        if not name.endswith(".json"):
            continue
        path = os.path.join(cfg.spool_dir, name)
        if not os.path.isfile(path):
            continue
        try:
            with open(path, encoding="utf-8") as f:
                obj = json.load(f)
        except Exception as e:
            print(f"spool rescan: unreadable {name}: {e}", flush=True)
            continue
        entries.append((path, obj))
    # Safety condition 2: if several spools exist for the same
    # (session_id, turn_number), only the newest one (highest
    # lease_epoch, then latest saved_at/mtime) is a delivery
    # candidate; older ones are retired to failed/ so a stale
    # result can never be posted after a newer one.
    groups = {}
    for path, obj in entries:
        key = (obj.get("session_id", ""), obj.get("turn_number"))
        groups.setdefault(key, []).append((path, obj))

    def _rank(item):
        p, o = item
        ep = o.get("lease_epoch")
        return (ep if isinstance(ep, int) else -1,
                o.get("saved_at") or "",
                os.path.getmtime(p))

    targets = []
    for key in sorted(groups, key=lambda k: str(k)):
        items = sorted(groups[key], key=_rank)
        keep_path, keep_obj = items[-1]
        for p, o in items[:-1]:
            _spool_error(cfg, o,
                         "superseded by a newer spool for the same turn")
            _spool_archive(cfg, p, "failed")
            print(f"spool rescan: superseded spool retired: "
                  f"{os.path.basename(p)}", flush=True)
        targets.append((keep_path, keep_obj))
    for path, obj in targets:
        sid = obj.get("session_id", "")
        print(f"spool rescan: delivering {os.path.basename(path)}",
              flush=True)
        lease_epoch = obj.get("lease_epoch")
        attempt_id = obj.get("attempt_id")
        try:
            code, st = http_json(cfg, "GET",
                                 f"/v1/sessions/{sid}/status")
        except Exception as e:
            # Connection errors are retryable: keep the spool for
            # the next startup.
            print(f"spool rescan: status failed for {sid}: {e}",
                  flush=True)
            continue
        if code != 200:
            if code in (400, 401, 403, 404, 409):
                # Safety condition 3: a definitive 4xx retires the
                # spool so it is not retried on every startup.
                _spool_error(cfg, obj, f"status check {code}")
                _spool_archive(cfg, path, "failed")
                print(f"spool rescan: status {code} for {sid}; "
                      f"spool retired to failed/", flush=True)
            else:
                print(f"spool rescan: status {code} for {sid}",
                      flush=True)
            continue
        status = st.get("status")
        if status in TERMINAL:
            _spool_archive(cfg, path, "sent")
            print(f"spool rescan: {sid} already terminal ({status})",
                  flush=True)
            continue
        if status == "WAITING_GEMINI":
            # Safety condition 1: re-claim only when the session is
            # still waiting for exactly this spool's turn. If the
            # session has already advanced past it, claiming would
            # grab the lease of the session's current turn and lock
            # it for a full lease period; instead, confirm the spool
            # without a claim (post_turn checks duplicates before
            # state, so an accepted turn returns duplicate-ok, and a
            # definitive 4xx retires the spool inside deliver_spool).
            if st.get("next_expected_turn") != obj.get("turn_number"):
                print(f"spool rescan: {sid} already at turn "
                      f"{st.get('next_expected_turn')}; confirming "
                      f"spool turn {obj.get('turn_number')} without "
                      f"claim", flush=True)
                deliver_spool(cfg, path, obj, lease_epoch, attempt_id,
                              stats)
                continue
            code, r = http_json(cfg, "POST",
                                f"/v1/sessions/{sid}/claim",
                                {"lease_sec": cfg.lease_sec,
                                 "supports_model": True})
            if code == 200:
                lease_epoch = r.get("lease_epoch")
                attempt_id = r.get("attempt_id")
                print(f"spool rescan: re-claimed {sid} "
                      f"epoch={lease_epoch} attempt={attempt_id}",
                      flush=True)
            else:
                # Keep the spool for the next startup rather than
                # posting it under a stale epoch.
                print(f"spool rescan: re-claim {code} for {sid}; "
                      f"spool kept", flush=True)
                continue
        # RUNNING_GEMINI (this spool's own claim is still within its
        # lease: the status read above reaps expired leases, so the
        # stored epoch is still current) or WAITING_CLAUDE (the turn
        # was most likely accepted already; the post confirms it via
        # duplicate-ok): deliver with the stored epoch, no new claim.
        deliver_spool(cfg, path, obj, lease_epoch, attempt_id, stats)


def _pending_spools(cfg):
    """Unsent spools in the spool root, as a set of
    (session_id, turn_number). Files under sent/ and failed/ are
    already retired and do not count."""
    out = set()
    if not os.path.isdir(cfg.spool_dir):
        return out
    for name in os.listdir(cfg.spool_dir):
        if not name.endswith(".json"):
            continue
        path = os.path.join(cfg.spool_dir, name)
        if not os.path.isfile(path):
            continue
        try:
            with open(path, encoding="utf-8") as f:
                obj = json.load(f)
        except Exception:
            continue
        sid = obj.get("session_id")
        turn = obj.get("turn_number")
        if sid and isinstance(turn, int):
            out.add((sid, turn))
    return out


def worker_loop(cfg):
    print(f"worker polling {cfg.base}", flush=True)
    stats = {"cli_runs": 0, "post_retries": 0, "post_conflicts": 0}
    # (session_id, turn) pairs whose poll-skip has already been
    # logged in this process; the skip notice is emitted only the
    # first time per pair (reset on worker restart).
    skip_notified = set()
    catalog = ModelCatalog(cfg)
    try:
        rescan_spools(cfg, stats)
    except Exception as e:
        print(f"spool rescan error: {e}", flush=True)
    while True:
        try:
            code, sessions = http_json(cfg, "GET", "/v1/sessions")
            if code == 200 and isinstance(sessions, list):
                pending = _pending_spools(cfg)
                pending_sids = {sid for sid, _ in pending}
                for s in sessions:
                    if s.get("status") != "WAITING_GEMINI":
                        continue
                    sid = s["session_id"]
                    # Poll exclusion (final Phase 1 decision): a
                    # turn whose delivery exhausted its retries and
                    # left an unsent spool is NOT claimed again by
                    # polling -- re-running the CLI would loop the
                    # same failure and burn quota; recovery is the
                    # startup spool rescan (or human review). The
                    # unit is (session_id, next_expected_turn): if
                    # the session has meanwhile advanced past the
                    # spooled turn, the new turn is claimed normally.
                    nxt = s.get("next_expected_turn")
                    if nxt is None and sid in pending_sids:
                        # Older serve without next_expected_turn in
                        # the list: confirm via status, but only for
                        # sessions that actually hold a spool, so no
                        # extra requests are made otherwise.
                        try:
                            c2, st2 = http_json(
                                cfg, "GET",
                                f"/v1/sessions/{sid}/status")
                            if c2 == 200:
                                nxt = st2.get("next_expected_turn")
                        except Exception:
                            nxt = None
                    if nxt is not None and (sid, nxt) in pending:
                        if (sid, nxt) not in skip_notified:
                            skip_notified.add((sid, nxt))
                            print(f"[{sid}] poll skip: unsent spool "
                                  f"for turn {nxt}; not claiming "
                                  f"(startup rescan / human review "
                                  f"will handle it)", flush=True)
                        continue
                    # Phase 6: if the session pins a model, verify
                    # it against the agy catalog BEFORE claiming.
                    # 'unknown' (catalog fetch failed and no cache)
                    # and 'deferred' (miss cooldown still running)
                    # skip this poll cycle without claiming and
                    # without aborting; only a definitive miss after
                    # the forced refetch aborts the session as
                    # invalid_model (the CLI is never run).
                    model = s.get("model")
                    if model is not None:
                        verdict = catalog.check(model)
                        if verdict == "unknown":
                            print(f"[{sid}] model check skipped: "
                                  f"catalog unavailable; not "
                                  f"claiming this cycle", flush=True)
                            continue
                        if verdict == "deferred":
                            continue
                        if verdict == "invalid":
                            print(f"[{sid}] invalid_model: {model} "
                                  f"not in agy catalog (after "
                                  f"refetch); aborting session",
                                  flush=True)
                            try:
                                http_json(
                                    cfg, "POST",
                                    f"/v1/sessions/{sid}/abort",
                                    {"reason":
                                         f"invalid_model: {model}",
                                     "status": "ABORTED",
                                     "failure_class": "invalid_model"})
                            except Exception as e2:
                                print(f"[{sid}] invalid_model abort "
                                      f"failed: {e2}", flush=True)
                            continue
                    code, r = http_json(cfg, "POST",
                                        f"/v1/sessions/{sid}/claim",
                                        {"lease_sec": cfg.lease_sec,
                                         "supports_model": True})
                    if code != 200:
                        continue
                    lease_epoch = r.get("lease_epoch")
                    attempt_id = r.get("attempt_id")
                    if r.get("model") is not None:
                        model = r["model"]
                    n = s["current_turn"] + 1
                    print(f"[{sid}] claimed turn {n} "
                          f"epoch={lease_epoch} attempt={attempt_id} "
                          f"model={model or 'default'}",
                          flush=True)
                    hb = LeaseHeartbeat(cfg, sid, lease_epoch, attempt_id)
                    hb.start()
                    try:
                        transcript = http_text(
                            cfg, f"/v1/sessions/{sid}/transcript")
                        stats["cli_runs"] += 1
                        text = run_agy(cfg, transcript, sid, heartbeat=hb,
                                       model=model)
                    except LeaseLost:
                        hb.stop()
                        print(f"[{sid}] lease lost; agy terminated, "
                              f"spool skipped", flush=True)
                        continue
                    except Exception as e:
                        hb.stop()
                        # Only a genuine CLI failure may abort.
                        print(f"[{sid}] agy error: {e}", flush=True)
                        # Phase 7: name the lease on the abort so a
                        # stale attempt cannot kill its successor's
                        # session, and classify the agy timeout.
                        payload = {"reason": f"agy_failed: {e}"[:200],
                                   "lease_epoch": lease_epoch,
                                   "attempt_id": attempt_id}
                        if (isinstance(e, RuntimeError)
                                and "agy timeout" in str(e)):
                            payload["failure_class"] = "TIMEOUT"
                        if isinstance(e, AgyFailure):
                            # Log the evidence (exit code + output
                            # tails) so that unmeasured failure
                            # shapes (e.g. quota exhaustion) can be
                            # turned into classification patterns
                            # later, from real samples.
                            print(f"[{sid}] agy failure detail: "
                                  f"exit={e.returncode} "
                                  f"stderr_tail={e.stderr_tail!r} "
                                  f"stdout_tail="
                                  f"{e.stdout_tail[-300:]!r}",
                                  flush=True)
                            fclass = classify_cli_failure(
                                e.returncode, e.stderr_tail,
                                e.stdout_tail)
                            if fclass == "invalid_model":
                                # agy itself rejected the slug
                                # (measured wording): definitive;
                                # same terminal shape as a catalog
                                # miss.
                                payload = {
                                    "reason":
                                        f"invalid_model: {e}"[:200],
                                    "status": "ABORTED",
                                    "failure_class": "invalid_model",
                                    "lease_epoch": lease_epoch,
                                    "attempt_id": attempt_id}
                            elif fclass == "model_unavailable":
                                payload = {
                                    "reason":
                                        f"model_unavailable: {e}"[:200],
                                    "status": "NEED_HUMAN",
                                    "failure_class": "model_unavailable",
                                    "lease_epoch": lease_epoch,
                                    "attempt_id": attempt_id}
                        try:
                            http_json(cfg, "POST",
                                      f"/v1/sessions/{sid}/abort",
                                      payload)
                        except Exception as e2:
                            print(f"[{sid}] abort failed: {e2}",
                                  flush=True)
                        continue
                    if hb.lease_lost:
                        hb.stop()
                        print(f"[{sid}] lease lost after agy; "
                              f"spool skipped", flush=True)
                        continue
                    idem = f"{sid}:{n}:gemini"
                    path = spool_save(cfg, sid, n, attempt_id,
                                      lease_epoch, idem, text,
                                      model=model)
                    print(f"[{sid}] spooled turn {n} -> "
                          f"{os.path.basename(path)}", flush=True)
                    obj = {"session_id": sid, "turn_number": n,
                           "attempt_id": attempt_id,
                           "idempotency_key": idem, "content": text,
                           "model": model}
                    try:
                        outcome = deliver_spool(cfg, path, obj,
                                                lease_epoch, attempt_id,
                                                stats, heartbeat=hb)
                    finally:
                        # The heartbeat thread must stop on every
                        # delivery outcome (ok / conflict / fatal /
                        # exhausted) and even if delivery raises.
                        hb.stop()
                    print(f"[{sid}] turn {n} delivery: {outcome} "
                          f"(cli_runs={stats['cli_runs']} "
                          f"post_retries={stats['post_retries']})",
                          flush=True)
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
    ap.add_argument("--worker-alive-sec", type=float, default=90,
                    help="Phase 7: serve refuses session creation, "
                         "re-submission and resume when no worker "
                         "contact (role header) was seen within this "
                         "many seconds; 0 disables the gate")
    ap.add_argument("--agy-timeout", type=int, default=900)
    ap.add_argument("--poll-sec", type=int, default=5)
    ap.add_argument("--heartbeat-sec", type=float, default=60)
    ap.add_argument("--spool-dir",
                    default=os.path.expanduser("~/gemini-relay-spool"))
    ap.add_argument("--post-retry-delays", default="30,120",
                    help="comma-separated seconds between post retries "
                         "(retries after the first attempt)")
    ap.add_argument("--retry-jitter-sec", type=float, default=5.0)
    ap.add_argument("--agy-command", default=(
        "agy -p {prompt} --mode plan --sandbox "
        "--settings " + os.path.expanduser(
            "~/gemini-relay/agy-allowlist.json") +
        " --output-format json --print-timeout 900s"))
    ap.add_argument("--agy-models-command", default="agy models",
                    help="command that lists the available model "
                         "slugs (Phase 6 catalog check; replaceable "
                         "for tests)")
    ap.add_argument("--model-cache-ttl-sec", type=float, default=300,
                    help="how long a fetched model catalog is "
                         "reused before refetching")
    ap.add_argument("--model-miss-cooldown-sec", type=float,
                    default=45,
                    help="cooldown before the one forced catalog "
                         "refetch after a cache miss (30-60s by "
                         "design)")
    ap.add_argument("--model-fetch-timeout-sec", type=float,
                    default=20,
                    help="timeout for one catalog fetch (15-30s "
                         "by design)")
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
