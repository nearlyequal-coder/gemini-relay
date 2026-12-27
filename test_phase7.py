#!/usr/bin/env python3
"""Phase 7 acceptance tests for gemini-relay relay2.py.

Phase 7 adds: worker-liveness gate on session creation, Muse
re-submission and resume; lease-expiry failure classification
(EARLY_EXIT / WORKER_UNREACHABLE) with a per-session failure
history; halt after repeated failures (HALTED_FOR_DIAGNOSIS) with
an explicit resume that grants one diagnostic attempt; status
output carrying attempt_count / failure_history / last failure;
worker abort carrying failure_class=TIMEOUT for agy timeouts and
a lease fence.

Covered:
  gate: create -> 503 with no worker contact; 202 after a
        worker-role request; /v1/health worker fields
  gate: Muse turn that would hand back to a dead worker -> 503,
        accepted after fresh worker contact
  halt: two lease expiries (EARLY_EXIT) -> HALTED_FOR_DIAGNOSIS;
        claim -> 409; resume -> one diagnostic attempt; one more
        expiry -> HALTED again; resume + successful turn clears
        the diagnostic flag
  worker: real worker (stub agy) completes a session with the
        gate on; a failing agy aborts with an EXECUTION_ERROR
        record in failure_history
  compat: a pre-Phase-7 state.json (no new fields) still reads

Results are printed as PASS/FAIL lines and a summary; exit code
!= 0 if any test fails.
"""
import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
NEW = os.path.join(HERE, "relay2.py")
STUB = os.path.join(HERE, "stub_agy.py")
FAILSTUB = os.path.join(HERE, "stub_agy_plainfail.py")
PY = sys.executable

RESULTS = []


def report(name, ok, detail=""):
    RESULTS.append((name, ok, detail))
    print(f"{'PASS' if ok else 'FAIL'}: {name} {detail}", flush=True)


def req(base, token, method, path, payload=None, timeout=15,
        role=None):
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"Authorization": "Bearer " + token,
               "Content-Type": "application/json"}
    if role:
        headers["X-Relay-Role"] = role
    r = urllib.request.Request(base + path, data=data, method=method,
                               headers=headers)
    try:
        with urllib.request.urlopen(r, timeout=timeout) as resp:
            raw = resp.read().decode()
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", "replace")
        try:
            return e.code, json.loads(raw)
        except Exception:
            return e.code, {"error": raw}
    except Exception as e:
        return 0, {"error": f"conn: {e}"}


def wait_for(fn, timeout, desc, interval=0.3):
    end = time.time() + timeout
    while time.time() < end:
        v = fn()
        if v:
            return v
        time.sleep(interval)
    raise TimeoutError(f"timeout waiting for {desc}")


class Serve:
    def __init__(self, port, data, alive_sec):
        os.makedirs(data, exist_ok=True)
        self.data = data
        self.base = f"http://127.0.0.1:{port}"
        self.proc = subprocess.Popen(
            [PY, NEW, "serve", "--data", data, "--host", "127.0.0.1",
             "--port", str(port), "--worker-alive-sec", str(alive_sec)],
            stdout=open(os.path.join(data, "serve7.log"), "w"),
            stderr=subprocess.STDOUT)
        self.token = None

    def start(self):
        tf = os.path.join(self.data, "token.txt")
        wait_for(lambda: os.path.exists(tf), 10, "token file")
        with open(tf) as f:
            self.token = f.read().strip()
        wait_for(lambda: req(self.base, self.token, "GET",
                             "/v1/health")[0] == 200, 10, "health")
        return self

    def stop(self):
        self.proc.terminate()
        try:
            self.proc.wait(timeout=5)
        except Exception:
            self.proc.kill()

    def ping_worker(self):
        return req(self.base, self.token, "GET", "/v1/sessions",
                   role="worker")


def status(serve, sid):
    code, st = req(serve.base, serve.token, "GET",
                   f"/v1/sessions/{sid}/status")
    assert code == 200, (code, st)
    return st


def test_gate_and_health(port, data):
    serve = Serve(port, data, alive_sec=30).start()
    try:
        code, r = req(serve.base, serve.token, "GET", "/v1/health")
        report("health: worker never seen",
               code == 200 and r.get("worker_alive") is False
               and r.get("worker_last_seen_at") is None, f"{r}")
        code, r = req(serve.base, serve.token, "POST", "/v1/sessions",
                      {"session_id": "gate1", "brief": "hi",
                       "max_turns": 4})
        report("gate: create refused with no worker",
               code == 503 and r.get("error") == "WORKER_UNREACHABLE",
               f"{code} {r}")
        serve.ping_worker()
        code, r = req(serve.base, serve.token, "GET", "/v1/health")
        report("health: worker alive after role contact",
               code == 200 and r.get("worker_alive") is True,
               f"{r}")
        code, r = req(serve.base, serve.token, "POST", "/v1/sessions",
                      {"session_id": "gate1", "brief": "hi",
                       "max_turns": 4})
        report("gate: create accepted after worker contact",
               code == 202, f"{code} {r}")
    finally:
        serve.stop()


def test_claude_turn_gate(port, data):
    serve = Serve(port, data, alive_sec=3).start()
    try:
        serve.ping_worker()
        code, _ = req(serve.base, serve.token, "POST", "/v1/sessions",
                      {"session_id": "gate2", "brief": "hi",
                       "max_turns": 6})
        assert code == 202
        code, cl = req(serve.base, serve.token, "POST",
                       "/v1/sessions/gate2/claim",
                       {"lease_sec": 600, "supports_model": True},
                       role="worker")
        assert code == 200, cl
        code, r = req(serve.base, serve.token, "POST",
                      "/v1/sessions/gate2/turns",
                      {"turn_number": 1, "actor": "gemini",
                       "content": "answer one",
                       "lease_epoch": cl["lease_epoch"],
                       "attempt_id": cl["attempt_id"]}, role="worker")
        assert code in (200, 202), r
        st = status(serve, "gate2")
        assert st["status"] == "WAITING_CLAUDE", st
        time.sleep(4)  # worker contact goes stale (threshold 3s)
        code, r = req(serve.base, serve.token, "POST",
                      "/v1/sessions/gate2/turns",
                      {"turn_number": 2, "actor": "Muse",
                       "content": "follow-up question"})
        report("gate: Muse re-submission refused while worker stale",
               code == 503 and "WORKER_UNREACHABLE" in
               str(r.get("error", "")), f"{code} {r}")
        st = status(serve, "gate2")
        report("gate: refused turn was not posted",
               st["current_turn"] == 1, f"{st['current_turn']}")
        serve.ping_worker()
        code, r = req(serve.base, serve.token, "POST",
                      "/v1/sessions/gate2/turns",
                      {"turn_number": 2, "actor": "Muse",
                       "content": "follow-up question"})
        report("gate: Muse re-submission accepted after contact",
               code in (200, 202), f"{code} {r}")
    finally:
        serve.stop()


def claim_expire(serve, sid, lease=2):
    code, cl = req(serve.base, serve.token, "POST",
                   f"/v1/sessions/{sid}/claim",
                   {"lease_sec": lease, "supports_model": True},
                   role="worker")
    assert code == 200, cl
    time.sleep(lease + 1.5)
    return status(serve, sid)


def test_halt_cycle(port, data):
    serve = Serve(port, data, alive_sec=30).start()
    try:
        serve.ping_worker()
        code, _ = req(serve.base, serve.token, "POST", "/v1/sessions",
                      {"session_id": "halt1", "brief": "hi",
                       "max_turns": 6})
        assert code == 202
        st = claim_expire(serve, "halt1")
        fails = [h for h in st["failure_history"]
                 if h.get("failure_class")]
        report("halt: first expiry recorded as EARLY_EXIT",
               st["status"] == "WAITING_GEMINI"
               and st["attempt_count"] == 1 and len(fails) == 1
               and fails[0]["failure_class"] == "EARLY_EXIT"
               and st["last_failure_class"] == "EARLY_EXIT",
               f"{st['status']} {fails}")
        st = claim_expire(serve, "halt1")
        report("halt: second same-class expiry halts the session",
               st["status"] == "HALTED_FOR_DIAGNOSIS"
               and st["attempt_count"] == 2,
               f"{st['status']}")
        code, r = req(serve.base, serve.token, "POST",
                      "/v1/sessions/halt1/claim",
                      {"lease_sec": 60, "supports_model": True},
                      role="worker")
        report("halt: claim refused while halted", code == 409,
               f"{code}")
        serve.ping_worker()
        code, r = req(serve.base, serve.token, "POST",
                      "/v1/sessions/halt1/resume",
                      {"reason": "worker verified alive"})
        report("halt: resume reopens the session",
               code == 200 and status(serve, "halt1")["status"]
               == "WAITING_GEMINI", f"{code} {r}")
        st = claim_expire(serve, "halt1")
        report("halt: one failure in the diagnostic attempt re-halts",
               st["status"] == "HALTED_FOR_DIAGNOSIS",
               f"{st['status']}")
        serve.ping_worker()
        code, _ = req(serve.base, serve.token, "POST",
                      "/v1/sessions/halt1/resume",
                      {"reason": "retry after diagnosis"})
        assert code == 200
        code, cl = req(serve.base, serve.token, "POST",
                       "/v1/sessions/halt1/claim",
                       {"lease_sec": 600, "supports_model": True},
                       role="worker")
        assert code == 200
        code, r = req(serve.base, serve.token, "POST",
                      "/v1/sessions/halt1/turns",
                      {"turn_number": 1, "actor": "gemini",
                       "content": "recovered answer\n[DONE]",
                       "lease_epoch": cl["lease_epoch"],
                       "attempt_id": cl["attempt_id"]}, role="worker")
        st = status(serve, "halt1")
        report("halt: successful turn completes after resume",
               code in (200, 202) and st["status"] == "COMPLETED",
               f"{code} {st['status']}")
        hist = st["failure_history"]
        report("halt: history keeps failures and resume events",
               sum(1 for h in hist if h.get("failure_class")) == 3
               and sum(1 for h in hist
                       if h.get("event") == "resumed") == 2,
               f"{len(hist)} entries")
    finally:
        serve.stop()


def test_worker_integration(port, data, stub, expect_status,
                            expect_class, name):
    serve = Serve(port, data, alive_sec=90).start()
    spool = os.path.join(data, "spool")
    os.makedirs(spool, exist_ok=True)
    env = dict(os.environ)
    env["RELAY_TOKEN"] = serve.token
    wlog = open(os.path.join(data, "worker7.log"), "w")
    worker = subprocess.Popen(
        [PY, NEW, "worker", "--base", serve.base, "--data", data,
         "--lease-sec", "600", "--heartbeat-sec", "5",
         "--poll-sec", "1", "--spool-dir", spool,
         "--agy-command", f"exec {PY} {stub} {{prompt}}",
         "--agy-timeout", "60"],
        stdout=wlog, stderr=subprocess.STDOUT, env=env)
    try:
        wait_for(lambda: req(serve.base, serve.token, "GET",
                             "/v1/health")[1].get("worker_alive")
                 is True, 20, "worker seen by serve")
        code, _ = req(serve.base, serve.token, "POST", "/v1/sessions",
                      {"session_id": name, "brief": "say hi",
                       "max_turns": 4})
        report(f"worker({name}): create accepted with worker running",
               code == 202, f"{code}")
        if expect_class is None:
            # stub agy answers without [DONE]: a completed worker
            # round-trip lands in WAITING_CLAUDE at turn 1.
            st = wait_for(lambda: (lambda s: s if s["status"]
                                   == "WAITING_CLAUDE"
                                   and s["current_turn"] == 1
                                   else None)(status(serve, name)),
                          60, f"{name} worker round-trip")
            report(f"worker({name}): round-trip completed",
                   True, f"{st['status']}")
            return
        st = wait_for(lambda: (lambda s: s if s["is_terminal"]
                               else None)(status(serve, name)),
                      60, f"{name} terminal")
        fails = [h for h in st["failure_history"]
                 if h.get("failure_class")]
        ok = st["status"] == expect_status
        if expect_class:
            ok = ok and len(fails) == 1 and \
                fails[0]["failure_class"] == expect_class
        report(f"worker({name}): ends {expect_status}"
               + (f" with {expect_class} history" if expect_class
                  else ""),
               ok, f"{st['status']} {fails}")
    finally:
        worker.terminate()
        try:
            worker.wait(timeout=5)
        except Exception:
            worker.kill()
        serve.stop()


def test_old_state_compat(port, data):
    sdir = os.path.join(data, "sessions", "old1")
    os.makedirs(sdir)
    old = {"session_id": "old1", "status": "WAITING_GEMINI",
           "max_turns": 4, "current_turn": 0, "next_expected_turn": 1,
           "next_actor": "gemini", "lease_until": None,
           "stop_reason": None, "model": None, "failure_class": None,
           "lease_epoch": 2, "attempt_id": None, "lease_sec": None,
           "created_at": "2026-12-20T00:00:00+09:00",
           "expires_at": "2999-01-01T00:00:00+09:00", "turns": []}
    with open(os.path.join(sdir, "state.json"), "w",
              encoding="utf-8") as f:
        json.dump(old, f)
    with open(os.path.join(sdir, "000_brief.md"), "w",
              encoding="utf-8") as f:
        f.write("old brief\n")
    serve = Serve(port, data, alive_sec=0).start()
    try:
        st = status(serve, "old1")
        report("compat: pre-Phase-7 state reads with empty history",
               st["attempt_count"] == 2
               and st["failure_history"] == []
               and st["last_failure_class"] is None,
               f"{st['attempt_count']}")
    finally:
        serve.stop()


def main():
    tmp = tempfile.mkdtemp(prefix="relay-phase7-test-")
    port = 18901
    test_gate_and_health(port, os.path.join(tmp, "d1"))
    test_claude_turn_gate(port + 1, os.path.join(tmp, "d2"))
    test_halt_cycle(port + 2, os.path.join(tmp, "d3"))
    test_worker_integration(port + 3, os.path.join(tmp, "d4"),
                            STUB, "COMPLETED", None, "okay1")
    test_worker_integration(port + 4, os.path.join(tmp, "d5"),
                            FAILSTUB, "ABORTED", "EXECUTION_ERROR",
                            "fail1")
    test_old_state_compat(port + 5, os.path.join(tmp, "d6"))
    passed = sum(1 for _, ok, _ in RESULTS if ok)
    print(f"\n==== {passed}/{len(RESULTS)} passed ====")
    print(f"workdir kept at: {tmp}")
    return 0 if passed == len(RESULTS) else 1


if __name__ == "__main__":
    sys.exit(main())
