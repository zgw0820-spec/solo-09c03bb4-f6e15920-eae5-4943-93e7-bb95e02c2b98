"""Real-HTTP drill: fault, verify bytes + records, recover, retry.

Launches uvicorn exactly as the Docker image does (``app.main:app``), with a
fault-injection launcher substituted only through ``FAULT_MODE`` in a separate
data directory per scenario.  Each fault run:
  1. acquires a lock and makes a known baseline write;
  2. arms the fault and triggers ``POST /api/write``;
  3. compares the sample file byte-for-byte with its pre-fault snapshot and
     inspects ``write_attempts`` (through both SQLite and ``GET /api/state``);
  4. stops the fault server, restarts the *unmodified* app on the same data
     volume, reclaims the still-valid lock and retries the same span;
  5. confirms success and that the retry is recorded against the same lock,
     while lock-coverage validation still rejects uncovered writes.

Run: PYTHONPATH=. python tests/http_drill.py
"""
from __future__ import annotations

import hashlib
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

import httpx

PASS, FAIL = 0, 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name}  {detail}")


class Volume:
    def __init__(self, tag: str):
        self.dir = Path(tempfile.mkdtemp(prefix=f"lockdrill-{tag}-"))
        self.sample = self.dir / "sample.bin"
        self.db = self.dir / "locks.db"
        self.armed = self.dir / "FAULT_ARMED"

    def digest(self) -> str:
        return hashlib.sha256(self.sample.read_bytes()).hexdigest()

    def read_at(self, start: int, length: int) -> bytes:
        with open(self.sample, "rb") as fh:
            fh.seek(start)
            return fh.read(length)

    def attempts(self) -> list[dict]:
        con = sqlite3.connect(str(self.db))
        con.row_factory = sqlite3.Row
        try:
            return [dict(r) for r in con.execute("SELECT * FROM write_attempts ORDER BY id")]
        finally:
            con.close()

    def successes(self, start: int) -> list[dict]:
        return [a for a in self.attempts() if a["success"] == 1 and a["start"] == start]


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Server:
    def __init__(self, vol: Volume, fault: str = "none"):
        self.port = free_port()
        env = os.environ.copy()
        env.update(
            DATA_DIR=str(vol.dir),
            SAMPLE_FILE=str(vol.sample),
            LOCK_DB_PATH=str(vol.db),
            SAMPLE_FILE_SIZE="1048576",
            GRACE_PERIOD_SECONDS="60",
            FAULT_MODE=fault,
            PYTHONPATH=str(ROOT),
        )
        target = "tests.faultserver:app" if fault != "none" else "app.main:app"
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", target,
             "--host", "127.0.0.1", "--port", str(self.port), "--log-level", "warning"],
            cwd=str(ROOT), env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )

    def client(self) -> httpx.Client:
        return httpx.Client(base_url=f"http://127.0.0.1:{self.port}", timeout=15)

    def wait_up(self, timeout: float = 25) -> None:
        deadline = time.time() + timeout
        with self.client() as c:
            while time.time() < deadline:
                if self.proc.poll() is not None:
                    break
                try:
                    if c.get("/api/state").status_code == 200:
                        return
                except httpx.TransportError:
                    pass
                time.sleep(0.2)
        out = self.proc.stdout.read() if self.proc.stdout else ""
        raise RuntimeError(f"server did not start; output:\n{out}")

    def stop(self) -> None:
        self.proc.terminate()
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.kill()


def acquire(c: httpx.Client, station: str, start: int, length: int) -> int:
    r = c.post("/api/locks", json={"station_id": station, "start": start, "length": length})
    assert r.status_code == 201, r.text
    return r.json()["id"]


def scenario(fault: str, label: str, target: tuple[int, int]) -> None:
    print(f"== {label} ==")
    vol = Volume(fault)
    start, length = target
    expected_retry = (b"RETRY" * 200)[:length]

    # ---- fault run ---------------------------------------------------------
    srv = Server(vol, fault)
    srv.wait_up()
    try:
        with srv.client() as c:
            lock_id = acquire(c, "A", 0, 256)
            r = c.post("/api/write",
                       json={"station_id": "A", "start": 0, "length": 16, "pattern": "BASE"})
            check(f"{label}: baseline write ok", r.status_code == 200, r.text)
            before = vol.sample.read_bytes()
            before_digest = vol.digest()
            before_success = len(vol.successes(start))
            before_failures = len([a for a in vol.attempts() if a["success"] == 0])

            vol.armed.write_text("1")
            r = c.post("/api/write",
                       json={"station_id": "A", "start": start, "length": length,
                             "pattern": "FAULT"})
            check(f"{label}: faulted write returns error", r.status_code == 503, r.text)
            check(f"{label}: sample file byte-identical to pre-fault",
                  vol.sample.read_bytes() == before, "file changed")
            check(f"{label}: file digest unchanged", vol.digest() == before_digest)
            check(f"{label}: no success record for the failed span",
                  len(vol.successes(start)) == before_success, "success row leaked")
            check(f"{label}: failure row appended",
                  len([a for a in vol.attempts() if a["success"] == 0]) == before_failures + 1)
            recent = c.get("/api/state").json()["recent_write_attempts"]
            check(f"{label}: GET /api/state shows no success for the failed span",
                  all(a["success"] == 0 for a in recent if a["start"] == start))
            check(f"{label}: error message names the rollback",
                  "restor" in r.json().get("detail", "") or "untouched" in r.json().get("detail", ""),
                  r.json().get("detail"))
            vol.armed.unlink()
    finally:
        srv.stop()

    # ---- recovery run: unmodified app, same volume, same lock --------------
    srv = Server(vol, "none")
    srv.wait_up()
    try:
        with srv.client() as c:
            st = c.get("/api/state").json()
            check(f"{label}: lock survives the restart",
                  any(lock["id"] == lock_id for lock in st["locks"]))
            r = c.post(f"/api/locks/{lock_id}/reclaim", json={"station_id": "A"})
            check(f"{label}: same station reclaims its lock", r.status_code == 200, r.text)
            r = c.post("/api/write",
                       json={"station_id": "A", "start": start, "length": length,
                             "pattern": "RETRY"})
            check(f"{label}: retry after fault removal succeeds", r.status_code == 200, r.text)
            check(f"{label}: retry used the same lock", r.json().get("lock_id") == lock_id, r.text)
            check(f"{label}: full target span written",
                  vol.read_at(start, length) == expected_retry, vol.read_at(start, length)[:16])
            check(f"{label}: bytes outside target span preserved",
                  vol.sample.read_bytes()[:start] == before[:start]
                  and vol.sample.read_bytes()[start + length:] == before[start + length:])
            succ = vol.successes(start)
            check(f"{label}: exactly one success record for the span", len(succ) == 1, len(succ))
            check(f"{label}: success record references the lock",
                  succ and succ[0]["lock_id"] == lock_id, succ)
            check(f"{label}: no failure record was turned into a success",
                  all(a["success"] == 0 for a in vol.attempts()
                      if a["start"] == start and a["station_id"] == "A"
                      and a["reason"] and "FAULT" not in (a["reason"] or "")
                      and a["id"] != succ[0]["id"]))
            # Lock coverage validation still applies on the recovered lock.
            snapshot = vol.sample.read_bytes()
            r = c.post("/api/write",
                       json={"station_id": "A", "start": 200, "length": 100, "pattern": "OUT"})
            check(f"{label}: write beyond lock end still refused", r.status_code == 403, r.text)
            r = c.post("/api/write",
                       json={"station_id": "B", "start": start, "length": 8, "pattern": "OUT"})
            check(f"{label}: write from another station still refused", r.status_code == 403, r.text)
            check(f"{label}: refused writes left bytes untouched",
                  vol.sample.read_bytes() == snapshot)
    finally:
        srv.stop()


def main() -> None:
    scenario("write", "Fault 1: short write to sample file", (64, 64))
    scenario("commit", "Fault 2: success record commit fails", (80, 48))
    scenario("commitlate", "Fault 2b: commit persists then raises", (96, 32))


if __name__ == "__main__":
    main()
    print(f"\n{('ALL GREEN' if FAIL == 0 else 'FAILURES PRESENT')}: {PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)
