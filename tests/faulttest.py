"""Fault-injection tests for the trial-write path.

Covers the two reported failures:
  1. the sample file is only partially written when the trial write errors;
  2. the bytes land but the SQLite success record fails to commit while the
     web page still shows the previous successful write.

For each fault (plus a commit-raised-after-persist variant) the test asserts:
  * the sample file's bytes are byte-for-byte identical to before the fault;
  * no ``success = 1`` row is added for the failed attempt;
  * a ``success = 0`` row explains the failure;
  * once the fault is cleared the station can retry with the same, still
    valid lock, and normal lock-coverage validation still applies.

Run: PYTHONPATH=. python tests/faulttest.py
"""
from __future__ import annotations

import hashlib
import os
import sqlite3
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

DATA = Path(tempfile.mkdtemp(prefix="lockdrill-faults-"))
os.environ["DATA_DIR"] = str(DATA)
os.environ["SAMPLE_FILE"] = str(DATA / "sample.bin")
os.environ["LOCK_DB_PATH"] = str(DATA / "locks.db")
os.environ["GRACE_PERIOD_SECONDS"] = "60"
os.environ["SAMPLE_FILE_SIZE"] = "1048576"

from fastapi.testclient import TestClient

from app import database as db
from app import main
from app.main import app

PASS, FAIL = 0, 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name}  {detail}")


def file_digest() -> str:
    return hashlib.sha256(Path(main.SAMPLE_FILE).read_bytes()).hexdigest()


def read_at(start: int, length: int) -> bytes:
    with open(main.SAMPLE_FILE, "rb") as fh:
        fh.seek(start)
        return fh.read(length)


def attempts() -> list[dict]:
    with db.get_conn() as conn:
        return [
            dict(r)
            for r in conn.execute("SELECT * FROM write_attempts ORDER BY id").fetchall()
        ]


def success_count() -> int:
    with db.get_conn() as conn:
        return conn.execute(
            "SELECT COUNT(*) AS n FROM write_attempts WHERE success = 1"
        ).fetchone()["n"]


def failure_count() -> int:
    with db.get_conn() as conn:
        return conn.execute(
            "SELECT COUNT(*) AS n FROM write_attempts WHERE success = 0"
        ).fetchone()["n"]


class Strike:
    """Patch a module attribute for one or more calls, then restore it."""

    def __init__(self, obj, name, replacement):
        self.obj, self.name, self.replacement = obj, name, replacement
        self.original = getattr(obj, name)

    def __enter__(self):
        setattr(self.obj, self.name, self.replacement)
        return self

    def __exit__(self, *exc):
        setattr(self.obj, self.name, self.original)
        return False


def partial_write_then_fail(fd: int, data: bytes) -> None:
    """Simulate the OS accepting only half the span before erroring."""
    half = len(data) // 2
    if half:
        os.write(fd, data[:half])
    raise OSError(28, "No space left on device (injected mid-span)")


def main_() -> None:
    with TestClient(app) as c:
        # A valid, covering lock for station A over [0, 128).
        r = c.post("/api/locks", json={"station_id": "A", "start": 0, "length": 128})
        check("setup: lock acquired", r.status_code == 201, r.text)
        lock_id = r.json()["id"]

        # A known-good baseline write so the file is not all zeros.
        r = c.post(
            "/api/write",
            json={"station_id": "A", "start": 0, "length": 32, "pattern": "BASE"},
        )
        check("baseline write succeeds", r.status_code == 200, r.text)
        baseline_digest = file_digest()
        baseline_bytes = Path(main.SAMPLE_FILE).read_bytes()
        baseline_success = success_count()

        # ------------------------------------------------------------------
        # Fault 1: partial write to the sample file
        # ------------------------------------------------------------------
        print("== Fault 1: sample file only partially written ==")
        before_fail = failure_count()
        with Strike(main, "_write_all", partial_write_then_fail):
            r = c.post(
                "/api/write",
                json={"station_id": "A", "start": 64, "length": 64, "pattern": "PART"},
            )
        check("partial write returns an error", r.status_code == 503, r.text)
        check("sample bytes unchanged after partial write", file_digest() == baseline_digest,
              "file digest changed")
        check("no success row added for partial write", success_count() == baseline_success,
              f"success went {baseline_success} -> {success_count()}")
        check("failure row recorded for partial write", failure_count() == before_fail + 1)
        last = attempts()[-1]
        check("failure row is success=0 and explains the fault",
              last["success"] == 0 and "No space left" in (last["reason"] or ""),
              last)

        # ------------------------------------------------------------------
        # Fault 2: bytes written, success record fails to commit
        # ------------------------------------------------------------------
        print("== Fault 2: SQLite success record commit fails ==")

        def commit_fails(conn):
            raise sqlite3.OperationalError("disk I/O error (injected at commit)")

        before_fail = failure_count()
        with Strike(main, "_commit_trial_record", commit_fails):
            r = c.post(
                "/api/write",
                json={"station_id": "A", "start": 64, "length": 64, "pattern": "DBFF"},
            )
        check("failed record commit returns an error", r.status_code == 503, r.text)
        check("sample bytes rolled back after record commit failure",
              file_digest() == baseline_digest, "file digest changed")
        check("no success row leaked for commit failure",
              success_count() == baseline_success,
              f"success went {baseline_success} -> {success_count()}")
        check("failure row recorded for commit failure", failure_count() == before_fail + 1)
        last = attempts()[-1]
        check("commit-failure row is success=0",
              last["success"] == 0 and "commit" in (last["reason"] or "").lower(), last)

        # ------------------------------------------------------------------
        # Fault 2c: target span on disk is short after the rename
        # ------------------------------------------------------------------
        print("== Fault 2c: post-commit verification sees a short span ==")
        before_fail = failure_count()
        real_read = main._read_span

        def short_target(path, start, length):
            data = real_read(path, start, length)
            if path == main.SAMPLE_FILE and start == 64 and length == 64:
                return data[:-1]  # simulate one byte missing on disk
            return data

        with Strike(main, "_read_span", short_target):
            r = c.post(
                "/api/write",
                json={"station_id": "A", "start": 64, "length": 64, "pattern": "SHORT"},
            )
        check("short target span returns an error", r.status_code == 503, r.text)
        check("short target span rolled back to baseline bytes",
              file_digest() == baseline_digest, "file digest changed")
        check("no success row for a span that did not fully land",
              success_count() == baseline_success,
              f"success went {baseline_success} -> {success_count()}")
        check("short-target failure audited", failure_count() == before_fail + 1)

        # ------------------------------------------------------------------
        # Fault 2b: commit persists the row but then raises
        # (worst case: success row would leak unless explicitly demoted)
        # ------------------------------------------------------------------
        print("== Fault 2b: commit persists then raises ==")
        before_fail = failure_count()

        def commit_then_raise(conn):
            conn.commit()
            raise sqlite3.OperationalError("connection dropped after commit")

        with Strike(main, "_commit_trial_record", commit_then_raise):
            r = c.post(
                "/api/write",
                json={"station_id": "A", "start": 64, "length": 64, "pattern": "LATE"},
            )
        check("post-commit error returns an error", r.status_code == 503, r.text)
        check("sample bytes rolled back after post-commit error",
              file_digest() == baseline_digest, "file digest changed")
        check("leaked success row was demoted, none remain",
              success_count() == baseline_success,
              f"success went {baseline_success} -> {success_count()}")
        new_failures = [a for a in attempts() if a["success"] == 0]
        check("post-commit failure audited", len(new_failures) >= 1)
        check("no success row for the [64,128) failed attempts",
              not any(a["success"] == 1 and a["start"] == 64 for a in attempts()))

        # ------------------------------------------------------------------
        # Recovery: fault cleared, retry with the same still-valid lock
        # ------------------------------------------------------------------
        print("== Recovery: retry with the same valid lock ==")
        r = c.post(
            "/api/write",
            json={"station_id": "A", "start": 64, "length": 64, "pattern": "RETRY"},
        )
        check("retry after fault succeeds", r.status_code == 200, r.text)
        check("retry returns success under the same lock",
              r.json()["lock_id"] == lock_id, r.text)
        expected = (b"RETRY" * 13)[:64]
        check("retry wrote the full target span", read_at(64, 64) == expected,
              read_at(64, 64)[:16])
        check("bytes outside the target span untouched",
              Path(main.SAMPLE_FILE).read_bytes()[:64] == baseline_bytes[:64]
              and Path(main.SAMPLE_FILE).read_bytes()[128:] == baseline_bytes[128:],
              "outside-span bytes changed")
        check("retry added exactly one success row", success_count() == baseline_success + 1)
        last = attempts()[-1]
        check("retry success row references the lock",
              last["success"] == 1 and last["lock_id"] == lock_id, last)

        # Coverage validation still applies on the same lock.
        after_retry = Path(main.SAMPLE_FILE).read_bytes()
        r = c.post(
            "/api/write",
            json={"station_id": "A", "start": 100, "length": 64, "pattern": "X"},
        )
        check("write past the lock's end still refused", r.status_code == 403, r.text)
        check("refused out-of-range write did not change bytes",
              Path(main.SAMPLE_FILE).read_bytes() == after_retry)
        r = c.post(
            "/api/write",
            json={"station_id": "B", "start": 0, "length": 8, "pattern": "X"},
        )
        check("write by a station without the lock still refused",
              r.status_code == 403, r.text)


if __name__ == "__main__":
    main_()
    print(f"\n{('ALL GREEN' if FAIL == 0 else 'FAILURES PRESENT')}: {PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)
