"""Launch the app for fault drills, injecting a failure via FAULT_MODE.

FAULT_MODE values:
  write      -> _write_all accepts half the span and then raises ENOSPC
  commit     -> the success-record commit raises after being issued
  commitlate -> the success-record commit persists and then raises

A fault only fires while the sentinel file ``<DATA_DIR>/FAULT_ARMED`` exists,
so the drill can record a clean baseline first and then arm the fault for the
next trial write.  Nothing here is imported by the service itself; the Docker
image runs the normal ``app.main:app`` entry point unchanged.
"""
from __future__ import annotations

import os
import sqlite3
from pathlib import Path

from app import main

_armed = Path(os.environ.get("DATA_DIR", "/data")) / "FAULT_ARMED"


def _maybe_armed() -> bool:
    return _armed.exists()


def _partial(fd: int, data: bytes) -> None:
    if not _maybe_armed():
        return main._real_write_all(fd, data)
    half = len(data) // 2
    if half:
        os.write(fd, data[:half])
    raise OSError(28, "No space left on device (injected)")


def _commit(conn) -> None:
    if not _maybe_armed():
        return main._real_commit_trial_record(conn)
    raise sqlite3.OperationalError("disk I/O error (injected at commit)")


def _commit_late(conn) -> None:
    if not _maybe_armed():
        return main._real_commit_trial_record(conn)
    conn.commit()
    raise sqlite3.OperationalError("connection dropped after commit (injected)")


# Remember the real implementations before patching anything.
main._real_write_all = main._write_all
main._real_commit_trial_record = main._commit_trial_record

_mode = os.environ.get("FAULT_MODE", "none")
if _mode == "write":
    main._write_all = _partial
elif _mode == "commit":
    main._commit_trial_record = _commit
elif _mode == "commitlate":
    main._commit_trial_record = _commit_late

app = main.app
