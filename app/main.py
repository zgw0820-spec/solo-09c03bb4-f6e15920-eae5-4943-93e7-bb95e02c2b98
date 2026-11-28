"""FastAPI drill page: byte-range locks on a shared NFS-style job index.

Scenario (printing-shop imposition stations):
  * stations acquire / release / reclaim byte-range locks on one sample file;
  * a trial write is allowed only when a *valid* lock held by that station
    fully covers the requested byte range;
  * after a service restart, previously held locks enter a grace period and
    can only be reclaimed by their original station; fresh applications are
    refused while the period is active;
  * a second restart inside the grace period preserves reclaimable locks and
    does not bring released ones back;
  * when every old lock is reclaimed or released, the period ends early;
  * when the deadline passes, un-reclaimed ranges are reallocatable and late
    reclaims are refused.
"""
from __future__ import annotations

import logging
import os
import shutil
import stat
import tempfile
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

try:  # POSIX advisory lock; the deployment target is Linux.
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    fcntl = None

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from . import database as db

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

GRACE_PERIOD_SECONDS = float(os.environ.get("GRACE_PERIOD_SECONDS", "60"))
DATA_DIR = os.environ.get("DATA_DIR", "/data")
SAMPLE_FILE = os.environ.get("SAMPLE_FILE", os.path.join(DATA_DIR, "sample.bin"))
SAMPLE_FILE_SIZE = int(os.environ.get("SAMPLE_FILE_SIZE", "1048576"))  # 1 MiB
MAX_LOCK_LENGTH = int(os.environ.get("MAX_LOCK_LENGTH", str(SAMPLE_FILE_SIZE)))

STATIC_DIR = os.path.join(os.path.dirname(__file__), "static")


# ---------------------------------------------------------------------------
# Request / response models
# ---------------------------------------------------------------------------

class LockRequest(BaseModel):
    station_id: str = Field(min_length=1, max_length=64)
    start: int = Field(ge=0)
    length: int = Field(ge=1)


class ReclaimRequest(BaseModel):
    station_id: str = Field(min_length=1, max_length=64)


class WriteRequest(BaseModel):
    station_id: str = Field(min_length=1, max_length=64)
    start: int = Field(ge=0)
    length: int = Field(ge=1)
    pattern: str | None = Field(default=None, max_length=32)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _row_to_lock(row) -> dict:
    return {
        "id": row["id"],
        "station_id": row["station_id"],
        "start": row["start"],
        "length": row["length"],
        "end": row["start"] + row["length"],
        "status": row["status"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def _validate_range(start: int, length: int) -> None:
    if start + length > SAMPLE_FILE_SIZE:
        raise HTTPException(
            status_code=422,
            detail=(
                f"range [{start}, {start + length}) exceeds sample file "
                f"size {SAMPLE_FILE_SIZE}"
            ),
        )
    if length > MAX_LOCK_LENGTH:
        raise HTTPException(
            status_code=422,
            detail=f"lock length {length} exceeds maximum {MAX_LOCK_LENGTH}",
        )


def _overlapping_active_lock(conn, start: int, length: int, exclude_id: int | None = None):
    """Return an active (held/reclaimable) lock overlapping [start, start+length)."""
    end = start + length
    sql = (
        "SELECT * FROM locks WHERE status IN ('held', 'reclaimable') "
        "AND start < ? AND (start + length) > ? "
        "ORDER BY id"
    )
    params: list = [end, start]
    if exclude_id is not None:
        sql = sql.replace("ORDER BY id", "AND id != ? ORDER BY id")
        params.append(exclude_id)
    return conn.execute(sql, params).fetchone()


def _state_payload(conn) -> dict:
    now = time.time()
    db.sweep_expired(conn, now)
    deadline = db.grace_deadline(conn)
    active = db.grace_active(conn, now)
    locks = [
        _row_to_lock(r)
        for r in conn.execute("SELECT * FROM locks ORDER BY id").fetchall()
    ]
    attempts = [
        dict(r)
        for r in conn.execute(
            "SELECT * FROM write_attempts ORDER BY id DESC LIMIT 20"
        ).fetchall()
    ]
    return {
        "now": now,
        "grace": {
            "active": active,
            "deadline": deadline,
            "remaining_seconds": max(0.0, deadline - now) if deadline and active else 0,
            "grace_period_seconds": GRACE_PERIOD_SECONDS,
            "reclaimable": db.reclaimable_count(conn),
        },
        "sample_file": {"path": SAMPLE_FILE, "size": SAMPLE_FILE_SIZE},
        "locks": locks,
        "recent_write_attempts": attempts,
    }


def _ensure_sample_file() -> None:
    Path(DATA_DIR).mkdir(parents=True, exist_ok=True)
    p = Path(SAMPLE_FILE)
    if not p.exists():
        with open(p, "wb") as fh:
            fh.truncate(SAMPLE_FILE_SIZE)


# ---------------------------------------------------------------------------
# Trial-write durability helpers
# ---------------------------------------------------------------------------

_log = logging.getLogger("lockdrill.write")

# Serializes the read-stage-rename sequence across threads and, via an
# advisory lock on a sidecar file, across processes sharing the volume.
_file_lock = threading.Lock()


@contextmanager
def _sample_file_guard():
    guard_path = f"{SAMPLE_FILE}.lock"
    try:
        Path(guard_path).parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(guard_path, os.O_RDWR | os.O_CREAT, 0o644)
    except OSError:
        fd = None
    try:
        with _file_lock:
            if fd is not None and fcntl is not None:
                fcntl.flock(fd, fcntl.LOCK_EX)
            try:
                yield
            finally:
                if fd is not None and fcntl is not None:
                    fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        if fd is not None:
            os.close(fd)


class WriteFailure(Exception):
    """The trial write could not be completed; the file was left untouched."""


class _TrialRefused(Exception):
    """No covering lock: the write is refused (403) and audited outside the tx."""

    def __init__(self, status: int, reason: str) -> None:
        super().__init__(reason)
        self.status = status
        self.reason = reason


@dataclass
class _SpanSnapshot:
    """Original bytes of the target span plus the staged replacement file."""

    path: str
    start: int
    length: int
    old_bytes: bytes
    tmp_path: str | None = None
    mode: int = 0o644


def _write_all(fd: int, data: bytes) -> None:
    """Write *data* in full, raising on a short/failed write.

    Kept as its own function so fault-injection tests can simulate a
    partial write without touching the rest of the write path.
    """
    view = memoryview(data)
    written = 0
    while written < len(view):
        n = os.write(fd, view[written:])
        if n <= 0:
            raise OSError("short write: no bytes accepted")
        written += n


def _fsync_dir(dirpath: str) -> None:
    """Best-effort directory fsync; never raises."""
    try:
        fd = os.open(dirpath, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        _log.warning("directory fsync failed for %s", dirpath)
    finally:
        os.close(fd)


def _read_span(path: str, start: int, length: int) -> bytes:
    with open(path, "rb") as fh:
        fh.seek(start)
        return fh.read(length)


def _stage_new_file(path: str, mutator) -> tuple[str, os.stat_result]:
    """Copy *path* to a private temp file and apply ``mutator(fh)``.

    Returns ``(tmp_path, original_stat)``.  The temp file is fsynced so its
    contents are durable before it is ever renamed into place.
    """
    p = Path(path)
    try:
        with open(p, "rb") as fh:
            st = os.fstat(fh.fileno())
    except OSError as exc:
        raise WriteFailure(f"cannot stat sample file: {exc}") from exc
    try:
        fd, tmp = tempfile.mkstemp(
            dir=str(p.parent), prefix=f".{p.name}.", suffix=".tmp"
        )
    except OSError as exc:
        raise WriteFailure(f"cannot create temp file: {exc}") from exc
    try:
        with os.fdopen(fd, "r+b") as out:
            try:
                os.fchmod(out.fileno(), stat.S_IMODE(st.st_mode))
            except OSError:
                pass
            with open(p, "rb") as src:
                shutil.copyfileobj(src, out)
            mutator(out)
            out.flush()
            os.fsync(out.fileno())
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    return tmp, st


def _replace_file(tmp: str, path: str, original_mode: int) -> None:
    """Atomically rename *tmp* over *path* and fsync the directory."""
    try:
        os.replace(tmp, path)
    except OSError as exc:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise WriteFailure(f"atomic replace failed: {exc}") from exc
    _fsync_dir(str(Path(path).parent))


def _prepare_span(path: str, start: int, payload: bytes) -> _SpanSnapshot:
    """Stage ``[start, start+len(payload))`` replacement without exposing it.

    The original bytes of the span are captured in the returned snapshot;
    the caller must either call :func:`_commit_span` (exposing the new bytes)
    or :func:`_discard_span` (leaving the file untouched).
    """
    try:
        old_bytes = _read_span(path, start, len(payload))
    except OSError as exc:
        raise WriteFailure(f"cannot read sample file: {exc}") from exc
    if len(old_bytes) != len(payload):
        raise WriteFailure(
            f"span [{start}, {start + len(payload)}) is outside the sample file"
        )
    snapshot = _SpanSnapshot(str(path), start, len(payload), old_bytes)

    def mutator(out) -> None:
        out.seek(start)
        try:
            _write_all(out.fileno(), payload)
        except OSError as exc:
            raise WriteFailure(f"staging write failed: {exc}") from exc

    tmp, st = _stage_new_file(path, mutator)
    snapshot.tmp_path = tmp
    snapshot.mode = stat.S_IMODE(st.st_mode)
    try:
        landed = _read_span(tmp, start, len(payload))
    except OSError as exc:
        _discard_span(snapshot)
        raise WriteFailure(f"verification read failed: {exc}") from exc
    if landed != payload:
        _discard_span(snapshot)
        raise WriteFailure(
            "verification failed: staged span does not match the payload"
        )
    return snapshot

def _commit_span(snapshot: _SpanSnapshot) -> None:
    _replace_file(snapshot.tmp_path, snapshot.path, snapshot.mode)
    snapshot.tmp_path = None


def _discard_span(snapshot: _SpanSnapshot) -> None:
    if snapshot.tmp_path is not None:
        try:
            os.unlink(snapshot.tmp_path)
        except OSError:
            pass
        snapshot.tmp_path = None


def _rewrite_span(path: str, start: int, payload: bytes) -> None:
    """Unconditionally replace a span (used for rollback after a failed commit)."""
    def mutator(out) -> None:
        out.seek(start)
        try:
            _write_all(out.fileno(), payload)
        except OSError as exc:
            raise WriteFailure(f"rollback write failed: {exc}") from exc

    tmp, st = _stage_new_file(path, mutator)
    _replace_file(tmp, path, stat.S_IMODE(st.st_mode))


def _commit_trial_record(conn) -> None:
    """Commit hook for the success record (patchable in fault tests)."""
    conn.commit()


def _fail_span(snapshot: _SpanSnapshot) -> None:
    """Ensure a snapshot leaves no trace of a failed write.

    If the staged file was never renamed, the sample file is untouched and
    the temp file is simply removed.  If the rename already happened, the
    original bytes are atomically written back.  Failures during restoration
    are logged and never crash the request handler.
    """
    if snapshot.tmp_path is not None:
        _discard_span(snapshot)
        return
    try:
        with _sample_file_guard():
            _rewrite_span(snapshot.path, snapshot.start, snapshot.old_bytes)
    except Exception:  # noqa: BLE001 - never mask the original write error
        _log.exception(
            "CRITICAL: failed to restore bytes [%d, %d) after a failed trial "
            "write; manual repair may be required",
            snapshot.start,
            snapshot.start + snapshot.length,
        )


def _record_write_failure(
    lock_id: int | None,
    req: WriteRequest,
    reason: str,
    attempt_id: int | None = None,
) -> None:
    """Guarantee a failed trial leaves no success row, in its own transaction.

    If the success row might have leaked (commit raised after partially
    succeeding), pass ``attempt_id``: that exact row is flipped to failure.
    Otherwise a fresh ``success = 0`` row is appended.  Audit problems are
    logged, never allowed to mask the original error.
    """
    try:
        with db.transaction() as conn:
            if attempt_id is not None:
                cur = conn.execute(
                    "UPDATE write_attempts SET success = 0, reason = ? "
                    "WHERE id = ?",
                    (reason, attempt_id),
                )
                if cur.rowcount:
                    return
            conn.execute(
                "INSERT INTO write_attempts(lock_id, station_id, start, length, "
                "success, reason, created_at) VALUES(?, ?, ?, ?, 0, ?, ?)",
                (lock_id, req.station_id, req.start, req.length, reason, time.time()),
            )
    except Exception:  # noqa: BLE001 - audit must not mask the write error
        _log.exception("could not persist failed write attempt audit row")


# ---------------------------------------------------------------------------
# Application
# ---------------------------------------------------------------------------

app = FastAPI(title="Imposition Range-Lock Drill", version="1.0.0")
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.on_event("startup")
def on_startup() -> None:
    """(Re)start handling: enter a fresh grace period over old held locks."""
    db.init_db()
    _ensure_sample_file()
    now = time.time()
    with db.transaction() as conn:
        # Held locks from the previous process life become reclaimable.
        # Reclaimable locks survive a second restart; released/expired stay
        # terminal and never come back.
        conn.execute(
            "UPDATE locks SET status = 'reclaimable', updated_at = ? "
            "WHERE status = 'held'",
            (now,),
        )
        waiting = db.reclaimable_count(conn)
        if waiting > 0:
            db.set_meta(
                conn, "grace_deadline", str(now + GRACE_PERIOD_SECONDS)
            )
        else:
            # Nothing to wait for: applications stay open.
            conn.execute("DELETE FROM meta WHERE key = 'grace_deadline'")


@app.get("/")
def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))


@app.get("/api/state")
def get_state():
    with db.get_conn() as conn:
        return _state_payload(conn)


@app.post("/api/locks", status_code=201)
def acquire_lock(req: LockRequest):
    _validate_range(req.start, req.length)
    now = time.time()
    with db.transaction() as conn:
        db.sweep_expired(conn, now)
        if db.grace_active(conn, now):
            deadline = db.grace_deadline(conn)
            raise HTTPException(
                status_code=409,
                detail=(
                    "grace period active after restart: existing stations must "
                    f"reclaim their locks first ({max(0.0, deadline - now):.1f}s "
                    "remaining); new lock applications are refused"
                ),
            )
        clash = _overlapping_active_lock(conn, req.start, req.length)
        if clash is not None:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"overlaps active lock #{clash['id']} "
                    f"[{clash['start']}, {clash['start'] + clash['length']}) "
                    f"held/reclaimable by station '{clash['station_id']}'"
                ),
            )
        cur = conn.execute(
            "INSERT INTO locks(station_id, start, length, status, created_at, updated_at) "
            "VALUES(?, ?, ?, 'held', ?, ?)",
            (req.station_id, req.start, req.length, now, now),
        )
        row = conn.execute("SELECT * FROM locks WHERE id = ?", (cur.lastrowid,)).fetchone()
        return _row_to_lock(row)


@app.post("/api/locks/{lock_id}/reclaim")
def reclaim_lock(lock_id: int, req: ReclaimRequest):
    now = time.time()
    with db.transaction() as conn:
        db.sweep_expired(conn, now)
        row = conn.execute("SELECT * FROM locks WHERE id = ?", (lock_id,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail=f"lock #{lock_id} not found")
        if row["status"] == "held":
            if row["station_id"] == req.station_id:
                raise HTTPException(
                    status_code=409, detail=f"lock #{lock_id} is already held by you"
                )
            raise HTTPException(
                status_code=409, detail=f"lock #{lock_id} is currently held"
            )
        if row["status"] == "released":
            raise HTTPException(
                status_code=409,
                detail=f"lock #{lock_id} was released and cannot be reclaimed",
            )
        if row["status"] == "expired":
            raise HTTPException(
                status_code=410,
                detail=(
                    f"grace period ended before reclaim: lock #{lock_id} expired "
                    "and its range may have been reallocated; late reclaim refused"
                ),
            )
        # status == reclaimable
        if not db.grace_active(conn, now):
            # Defensive: sweep should normally have marked it expired already.
            raise HTTPException(
                status_code=410,
                detail=f"grace period not active; lock #{lock_id} cannot be reclaimed",
            )
        if row["station_id"] != req.station_id:
            raise HTTPException(
                status_code=403,
                detail=(
                    f"lock #{lock_id} belongs to station '{row['station_id']}'; "
                    f"station '{req.station_id}' may not reclaim it"
                ),
            )
        conn.execute(
            "UPDATE locks SET status = 'held', updated_at = ? WHERE id = ?",
            (now, lock_id),
        )
        # Early reopening: no more waiting locks -> grace period ends now.
        if db.reclaimable_count(conn) == 0:
            conn.execute("DELETE FROM meta WHERE key = 'grace_deadline'")
        new_row = conn.execute("SELECT * FROM locks WHERE id = ?", (lock_id,)).fetchone()
        return _row_to_lock(new_row)


@app.post("/api/locks/{lock_id}/release")
def release_lock(lock_id: int, req: ReclaimRequest):
    now = time.time()
    with db.transaction() as conn:
        db.sweep_expired(conn, now)
        row = conn.execute("SELECT * FROM locks WHERE id = ?", (lock_id,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail=f"lock #{lock_id} not found")
        if row["station_id"] != req.station_id:
            raise HTTPException(
                status_code=403,
                detail=(
                    f"lock #{lock_id} belongs to station '{row['station_id']}'; "
                    f"station '{req.station_id}' may not release it"
                ),
            )
        if row["status"] == "released":
            raise HTTPException(
                status_code=409, detail=f"lock #{lock_id} is already released"
            )
        if row["status"] == "expired":
            raise HTTPException(
                status_code=410, detail=f"lock #{lock_id} already expired"
            )
        was_reclaimable = row["status"] == "reclaimable"
        conn.execute(
            "UPDATE locks SET status = 'released', updated_at = ? WHERE id = ?",
            (now, lock_id),
        )
        # Releasing the last waiting old lock also ends the grace period early.
        if was_reclaimable and db.reclaimable_count(conn) == 0:
            conn.execute("DELETE FROM meta WHERE key = 'grace_deadline'")
        new_row = conn.execute("SELECT * FROM locks WHERE id = ?", (lock_id,)).fetchone()
        return _row_to_lock(new_row)


@app.post("/api/write")
def trial_write(req: WriteRequest):
    """Attempt to write a byte span; succeeds only under a covering valid lock.

    All-or-nothing semantics:
      * the replacement span is assembled in a private temp file, fsynced and
        verified, then atomically renamed over the sample file;
      * any failure up to that rename leaves the sample file's original bytes
        untouched (the temp file is discarded);
      * if the SQLite success record cannot be committed afterwards, the
        original span is atomically written back before the error is reported;
      * success (HTTP 200) is returned only after the full target span is in
        place *and* its audit record is committed.  A failed trial leaves a
        ``success = 0`` audit row, never a success row.
    """
    _validate_range(req.start, req.length)
    now = time.time()
    lock_id: int | None = None
    snapshot: _SpanSnapshot | None = None
    attempt_id: int | None = None
    try:
        with db.transaction() as conn:
            db.sweep_expired(conn, now)
            row = conn.execute(
                "SELECT * FROM locks WHERE status = 'held' AND station_id = ? "
                "AND start <= ? AND (start + length) >= ? ORDER BY id LIMIT 1",
                (req.station_id, req.start, req.start + req.length),
            ).fetchone()
            if row is None:
                raise _TrialRefused(
                    403,
                    f"station '{req.station_id}' holds no valid lock covering "
                    f"[{req.start}, {req.start + req.length}); write refused",
                )
            lock_id = row["id"]

            pattern = (req.pattern or req.station_id)
            filler = pattern.encode("utf-8", errors="replace")[:32] or b"X"
            payload = (filler * ((req.length // len(filler)) + 1))[: req.length]

            # The whole read-copy-rename sequence is serialized so concurrent
            # writes to disjoint spans cannot lose each other's bytes.
            with _sample_file_guard():
                snapshot = _prepare_span(SAMPLE_FILE, req.start, payload)
                # Expose the fully verified new bytes, then read the target
                # span back from the file that is actually in place.  Only a
                # fully landed span may proceed to the success record.
                _commit_span(snapshot)
                try:
                    committed = _read_span(SAMPLE_FILE, req.start, req.length)
                except OSError as exc:
                    raise WriteFailure(
                        f"post-commit verification read failed: {exc}"
                    ) from exc
                if committed != payload:
                    raise WriteFailure(
                        "post-commit verification failed: target span on disk "
                        "does not match the payload"
                    )
            attempt_id = conn.execute(
                "INSERT INTO write_attempts(lock_id, station_id, start, length, "
                "success, reason, created_at) VALUES(?, ?, ?, ?, 1, ?, ?)",
                (
                    lock_id,
                    req.station_id,
                    req.start,
                    req.length,
                    f"written under lock #{lock_id}",
                    now,
                ),
            ).lastrowid
            _commit_trial_record(conn)
    except WriteFailure as exc:
        if snapshot is not None:
            _fail_span(snapshot)
        reason = (
            f"trial write by station '{req.station_id}' under lock #{lock_id} "
            f"failed before commit and left the file untouched: {exc}"
        )
        _record_write_failure(lock_id, req, reason)
        raise HTTPException(status_code=503, detail=reason) from exc
    except _TrialRefused as exc:
        _record_write_failure(None, req, exc.reason)
        raise HTTPException(status_code=exc.status, detail=exc.reason) from exc
    except BaseException as exc:
        # The DB transaction was rolled back, so no success row survives.
        # Put the sample file's previous bytes back as well, unless the
        # staged bytes were never exposed.
        if snapshot is not None:
            _fail_span(snapshot)
        _record_write_failure(
            lock_id,
            req,
            f"trial write by station '{req.station_id}' under lock #{lock_id} "
            f"failed to commit and was rolled back: {exc}",
            attempt_id=attempt_id,
        )
        if isinstance(exc, HTTPException):
            raise
        raise HTTPException(
            status_code=503,
            detail=(
                "trial write failed; bytes were restored to their previous "
                f"values and no success record was kept ({exc.__class__.__name__})"
            ),
        ) from exc
    finally:
        if snapshot is not None:
            _discard_span(snapshot)

    return JSONResponse(
        status_code=200,
        content={
            "success": True,
            "lock_id": lock_id,
            "station_id": req.station_id,
            "start": req.start,
            "length": req.length,
            "bytes_written": req.length,
        },
    )
