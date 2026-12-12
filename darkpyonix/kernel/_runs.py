"""Run logs beside the notebook file and the ``__runs__`` magic (SPEC FR-R1, FR-R2, FR-R3, FR-R5).

Standard library only; Python 3.8+.

Layout (INTENT D8)::

    <dir of file>/__runs__/<file name>/<session_id>.ipynb        one kernel session = one record
    <dir of file>/__runs__/<file name>/<session_id>.cell<i>.log  FR-R5 overflow of cell i's streams
    <dir of file>/__runs__/<file name>/index.json                run summaries, newest first

A session starts at kernel start or restart; its id is the run id of its first run. A cell
run again in the same session replaces its outputs (FR-R1).

``__runs__/`` is tracked by Git by default; this module never writes a ``.gitignore``.

Threading: ``RunStore.update`` only marks the run's session dirty; a daemon writer thread
rewrites the record at most once per second. ``begin`` and ``finish`` write synchronously. Every write is
atomic (temporary file in the same directory, then ``os.replace``). The writer snapshots the
``Run`` while the executor may still append outputs; output dicts must therefore not be
mutated in place after they are appended (replace the list item instead, or append a new one).
A snapshot that races with such a mutation is retried on the next tick.
"""
from __future__ import annotations

import copy
import json
import os
import re
import secrets
import threading
import time
from typing import Any, Dict, List, Optional, Tuple, Union

from darkpyonix._model import CellRecord, Run
from darkpyonix._protocol import DKPError

RUNS_DIRNAME = "__runs__"
INDEX_NAME = "index.json"
# FR-R2: a running log is rewritten this often, measured from the start of one snapshot to
# the start of the next. Below 1 s so that output reaches the disk within 1 s even after the
# capture router's poll delay and the write itself.
WRITE_INTERVAL = 0.8
# FR-R2: output older than 1 s must be in the log when the kernel is killed. A snapshot only becomes
# visible once it is rendered and replaced, so the oldest missing output is WRITE_INTERVAL plus the
# time that write took. The schedule shrinks the interval when writes are slow to stay inside this.
STALENESS_BUDGET = 0.85
MIN_WRITE_INTERVAL = 0.25
DEFAULT_OUTPUT_LIMIT = 16 * 1024 * 1024  # FR-R5
OUTPUT_LIMIT_ENV = "DARKPYONIX_RUN_OUTPUT_LIMIT"
UNFINISHED = ("queued", "running")

_RUN_ID_RE = re.compile(r"^[0-9]{8}-[0-9]{6}-[0-9a-f]{4}$")
_TMP_RE = re.compile(r"^.+\.[0-9a-f]{8}\.tmp$")


def next_write_interval(write_took: float) -> float:
    """Choose the next snapshot interval from the previous write duration."""
    return min(WRITE_INTERVAL, max(MIN_WRITE_INTERVAL, STALENESS_BUDGET - write_took))


def runs_dir_for(path: str) -> str:
    """``<dir of file>/__runs__/<file name>/`` (INTENT D8). Not created."""
    full = os.path.abspath(path)
    return os.path.join(os.path.dirname(full), RUNS_DIRNAME, os.path.basename(full)) + os.sep


def output_limit() -> int:
    """``DARKPYONIX_RUN_OUTPUT_LIMIT`` in bytes (default 16 MiB)."""
    raw = os.environ.get(OUTPUT_LIMIT_ENV)
    if raw:
        try:
            value = int(raw)
            if value > 0:
                return value
        except ValueError:
            pass
    return DEFAULT_OUTPUT_LIMIT


# ---------------------------------------------------------------- notebook form (FR-R1)

def _cell_id(session_id: str, index: int, used: set) -> str:
    """A valid nbformat 4.5 cell id ([a-zA-Z0-9-_]{1,64}), deterministic from session+index."""
    base = "%s-c%d" % (session_id, index)
    cid, n = base, 1
    while cid in used:
        cid = "%s-%d" % (base, n)
        n += 1
    used.add(cid)
    return cid


def _summary(run_meta: Dict[str, Any], session_id: Optional[str]) -> Dict[str, Any]:
    """RunSummary (without ``path``) from a run's fields and its session id."""
    started, ended = run_meta.get("started_at"), run_meta.get("ended_at")
    return {
        "run_id": run_meta.get("run_id"), "session_id": session_id,
        "status": run_meta.get("status"),
        "mode": run_meta.get("mode"), "cells": list(run_meta.get("cells") or []),
        "params": dict(run_meta.get("params") or {}),
        "started_at": started, "ended_at": ended, "duration": _duration(started, ended),
        "started_by": run_meta.get("started_by"), "interrupted_by": run_meta.get("interrupted_by"),
    }


def _parse_iso(value: Optional[str]) -> Optional[float]:
    if not value:
        return None
    try:
        import datetime
        t = datetime.datetime.strptime(value.rstrip("Z")[:23], "%Y-%m-%dT%H:%M:%S.%f")
        return (t - datetime.datetime(1970, 1, 1)).total_seconds()
    except ValueError:
        return None


def _duration(started: Optional[str], ended: Optional[str]) -> Optional[float]:
    a, b = _parse_iso(started), _parse_iso(ended)
    if a is None or b is None:
        return None
    return round(b - a, 3)


def _iso_from_epoch(t: float) -> str:
    import datetime
    d = datetime.datetime.fromtimestamp(t, datetime.timezone.utc)
    return d.strftime("%Y-%m-%dT%H:%M:%S.") + "%03dZ" % (d.microsecond // 1000)


def _spill(session_id: str, index: int, outputs: List[Dict[str, Any]],
           limit: int) -> Tuple[List[Dict[str, Any]], str]:
    """Keep at most ``limit`` UTF-8 bytes of stream text; return (outputs, excess text).

    Outputs are already copies. The kept part is cut at a character boundary, followed by
    one stream line naming the sidecar file. Non-stream outputs are kept in place.
    """
    total = 0
    for o in outputs:
        if o.get("output_type") == "stream":
            total += len(_text(o).encode("utf-8"))
    if total <= limit:
        return outputs, ""
    kept = []          # type: List[Dict[str, Any]]
    excess = []        # type: List[str]
    budget = limit
    notice_at = None   # type: Optional[int]
    notice_name = "stdout"
    for o in outputs:
        if o.get("output_type") != "stream":
            kept.append(o)
            continue
        text = _text(o)
        if budget <= 0:
            excess.append(text)
            continue
        data = text.encode("utf-8")
        if len(data) <= budget:
            kept.append(o)
            budget -= len(data)
            continue
        head = data[:budget].decode("utf-8", "ignore")
        budget = 0
        if head:
            o = dict(o, text=head)
            kept.append(o)
        excess.append(text[len(head):])
        notice_at = len(kept)
        notice_name = o.get("name", "stdout")
    rest = "".join(excess)
    notice = {
        "output_type": "stream", "name": notice_name,
        "text": "\n[darkpyonix] stream output over %d bytes; the remaining %d bytes are in %s\n"
                % (limit, len(rest.encode("utf-8")), sidecar_name(session_id, index)),
    }
    kept.insert(notice_at if notice_at is not None else len(kept), notice)
    return kept, rest


def _text(output: Dict[str, Any]) -> str:
    text = output.get("text", "")
    return "".join(text) if isinstance(text, list) else str(text)


def sidecar_name(session_id: str, index: int) -> str:
    """``<session_id>.cell<index>.log`` (FR-R5)."""
    return "%s.cell%d.log" % (session_id, index)


class Session(object):
    """One kernel session's record (FR-R1): every run from a kernel start or restart.

    ``cells`` holds, per file cell index, the newest record of a finished run and that run's
    id; cells of runs still going are laid over it when the record is rendered.
    """

    __slots__ = ("session_id", "started_at", "cells", "summaries", "latest", "active")

    def __init__(self, first: Run) -> None:
        self.session_id = first.run_id
        self.started_at = first.started_at
        self.cells = {}         # type: Dict[int, Tuple[CellRecord, str]]
        self.summaries = {}     # type: Dict[str, Dict[str, Any]]  finished runs
        self.latest = first     # the most recently begun run
        self.active = {}        # type: Dict[str, Run]

    def run_summaries(self) -> List[Dict[str, Any]]:
        out = dict(self.summaries)
        for run in self.active.values():
            out[run.run_id] = _summary(to_notebook_meta(run), self.session_id)
        return sorted(out.values(), key=_sort_key, reverse=True)

    def merged_cells(self) -> List[Tuple[CellRecord, str]]:
        merged = dict(self.cells)
        for run in sorted(self.active.values(), key=lambda r: (r.started_at or "", r.run_id)):
            for rec in list(run.cells):
                merged[rec.index] = (rec, run.run_id)
        return [merged[i] for i in sorted(merged)]


_RUN_FIELDS = ("run_id", "status", "mode", "cells", "params", "started_at", "ended_at",
               "started_by", "interrupted_by")


def _render(session: Session, limit: Optional[int]
            ) -> Tuple[Dict[str, Any], Dict[int, Tuple[str, str]]]:
    """The session record notebook, and per cell index (run id, stream text spilled past
    ``limit``)."""
    run = session.latest
    python = copy.deepcopy(run.python) if run.python else {}
    meta = {
        "session_id": session.session_id, "session_started_at": session.started_at,
        "kernel_id": run.kernel_id, "file": run.file, "file_sha256": run.file_sha256,
        "python": python, "host": run.host,
    }  # type: Dict[str, Any]
    meta.update(to_notebook_meta(run))
    meta["runs"] = session.run_summaries()
    cells = []
    spilled = {}  # type: Dict[int, Tuple[str, str]]
    used = set()  # type: set
    for rec, run_id in session.merged_cells():
        outputs = copy.deepcopy(list(rec.outputs))
        if limit is not None:
            outputs, rest = _spill(session.session_id, rec.index, outputs, limit)
            if rest:
                spilled[rec.index] = (run_id, rest)
        dp = {
            "index": rec.index, "type": rec.type, "title": rec.title,
            "source_sha256": rec.source_sha256, "status": rec.status,
            "started_at": rec.started_at, "ended_at": rec.ended_at, "run_id": run_id,
        }  # type: Dict[str, Any]
        if rec.cell_id:
            dp["id"] = rec.cell_id
        cells.append({
            "cell_type": "code",
            "id": _cell_id(session.session_id, rec.index, used),
            "metadata": {"darkpyonix": dp},
            "source": rec.source,
            "execution_count": rec.execution_count,
            "outputs": outputs,
        })
    nb = {
        "nbformat": 4, "nbformat_minor": 5,
        "metadata": {
            "kernelspec": {"name": "python3", "display_name": "Python 3", "language": "python"},
            "language_info": {"name": "python", "version": str(python.get("version", ""))},
            "darkpyonix": meta,
        },
        "cells": cells,
    }
    return nb, spilled


def to_notebook(run: Run) -> Dict[str, Any]:
    """The record of a session holding only ``run`` (FR-R1), outputs in full (no FR-R5 spill)."""
    session = Session(run)
    session.active[run.run_id] = run
    return _render(session, None)[0]


def _view_of(nb: Dict[str, Any], summary: Dict[str, Any]) -> Dict[str, Any]:
    """The session record ``nb`` read as the run ``summary`` (FR-R1): run fields replaced."""
    meta = nb.get("metadata", {}).get("darkpyonix")
    if isinstance(meta, dict) and meta.get("run_id") != summary.get("run_id"):
        for key in _RUN_FIELDS:
            meta[key] = copy.deepcopy(summary.get(key))
    return nb


def _migrate(nb: Any) -> bool:
    """Turn a record from before #196 (one run per file, no ``session_id``) into a session
    record holding that run. True if ``nb`` changed. Removed on 2027-06-30 (SPEC FR-R1)."""
    try:
        meta = nb["metadata"]["darkpyonix"]
    except (KeyError, TypeError):
        return False
    if not isinstance(meta, dict) or "session_id" in meta or not meta.get("run_id"):
        return False
    sid = meta["run_id"]
    meta["session_id"] = sid
    meta["session_started_at"] = meta.get("started_at")
    meta["runs"] = [_summary(meta, sid)]
    for cell in nb.get("cells") or []:
        dp = (cell.get("metadata") or {}).get("darkpyonix") if isinstance(cell, dict) else None
        if isinstance(dp, dict):
            dp.setdefault("run_id", sid)
    return True


# ---------------------------------------------------------------- files

def _write_atomic(path: str, data: bytes) -> None:
    tmp = "%s.%s.tmp" % (path, secrets.token_hex(4))
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    try:
        view = memoryview(data)
        while view:
            n = os.write(fd, view)
            view = view[n:]
    except BaseException:
        os.close(fd)
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    os.close(fd)
    os.replace(tmp, path)


def _dumps(obj: Any) -> bytes:
    return json.dumps(obj, ensure_ascii=False, indent=1).encode("utf-8")


def _read_json(path: str) -> Any:
    with open(path, "rb") as f:
        return json.loads(f.read().decode("utf-8"))


def _sort_key(summary: Dict[str, Any]) -> Tuple[str, str]:
    return (summary.get("started_at") or "", summary.get("run_id") or "")


# ---------------------------------------------------------------- store (FR-R1, FR-R2, FR-R5)

class RunStore(object):
    """Run records of one notebook file, written by the kernel that owns the file.

    One record per kernel session (FR-R1): the first run after a kernel start or
    ``new_session()`` opens it, later runs of the session go into the same file.
    """

    def __init__(self, file_path: str, kernel_id: str) -> None:
        self.file_path = os.path.abspath(file_path)
        self.kernel_id = kernel_id
        self.dir = runs_dir_for(self.file_path)
        self.limit = output_limit()
        self._lock = threading.RLock()        # guards the fields below and every file write
        self._cond = threading.Condition(threading.Lock())
        self._session = None                  # type: Optional[Session]  this kernel's session
        self._active = {}                     # type: Dict[str, Run]      begun, not finished
        self._session_of = {}                 # type: Dict[str, Session]  per active run
        self._dirty = {}                      # type: Dict[str, Session]
        self._spilled = {}                    # type: Dict[Tuple[str, int], Tuple[str, int]]
        self._last_write = 0.0
        self._write_took = 0.0
        self._writer = None                   # type: Optional[threading.Thread]

    # ---- paths

    def path_of(self, session_id: str) -> str:
        return os.path.join(self.dir, session_id + ".ipynb")

    def _ensure_dir(self) -> None:
        os.makedirs(self.dir, exist_ok=True)

    # ---- sessions

    def new_session(self) -> None:
        """End this kernel's session: the next run opens a new record (kernel restart)."""
        with self._lock:
            self._session = None

    # ---- writing

    def begin(self, run: Run) -> None:
        """Add ``run`` to the session record, write it now and add the run to index.json."""
        with self._lock:
            if self._session is None:
                self._session = Session(run)
            session = self._session
            session.latest = run
            session.active[run.run_id] = run
            self._active[run.run_id] = run
            self._session_of[run.run_id] = session
            with self._cond:
                self._dirty.pop(session.session_id, None)
            self._write(session)
            self._index_put(_summary(to_notebook_meta(run), session.session_id))

    def update(self, run: Run) -> None:
        """Mark ``run`` changed. The record is rewritten within ``WRITE_INTERVAL``, never more often."""
        session = self._session_of.get(run.run_id)
        if session is None:
            return
        with self._cond:
            self._dirty[session.session_id] = session
            if self._writer is None or not self._writer.is_alive():
                self._writer = threading.Thread(target=self._write_loop,
                                                name="darkpyonix-runlog", daemon=True)
                self._writer.start()
            self._cond.notify()

    def finish(self, run: Run) -> None:
        """Fold ``run`` into its session, write the record now and update index.json."""
        with self._lock:
            session = self._session_of.pop(run.run_id, None)
            if session is None:
                return
            for rec in list(run.cells):
                session.cells[rec.index] = (rec, run.run_id)
            session.active.pop(run.run_id, None)
            summary = _summary(to_notebook_meta(run), session.session_id)
            session.summaries[run.run_id] = summary
            self._active.pop(run.run_id, None)
            with self._cond:
                self._dirty.pop(session.session_id, None)
            self._write(session)
            self._index_put(summary)

    def flush(self) -> None:
        """Write every pending update now (e.g. before the kernel exits)."""
        with self._cond:
            pending = list(self._dirty.values())
            self._dirty.clear()
        with self._lock:
            for session in pending:
                self._write(session)

    def _write_loop(self) -> None:
        while True:
            with self._cond:
                while not self._dirty:
                    if not self._cond.wait(timeout=30.0) and not self._dirty:
                        self._writer = None
                        return
                interval = next_write_interval(self._write_took)
                wait = self._last_write + interval - time.monotonic()
                if wait > 0:
                    self._cond.wait(timeout=wait)
                    continue
                pending = list(self._dirty.values())
                self._dirty.clear()
            with self._lock:
                for session in pending:
                    if not session.active:
                        continue          # finish() wrote the final record
                    try:
                        self._write(session)
                    except RuntimeError:  # a container changed during the snapshot
                        with self._cond:
                            self._dirty.setdefault(session.session_id, session)
                    except OSError:
                        pass              # disk trouble: the next update retries

    def _write(self, session: Session) -> None:
        """Render and write ``session`` atomically, writing FR-R5 overflow first. Holds _lock."""
        self._last_write = time.monotonic()   # the schedule follows snapshots (FR-R2)
        nb, spilled = _render(session, self.limit)
        self._ensure_dir()
        for index, (run_id, rest) in spilled.items():
            key = (session.session_id, index)
            owner, done = self._spilled.get(key, (run_id, 0))
            if owner != run_id:
                done = 0                      # a re-run cell: its sidecar starts again
            if len(rest) > done or owner != run_id:
                with open(os.path.join(self.dir, sidecar_name(session.session_id, index)),
                          "a" if done else "w", encoding="utf-8", newline="") as f:
                    f.write(rest[done:])
                self._spilled[key] = (run_id, len(rest))
        _write_atomic(self.path_of(session.session_id), _dumps(nb))
        self._write_took = time.monotonic() - self._last_write

    # ---- index.json

    def _index_path(self) -> str:
        return os.path.join(self.dir, INDEX_NAME)

    def _record_ids(self) -> List[str]:
        try:
            names = os.listdir(self.dir)
        except OSError:
            return []
        return [n[:-6] for n in names if n.endswith(".ipynb") and _RUN_ID_RE.match(n[:-6])]

    def _load_record(self, session_id: str) -> Dict[str, Any]:
        """A record from disk, migrated once if it predates sessions (FR-R1)."""
        path = self.path_of(session_id)
        nb = _read_json(path)
        if _migrate(nb):
            try:
                _write_atomic(path, _dumps(nb))
            except OSError:
                pass
        return nb

    def _index_load(self) -> List[Dict[str, Any]]:
        """Summaries newest first; rebuilt from the records if index.json is missing, corrupt
        or does not list exactly the records on disk."""
        ids = set(self._record_ids())
        runs = None  # type: Optional[List[Dict[str, Any]]]
        try:
            data = _read_json(self._index_path())
            if isinstance(data, dict) and isinstance(data.get("runs"), list):
                runs = [r for r in data["runs"] if isinstance(r, dict) and r.get("run_id")]
        except (OSError, ValueError):
            runs = None
        if (runs is not None and all(r.get("session_id") for r in runs)
                and set(r["session_id"] for r in runs) == ids):
            return sorted(runs, key=_sort_key, reverse=True)
        rebuilt = []
        for session_id in ids:
            try:
                meta = self._load_record(session_id)["metadata"]["darkpyonix"]
                listed = [dict(r, session_id=session_id) for r in meta.get("runs") or []
                          if isinstance(r, dict) and r.get("run_id")]
            except (OSError, ValueError, KeyError, TypeError, AttributeError):
                continue
            rebuilt.extend(listed)
        rebuilt.sort(key=_sort_key, reverse=True)
        if ids:
            try:
                self._index_save(rebuilt)
            except OSError:
                pass
        return rebuilt

    def _index_save(self, runs: List[Dict[str, Any]]) -> None:
        self._ensure_dir()
        body = {"file": os.path.basename(self.file_path), "runs": runs}
        _write_atomic(self._index_path(), _dumps(body))

    def _index_put(self, summary: Dict[str, Any]) -> None:
        runs = [r for r in self._index_load() if r.get("run_id") != summary["run_id"]]
        runs.append(summary)
        runs.sort(key=_sort_key, reverse=True)
        self._index_save(runs)

    # ---- reading

    def list(self, limit: int = 20) -> List[Dict[str, Any]]:
        """RunSummary dicts newest first, each with the absolute ``path`` of its record."""
        with self._lock:
            runs = self._index_load()
        out = []
        for r in runs[:max(0, int(limit))]:
            s = copy.deepcopy(r)
            s["path"] = self.path_of(s["session_id"])
            out.append(s)
        return out

    def current_run(self) -> Optional[Run]:
        with self._lock:
            active = list(self._active.values())
        if not active:
            return None
        running = [r for r in active if r.status == "running"]
        pool = running or active
        return max(pool, key=lambda r: (r.started_at or "", r.run_id))

    def get(self, ref: str) -> Dict[str, Any]:
        """The session record read as one run: a run id, ``"latest"`` (newest finished) or
        ``"current"`` (FR-R1)."""
        if ref == "current":
            run = self.current_run()
            if run is None:
                raise DKPError("not_found", "no run is in progress")
            ref = run.run_id
        elif ref == "latest":
            for s in self.list(limit=1 << 30):
                if s.get("status") not in UNFINISHED:
                    return self.get(s["run_id"])
            raise DKPError("not_found", "no finished run")
        if not isinstance(ref, str) or not _RUN_ID_RE.match(ref):
            raise DKPError("not_found", "no run %r" % (ref,))
        with self._lock:
            session = self._session
            if session is not None and (ref in session.active or ref in session.summaries):
                nb = _render(session, self.limit)[0]
                summary = next(r for r in nb["metadata"]["darkpyonix"]["runs"]
                               if r["run_id"] == ref)
                return _view_of(nb, summary)
            summary = next((r for r in self._index_load() if r.get("run_id") == ref), None)
            if summary is None:
                raise DKPError("not_found", "no run %r" % (ref,))
            try:
                nb = self._load_record(summary["session_id"])
            except FileNotFoundError:
                raise DKPError("not_found", "no run %r" % (ref,))
            except (OSError, ValueError) as e:
                raise DKPError("internal", "cannot read run %s: %s" % (ref, e))
        runs_in = nb.get("metadata", {}).get("darkpyonix", {}).get("runs") or []
        summary = next((r for r in runs_in if r.get("run_id") == ref), summary)
        return _view_of(nb, summary)

    # ---- recovery (FR-R2)

    def recover_crashed(self) -> List[str]:
        """Mark records and runs left ``running``/``queued`` by a dead kernel as ``crashed``.

        Runs this process has begun and not finished are left alone. ``ended_at`` is set to
        the record's last modification time (the last moment the old kernel wrote it). Stale
        temporary files from interrupted atomic writes are removed. Returns the run ids.
        """
        crashed = []  # type: List[str]
        with self._lock:
            try:
                names = os.listdir(self.dir)
            except OSError:
                return crashed
            for n in names:
                if _TMP_RE.match(n):
                    try:
                        os.unlink(os.path.join(self.dir, n))
                    except OSError:
                        pass
            runs = self._index_load()
            mine = self._session.session_id if self._session is not None else None
            sessions = set(s["session_id"] for s in runs
                           if s.get("status") in UNFINISHED and s.get("run_id") not in self._active
                           and s.get("session_id") != mine)
            fixed = {}  # type: Dict[str, Dict[str, Any]]
            for session_id in sessions:
                path = self.path_of(session_id)
                try:
                    nb = self._load_record(session_id)
                    meta = nb["metadata"]["darkpyonix"]
                    ended = _iso_from_epoch(os.stat(path).st_mtime)
                except (OSError, ValueError, KeyError, TypeError):
                    continue
                for entry in [meta] + [r for r in meta.get("runs") or [] if isinstance(r, dict)]:
                    if entry.get("status") in UNFINISHED:
                        entry["status"] = "crashed"
                        if not entry.get("ended_at"):
                            entry["ended_at"] = ended
                for r in meta.get("runs") or []:
                    if isinstance(r, dict) and r.get("run_id"):
                        r["duration"] = _duration(r.get("started_at"), r.get("ended_at"))
                        fixed[r["run_id"]] = dict(r, session_id=session_id)
                _write_atomic(path, _dumps(nb))
            for s in runs:
                new = fixed.get(s.get("run_id"))
                if new is not None and s.get("status") in UNFINISHED:
                    s.clear()
                    s.update(new)
                    crashed.append(new["run_id"])
            if fixed:
                runs.sort(key=_sort_key, reverse=True)
                self._index_save(runs)
        return crashed

    def magic(self) -> "RunsMagic":
        return RunsMagic(self)


def to_notebook_meta(run: Run) -> Dict[str, Any]:
    """The run fields of ``metadata.darkpyonix`` without rendering cells."""
    return {
        "run_id": run.run_id, "status": run.status, "mode": run.mode,
        "cells": list(run.cell_indexes), "params": copy.deepcopy(run.params),
        "started_at": run.started_at, "ended_at": run.ended_at,
        "started_by": copy.deepcopy(run.started_by),
        "interrupted_by": copy.deepcopy(run.interrupted_by),
    }


# ---------------------------------------------------------------- __runs__ (FR-R3)

def _view(value: Any) -> Any:
    """``value`` with every nested dict made a ``LogDict`` and every list a ``LogList``."""
    if isinstance(value, dict):
        return LogDict(value)
    if isinstance(value, list):
        return LogList(value)
    return value


def _plain(value: Any) -> Any:
    """A deep copy of ``value`` made of plain ``dict`` and ``list`` only."""
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_plain(v) for v in value]
    return value


class LogList(list):
    """A JSON list whose dict items allow attribute access (SPEC FR-R3)."""

    __slots__ = ()

    def __init__(self, items: Any = (), item: Any = None) -> None:
        wrap = item or _view
        list.__init__(self, (wrap(v) if isinstance(v, dict) else _view(v) for v in items))


class LogDict(dict):
    """A JSON dict that also answers attribute access (SPEC FR-R3).

    An attribute is looked up as a key first, then as a field of ``metadata.darkpyonix``.
    Values stay plain JSON, so ``json.dumps`` gives the same document back.
    """

    __slots__ = ()

    def __init__(self, data: Any = ()) -> None:
        dict.__init__(self, ((k, _view(v)) for k, v in dict(data).items()))

    def __getattr__(self, name: str) -> Any:
        if name.startswith("__"):
            raise AttributeError(name)
        if name in self:
            return self[name]
        meta = self.get("metadata")
        dp = meta.get("darkpyonix") if isinstance(meta, dict) else None
        if isinstance(dp, dict) and name in dp:
            return dp[name]
        raise AttributeError("%s has no field %r" % (type(self).__name__, name))

    def __dir__(self) -> List[str]:
        names = set(dir(type(self)))
        names.update(k for k in self if isinstance(k, str) and k.isidentifier())
        meta = self.get("metadata")
        dp = meta.get("darkpyonix") if isinstance(meta, dict) else None
        if isinstance(dp, dict):
            names.update(k for k in dp if isinstance(k, str) and k.isidentifier())
        return sorted(names)


class CellLog(LogDict):
    """One cell of a run log: ``.text``, ``.stderr``, ``.result`` (SPEC FR-R3)."""

    __slots__ = ()

    def _stream(self, name: str) -> str:
        return "".join(_text(o) for o in self.get("outputs") or ()
                       if o.get("output_type") == "stream" and o.get("name") == name)

    @property
    def text(self) -> str:
        """The cell's ``stdout`` stream output, joined in order."""
        return self._stream("stdout")

    @property
    def stderr(self) -> str:
        """The cell's ``stderr`` stream output, joined in order."""
        return self._stream("stderr")

    @property
    def result(self) -> Optional[str]:
        """``text/plain`` of the cell's last ``execute_result``, or ``None``."""
        for o in reversed(self.get("outputs") or ()):
            if o.get("output_type") == "execute_result":
                plain = (o.get("data") or {}).get("text/plain")
                if plain is None:
                    return None
                return "".join(plain) if isinstance(plain, list) else str(plain)
        return None


class RunLog(LogDict):
    """One run log notebook with attribute access (SPEC FR-R3).

    ``.path`` and ``.notebook`` are not keys, so ``json.dumps(run)`` is the notebook itself.
    """

    __slots__ = ("_path",)

    def __init__(self, notebook: Dict[str, Any], path: str) -> None:
        dict.__init__(self, ((k, LogList(v, CellLog) if k == "cells" and isinstance(v, list)
                              else _view(v)) for k, v in notebook.items()))
        self._path = path

    @property
    def path(self) -> str:
        """Absolute path of the session record ``.ipynb`` that holds this run."""
        return self._path

    @property
    def notebook(self) -> Dict[str, Any]:
        """The nbformat dict as plain ``dict``/``list`` (a copy)."""
        return _plain(self)

    def cell(self, key: Union[str, int]) -> CellLog:
        """The first cell whose id, then title (str), or file cell index (int) is ``key``."""
        cells = [c for c in self.get("cells") or () if isinstance(c, CellLog)]
        if isinstance(key, int) and not isinstance(key, bool):
            fields = ("index",)
        elif isinstance(key, str):
            fields = ("id", "title")
        else:
            raise TypeError("run.cell() takes a cell id, a title or a cell index")
        for field in fields:
            for c in cells:
                dp = (c.get("metadata") or {}).get("darkpyonix") or {}
                if dp.get(field) == key:
                    return c
        raise KeyError(key)

    def __reduce__(self) -> Any:
        return (RunLog, (_plain(self), self._path))


class RunsMagic(object):
    """The ``__runs__`` object in the kernel namespace.

    Every value is a fresh JSON-serialisable dict/list that also allows attribute access
    (``RunLog``, ``LogDict``); changing it never changes a log.
    ``__runs__[-1]`` is the newest *finished* run (the same as ``.latest``), ``[-2]`` the one
    before it; non-negative integers count from the oldest finished run.
    """

    __slots__ = ("_store",)

    def __init__(self, store: RunStore) -> None:
        self._store = store

    @property
    def dir(self) -> str:
        return self._store.dir

    def _log(self, notebook: Dict[str, Any]) -> RunLog:
        meta = (notebook.get("metadata") or {}).get("darkpyonix") or {}
        return RunLog(notebook, self._store.path_of(str(meta.get("session_id"))))

    @property
    def current(self) -> Optional[RunLog]:
        try:
            return self._log(self._store.get("current"))
        except DKPError:
            return None

    @property
    def latest(self) -> Optional[RunLog]:
        try:
            return self._log(self._store.get("latest"))
        except DKPError:
            return None

    def list(self, limit: int = 20) -> List[Dict[str, Any]]:
        return LogList(self._store.list(limit))

    def __getitem__(self, key: Union[str, int]) -> RunLog:
        if isinstance(key, bool):
            raise TypeError("__runs__ keys are run ids or integers")
        if isinstance(key, int):
            finished = [s for s in reversed(self._store.list(limit=1 << 30))
                        if s.get("status") not in UNFINISHED]
            try:
                run_id = finished[key]["run_id"]
            except IndexError:
                raise IndexError("__runs__[%d]: %d finished run(s)" % (key, len(finished)))
            return self._log(self._store.get(run_id))
        if isinstance(key, str):
            try:
                return self._log(self._store.get(key))
            except DKPError as e:
                raise KeyError(key) if e.code == "not_found" else e
        raise TypeError("__runs__ keys are run ids or integers")

    def __len__(self) -> int:
        return len(self._store.list(limit=1 << 30))

    def __repr__(self) -> str:
        runs = self._store.list(limit=1 << 30)
        cur = self._store.current_run()
        latest = next((s["run_id"] for s in runs if s.get("status") not in UNFINISHED), None)
        return "<__runs__ %d run(s) in %r current=%s latest=%s>" % (
            len(runs), self._store.dir, cur.run_id if cur else None, latest)
