"""FR-R1: one run record per kernel session (INTENT D8, owner decision 2026-12-12, #196)."""
from __future__ import annotations

import json
import os
import signal
import time

from darkpyonix import _launcher as launcher, _runs as runs
from darkpyonix._client import KernelClient
from darkpyonix._protocol import kernel_id_for

NB = """\
# %% count
n = globals().get("n", 0) + 1
print("count", n)

# %% other
print("other")
"""


def _records(path):
    d = runs.runs_dir_for(path)
    return sorted(n for n in os.listdir(d) if n.endswith(".ipynb"))


def _load(path, name):
    with open(os.path.join(runs.runs_dir_for(path), name), encoding="utf-8") as f:
        return json.load(f)


class _Kernel(object):
    def __init__(self, path, python):
        self.pid = launcher.launch(path, python=python)
        info = launcher.wait_for_announce(kernel_id_for(path), pid=self.pid, timeout=15.0)
        assert info is not None, "kernel did not announce"
        self.c = KernelClient(info["control"], info["kernel_id"], name="test", kind="cli")
        self.c.connect()
        self.c.subscribe()

    def run(self, cells):
        acc = self.c.request("run", {"mode": "cells", "cells": cells})
        deadline = time.time() + 20
        while time.time() < deadline:
            ev = self.c.next_event(timeout=0.5)
            if ev and ev["type"] == "run.finished" and ev["data"]["run_id"] == acc["run_id"]:
                assert ev["data"]["status"] == "ok", ev
                return acc["run_id"]
        raise AssertionError("run %s did not finish" % acc["run_id"])

    def close(self):
        try:
            self.c.close()
        finally:
            try:
                os.kill(self.pid, signal.SIGTERM)
            except OSError:
                pass


def _stdout(cell):
    return "".join(o["text"] if isinstance(o["text"], str) else "".join(o["text"])
                   for o in cell["outputs"]
                   if o["output_type"] == "stream" and o["name"] == "stdout")


def test_fr_r1_cell_runs_in_one_session_share_one_record(scratch, dp_home, python):
    path = os.path.join(scratch, "train.py")
    with open(path, "w") as f:
        f.write(NB)
    k = _Kernel(path, python)
    try:
        first = k.run([1])
        second = k.run([2])
        third = k.run([2])
        listed = k.c.request("runs.list", {"limit": 10})["runs"]
    finally:
        k.close()
    assert _records(path) == [first + ".ipynb"]
    meta = _load(path, first + ".ipynb")["metadata"]["darkpyonix"]
    assert meta["session_id"] == first
    assert meta["run_id"] == third
    assert [r["run_id"] for r in meta["runs"]] == [third, second, first]
    assert [r["run_id"] for r in listed] == [third, second, first]
    assert all(r["session_id"] == first for r in listed)
    assert all(r["path"] == os.path.join(runs.runs_dir_for(path), first + ".ipynb") for r in listed)


def test_fr_r1_rerun_replaces_the_cell_and_raises_execution_count(scratch, dp_home, python):
    path = os.path.join(scratch, "train.py")
    with open(path, "w") as f:
        f.write(NB)
    k = _Kernel(path, python)
    try:
        first = k.run([1])
        second = k.run([1])
        by_first = k.c.request("runs.get", {"run_id": first})
    finally:
        k.close()
    nb = _load(path, first + ".ipynb")
    cells = [c for c in nb["cells"] if c["metadata"]["darkpyonix"]["index"] == 1]
    assert len(cells) == 1
    assert _stdout(cells[0]) == "count 2\n"
    assert cells[0]["metadata"]["darkpyonix"]["run_id"] == second
    assert cells[0]["execution_count"] == 2
    # Reading one run gives the session record with that run's fields.
    assert by_first["metadata"]["darkpyonix"]["run_id"] == first
    assert by_first["metadata"]["darkpyonix"]["session_id"] == first
    assert by_first["cells"] == nb["cells"]


def test_fr_r1_restart_starts_a_new_record(scratch, dp_home, python):
    path = os.path.join(scratch, "train.py")
    with open(path, "w") as f:
        f.write(NB)
    k = _Kernel(path, python)
    try:
        first = k.run([1])
        assert k.c.request("restart", {}) == {"restarted": True}
        after = k.run([1])
    finally:
        k.close()
    assert _records(path) == sorted([first + ".ipynb", after + ".ipynb"])
    new = _load(path, after + ".ipynb")
    assert new["metadata"]["darkpyonix"]["session_id"] == after
    assert [r["run_id"] for r in new["metadata"]["darkpyonix"]["runs"]] == [after]
    assert _stdout(new["cells"][0]) == "count 1\n"
    old = _load(path, first + ".ipynb")
    assert [r["run_id"] for r in old["metadata"]["darkpyonix"]["runs"]] == [first]


def _old_record(run_id, started, cells):
    """A record as kernels before #196 wrote it: one run, no session fields."""
    return {
        "nbformat": 4, "nbformat_minor": 5,
        "metadata": {
            "kernelspec": {"name": "python3", "display_name": "Python 3", "language": "python"},
            "language_info": {"name": "python", "version": "3.12.0"},
            "darkpyonix": {
                "run_id": run_id, "kernel_id": "k", "file": "/x/train.py",
                "file_sha256": "f" * 64, "mode": "cells", "cells": [c[0] for c in cells],
                "params": {}, "status": "ok", "started_at": started,
                "ended_at": started, "python": {"version": "3.12.0"}, "host": "h",
                "started_by": None, "interrupted_by": None,
            },
        },
        "cells": [{
            "cell_type": "code", "id": "%s-c%d" % (run_id, i),
            "metadata": {"darkpyonix": {"index": i, "type": "code", "title": None,
                                        "source_sha256": "0" * 64, "status": "ok",
                                        "started_at": started, "ended_at": started}},
            "source": src, "execution_count": 1,
            "outputs": [{"output_type": "stream", "name": "stdout", "text": "%d\n" % i}],
        } for i, src in cells],
    }


def test_fr_r1_per_run_records_are_migrated_on_read(scratch):
    path = os.path.join(scratch, "train.py")
    with open(path, "w") as f:
        f.write(NB)
    d = runs.runs_dir_for(path)
    os.makedirs(d)
    a, b = "20261201-010101-aaaa", "20261201-020202-bbbb"
    for run_id, started in ((a, "2026-12-01T01:01:01.000Z"), (b, "2026-12-01T02:02:02.000Z")):
        with open(os.path.join(d, run_id + ".ipynb"), "w", encoding="utf-8") as f:
            json.dump(_old_record(run_id, started, [(1, "x")]), f)
    with open(os.path.join(d, "index.json"), "w", encoding="utf-8") as f:
        json.dump({"file": "train.py", "runs": [{"run_id": b, "status": "ok"},
                                                {"run_id": a, "status": "ok"}]}, f)

    store = runs.RunStore(path, kernel_id_for(path))
    listed = store.list()
    assert [(r["run_id"], r["session_id"]) for r in listed] == [(b, b), (a, a)]
    assert listed[0]["path"] == os.path.join(d, b + ".ipynb")
    got = store.get(a)
    assert got["metadata"]["darkpyonix"]["session_id"] == a
    for run_id in (a, b):
        with open(os.path.join(d, run_id + ".ipynb"), encoding="utf-8") as f:
            meta = json.load(f)["metadata"]["darkpyonix"]
        assert meta["session_id"] == run_id
        assert [r["run_id"] for r in meta["runs"]] == [run_id]
        assert meta["session_started_at"] == meta["started_at"]
    with open(os.path.join(d, a + ".ipynb"), encoding="utf-8") as f:
        assert json.load(f)["cells"][0]["metadata"]["darkpyonix"]["run_id"] == a
