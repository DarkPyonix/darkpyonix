"""FR-M11, FR-M12 on Windows: the ConPTY keeper in a job object, on a user-only named pipe
(PROTOCOL §7, INTENT D28)."""
from __future__ import annotations

import os
import re
import signal
import subprocess
import sys
import threading
import time

import pytest

from darkpyonix import _term

pytestmark = pytest.mark.skipif(os.name != "nt", reason="Windows ConPTY keeper")

CMD = os.environ.get("COMSPEC") or "cmd.exe"


@pytest.fixture
def term_home(dp_home, monkeypatch):
    monkeypatch.delenv("DARKPYONIX_DISCOVERY", raising=False)
    yield
    for t in _term.list_terms():
        try:
            _term.kill(t["term_id"])
        except _term.TermError:
            pass
    time.sleep(0.5)
    for t in _term.list_terms():
        for pid in (t.get("child_pid"), t["pid"]):
            try:
                os.kill(pid, signal.SIGTERM)
            except (OSError, TypeError):
                pass


def _read_match(client, pattern, timeout=15.0):
    deadline = time.monotonic() + timeout
    seen = b""
    while time.monotonic() < deadline:
        frame = client.next(timeout=max(0.05, deadline - time.monotonic()))
        if frame is None:
            continue
        kind, body = frame
        if kind in (_term.OUTPUT, _term.SNAPSHOT):
            seen += body["data"]
            m = pattern.search(seen)
            if m:
                return m
    raise AssertionError("never matched %r in %r" % (pattern.pattern, seen))


def _read_until(client, needle, timeout=15.0):
    deadline = time.monotonic() + timeout
    seen = b""
    while time.monotonic() < deadline:
        frame = client.next(timeout=max(0.05, deadline - time.monotonic()))
        if frame is None:
            continue
        kind, body = frame
        if kind in (_term.OUTPUT, _term.SNAPSHOT):
            seen += body["data"]
            if needle in seen:
                return seen
    raise AssertionError("never saw %r in %r" % (needle, seen))


def _state(term_id, want, timeout=15.0):
    deadline = time.monotonic() + timeout
    found = []
    while time.monotonic() < deadline:
        found = [t for t in _term.list_terms() if t["term_id"] == term_id]
        if found and found[0]["state"] == want:
            return found[0]
        time.sleep(0.2)
    raise AssertionError("%s never became %s: %r" % (term_id, want, found))


def test_fr_m11_windows_keeper_announces_a_user_pipe(term_home, scratch):
    info = _term.new(None, cwd=scratch, tags={"profile": "persistent"})
    assert info["control"].lower().startswith("\\\\.\\pipe\\darkpyonix-")
    assert info["state"] == "running" and info["tags"] == {"profile": "persistent"}
    assert info["term_id"] in [t["term_id"] for t in _term.list_terms()]


def test_fr_m11_windows_two_clients_share_output_and_input(term_home, scratch):
    info = _term.new([CMD], cwd=scratch)
    a = _term.Client(info["control"])
    b = _term.Client(info["control"])
    a.input(b"echo sha^red-42\r\n")  # the caret keeps the typed line from matching the needle
    _read_until(a, b"shared-42")
    _read_until(b, b"shared-42")
    a.close()
    b.close()


def test_fr_m11_windows_exited_terminal_keeps_its_code(term_home, scratch):
    info = _term.new([CMD, "/c", "echo bye-now& exit 3"], cwd=scratch, kind="command")
    done = _state(info["term_id"], "exited")
    assert done["exit"]["code"] == 3
    c = _term.Client(info["control"])
    _read_until(c, b"bye-now")
    c.close()
    _term.remove(info["term_id"])


def test_fr_m11_windows_kill_ends_the_job(term_home, scratch):
    info = _term.new([CMD], cwd=scratch)
    _term.kill(info["term_id"])
    _state(info["term_id"], "exited")
    assert not os.path.exists(_term.restore_path(info["term_id"]))


def _kill_on_close_job():
    """A job object that ends its processes when its last handle closes and lets them start
    children outside it, as the job of a service manager or a supervisor does."""
    import ctypes
    from ctypes import wintypes

    class Basic(ctypes.Structure):
        _fields_ = [("PerProcessUserTimeLimit", ctypes.c_int64), ("PerJobUserTimeLimit", ctypes.c_int64),
                    ("LimitFlags", wintypes.DWORD), ("MinimumWorkingSetSize", ctypes.c_size_t),
                    ("MaximumWorkingSetSize", ctypes.c_size_t), ("ActiveProcessLimit", wintypes.DWORD),
                    ("Affinity", ctypes.c_size_t), ("PriorityClass", wintypes.DWORD),
                    ("SchedulingClass", wintypes.DWORD)]

    class Extended(ctypes.Structure):
        _fields_ = [("BasicLimitInformation", Basic), ("IoInfo", ctypes.c_uint64 * 6),
                    ("ProcessMemoryLimit", ctypes.c_size_t), ("JobMemoryLimit", ctypes.c_size_t),
                    ("PeakProcessMemoryUsed", ctypes.c_size_t), ("PeakJobMemoryUsed", ctypes.c_size_t)]

    k32 = ctypes.WinDLL("kernel32", use_last_error=True)
    k32.CreateJobObjectW.restype = wintypes.HANDLE
    k32.CreateJobObjectW.argtypes = [ctypes.c_void_p, wintypes.LPCWSTR]
    k32.SetInformationJobObject.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD]
    k32.OpenProcess.restype = wintypes.HANDLE
    k32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    k32.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
    k32.CloseHandle.argtypes = [wintypes.HANDLE]

    job = k32.CreateJobObjectW(None, None)
    assert job, ctypes.get_last_error()
    info = Extended()
    # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE | JOB_OBJECT_LIMIT_BREAKAWAY_OK
    info.BasicLimitInformation.LimitFlags = 0x2000 | 0x800
    # 9: JobObjectExtendedLimitInformation
    assert k32.SetInformationJobObject(job, 9, ctypes.byref(info), ctypes.sizeof(info)), ctypes.get_last_error()

    def assign(pid):
        # PROCESS_SET_QUOTA | PROCESS_TERMINATE
        process = k32.OpenProcess(0x0100 | 0x0001, False, pid)
        assert process, ctypes.get_last_error()
        try:
            assert k32.AssignProcessToJobObject(job, process), ctypes.get_last_error()
        finally:
            k32.CloseHandle(process)

    return assign, lambda: k32.CloseHandle(job)


def test_fr_m11_windows_keeper_outlives_its_callers_job(term_home, scratch):
    # Criterion (3) on Windows: the process that starts the keeper (a manager, under its
    # service's job) is ended with its job; the keeper and its shell stay and reattach.
    import json
    from conftest import SRC_ROOT
    env = dict(os.environ, PYTHONPATH=SRC_ROOT)
    caller = subprocess.Popen(
        [sys.executable, "-c",
         "import json, sys; from darkpyonix import _term; sys.stdin.readline(); "
         "print(json.dumps(_term.new([%r], cwd=%r)), flush=True); sys.stdin.readline()" % (CMD, scratch)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, env=env, cwd=scratch)
    assign, close_job = _kill_on_close_job()
    try:
        # In the job before it starts the keeper: the caller waits for this line.
        assign(caller.pid)
        caller.stdin.write(b"go\n")
        caller.stdin.flush()
        info = json.loads(caller.stdout.readline())
    finally:
        close_job()
    caller.wait(timeout=15)  # it would wait for a second line forever: its job ended it
    time.sleep(1.0)
    found = _state(info["term_id"], "running")
    assert found["pid"] == info["pid"]
    c = _term.Client(info["control"])
    c.input(b"echo out^lived-7\r\n")
    _read_until(c, b"outlived-7")
    c.close()


def test_fr_m11_windows_code_cli_pipe_relays_to_the_current_editor_server(term_home, scratch):
    from darkpyonix import _home, _winpipe
    # Wide enough that the pipe name is never wrapped by the console.
    info = _term.new([CMD], cwd=scratch, cols=200)
    c = _term.Client(info["control"])
    c.input(b"echo hook=%VSCODE_IPC_HOOK_CLI%\r\n")
    # ConPTY may put cursor sequences right after the name on the same line: the name ends at
    # the first byte a pipe name of ours cannot hold.
    found = _read_match(c, re.compile(rb"hook=(\\\\\.\\pipe\\darkpyonix-[0-9A-Za-z_-]+)[^0-9A-Za-z_-]"))
    hook = found.group(1).decode()
    # A stand-in editor server that answers each connection with its name.
    target = _winpipe.pipe_name(_home.user_tag(), "frm11-editor")

    def answer(sock):
        def run():
            data = sock.recv(100)
            sock.sendall(b"editor:" + data)
            sock.close()
        threading.Thread(target=run, daemon=True).start()

    server = _winpipe.PipeListener(target, answer)
    server.start()
    try:
        c.set_cli_hook(target)
        time.sleep(0.5)
        pipe = _winpipe.connect_client(hook, 5.0)
        pipe.write(b"open x")
        got = b""
        deadline = time.monotonic() + 5
        while b"editor:open x" not in got and time.monotonic() < deadline:
            more = pipe.read(100, 1.0)
            if not more:
                break
            got += more
        pipe.close()
        assert got == b"editor:open x"
    finally:
        server.stop()
        c.close()


def test_fr_m12_windows_shell_comes_back_after_a_reboot(term_home, scratch):
    info = _term.new(None, cwd=scratch, tags={"label": "work"})
    assert os.path.exists(_term.restore_path(info["term_id"]))
    for pid in (info["child_pid"], info["pid"]):
        os.kill(pid, signal.SIGTERM)  # TerminateProcess, as at a shutdown
    time.sleep(_term.QUERY_GRACE + 1.0)
    restored = _term.restore_all()
    assert [t["term_id"] for t in restored] == [info["term_id"]]
    again = _state(info["term_id"], "running")
    assert again["tags"] == {"label": "work"} and again.get("restored_at")


def test_fr_m12_windows_a_shell_that_ends_with_a_code_at_a_shutdown_comes_back(term_home, scratch):
    # Windows has no signal to tell a shutdown by: the child ends with a code, the keeper just ends.
    info = _term.new(None, cwd=scratch)
    c = _term.Client(info["control"])
    c.input(b"exit 0\r\n")
    assert _state(info["term_id"], "exited")["exit"]["code"] == 0
    c.close()
    os.kill(info["pid"], signal.SIGTERM)
    time.sleep(_term.QUERY_GRACE + 1.0)
    assert [t["term_id"] for t in _term.restore_all()] == [info["term_id"]]


def test_fr_m12_windows_a_shell_the_user_exits_is_not_restored(term_home, scratch, monkeypatch):
    monkeypatch.setenv("DARKPYONIX_TERM_RESTORE_GRACE", "0.5")
    info = _term.new(None, cwd=scratch)
    c = _term.Client(info["control"])
    c.input(b"exit 0\r\n")
    _state(info["term_id"], "exited")
    c.close()
    deadline = time.monotonic() + 10
    while os.path.exists(_term.restore_path(info["term_id"])) and time.monotonic() < deadline:
        time.sleep(0.1)
    assert not os.path.exists(_term.restore_path(info["term_id"]))


def test_fr_m11_windows_term_attach_types_and_detaches_with_ctrl_bracket(term_home, scratch):
    info = _term.new([CMD], cwd=scratch)
    from conftest import SRC_ROOT
    env = dict(os.environ, PYTHONPATH=SRC_ROOT)
    p = subprocess.Popen([sys.executable, "-c", "import sys; from darkpyonix import _term; "
                          "sys.exit(_term.main(['attach', %r]))" % info["term_id"]],
                         stdin=subprocess.PIPE, stdout=subprocess.PIPE, env=env, cwd=scratch)
    out = []
    reader = threading.Thread(target=lambda: out.append(p.stdout.read()), daemon=True)
    reader.start()
    p.stdin.write(b"echo att^ach-3\r\n")
    p.stdin.flush()
    time.sleep(3.0)
    p.stdin.write(b"\x1d")
    p.stdin.flush()
    assert p.wait(timeout=15) == 0
    reader.join(5)
    assert b"attach-3" in b"".join(out)
    assert _state(info["term_id"], "running")


def test_fr_m11_windows_attach_frames_relays_after_the_sid_check(term_home, scratch):
    import struct
    info = _term.new([CMD], cwd=scratch)
    from conftest import SRC_ROOT
    env = dict(os.environ, PYTHONPATH=SRC_ROOT)
    p = subprocess.Popen([sys.executable, "-c", "import sys; from darkpyonix import _term; "
                          "sys.exit(_term.main(['attach', '--frames', %r]))" % info["term_id"]],
                         stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env, cwd=scratch)

    def read_frame():
        head = p.stdout.read(4)
        assert len(head) == 4, p.stderr.read() if p.poll() is not None else b"the relay ended early"
        (length,) = struct.unpack(">I", head)
        body = p.stdout.read(length)
        return body[0], body[1:]

    try:
        p.stdin.write(_term.jframe(_term.HELLO, {"proto": 1}))
        p.stdin.flush()
        kind, _ = read_frame()
        assert kind == _term.ATTACHED
        p.stdin.write(_term.frame(_term.INPUT, b"echo fr^ames-7\r\n"))
        p.stdin.flush()
        seen = b""
        deadline = time.monotonic() + 20
        while b"frames-7" not in seen and time.monotonic() < deadline:
            kind, body = read_frame()
            if kind == _term.OUTPUT:
                seen += body[8:]
            elif kind == _term.SNAPSHOT:
                (n,) = struct.unpack(">I", body[:4])
                seen += body[4 + n:]
        assert b"frames-7" in seen
        p.stdin.close()
        assert p.wait(timeout=15) == 0
    finally:
        if p.poll() is None:
            p.kill()
    assert _state(info["term_id"], "running")
