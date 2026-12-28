"""FR-M11, FR-M12: persistent terminal keepers found by discovery, and their restore after a
reboot (PROTOCOL §7, INTENT D28). POSIX here; the Windows keeper has its own tests."""
from __future__ import annotations

import json
import os
import shutil
import signal
import sys
import time

import pytest

from darkpyonix import _home
from darkpyonix import _term

pytestmark = pytest.mark.skipif(os.name == "nt", reason="POSIX PTY keeper")


@pytest.fixture
def term_home(dp_home, monkeypatch):
    monkeypatch.delenv("DARKPYONIX_DISCOVERY", raising=False)
    started = []
    yield started
    for t in _term.list_terms():
        _term.kill(t["term_id"], sig=signal.SIGKILL)
    for t in _term.list_terms():
        try:
            os.kill(t["pid"], signal.SIGKILL)
        except OSError:
            pass


def _sh(scratch, script):
    return ["/bin/sh", "-c", script]


def _read_until(client, needle, timeout=10.0):
    deadline = time.monotonic() + timeout
    seen = b""
    while time.monotonic() < deadline:
        frame = client.next(timeout=deadline - time.monotonic())
        if frame is None:
            continue
        kind, body = frame
        if kind in (_term.OUTPUT, _term.SNAPSHOT):
            seen += body["data"]
            if needle in seen:
                return seen
    raise AssertionError("never saw %r in %r" % (needle, seen))


def test_fr_m11_term_new_prints_the_announce_and_list_shows_it(term_home, scratch):
    info = _term.new(["/bin/sh"], cwd=scratch, project=scratch, tags={"profile": "persistent"})
    assert info["op"] == "term" and info["term_id"].startswith("t_")
    assert info["state"] == "running" and info["cwd"] == scratch
    assert info["tags"] == {"profile": "persistent"}
    ids = [t["term_id"] for t in _term.list_terms()]
    assert info["term_id"] in ids
    assert [t["term_id"] for t in _term.list_terms(project=scratch)] == [info["term_id"]]


def test_fr_m11_two_clients_share_output_offsets_and_input(term_home, scratch):
    info = _term.new(["/bin/sh"], cwd=scratch)
    a = _term.Client(info["control"])
    b = _term.Client(info["control"])
    for c in (a, b):
        assert c.attached["epoch"]
    a.input(b"echo shared-$((40+2))\n")
    seen_a = _read_until(a, b"shared-42")
    seen_b = _read_until(b, b"shared-42")
    assert b"shared-42" in seen_a and b"shared-42" in seen_b
    assert a.offset == b.offset
    a.close()
    b.close()


def test_fr_m11_from_offset_resumes_after_a_detach(term_home, scratch):
    info = _term.new(["/bin/sh"], cwd=scratch)
    a = _term.Client(info["control"])
    a.input(b"echo one-$((10+1))\n")
    _read_until(a, b"one-11")
    offset, epoch = a.offset, a.attached["epoch"]
    a.close()
    b = _term.Client(info["control"])
    b.input(b"echo two-$((20+2))\n")
    _read_until(b, b"two-22")
    b.close()
    c = _term.Client(info["control"], from_offset=offset, epoch=epoch)
    seen = _read_until(c, b"two-22")
    assert b"one-11" not in seen
    c.close()


def test_fr_m11_keeper_survives_the_manager_and_its_service(term_home, scratch):
    # The keeper is its own session leader: nothing of the caller's process group reaches it.
    info = _term.new(["/bin/sh"], cwd=scratch)
    assert os.getpgid(info["pid"]) == info["pid"]
    assert os.getsid(info["pid"]) == info["pid"]
    assert os.getpgid(info["pid"]) != os.getpgid(0)


def test_fr_m11_exited_terminal_keeps_code_and_output_until_rm(term_home, scratch):
    info = _term.new(_sh(scratch, "echo bye-now; exit 3"), cwd=scratch, kind="command")
    tid = info["term_id"]
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        found = [t for t in _term.list_terms() if t["term_id"] == tid]
        if found and found[0]["state"] == "exited":
            break
        time.sleep(0.2)
    assert found[0]["exit"]["code"] == 3
    c = _term.Client(info["control"])
    _read_until(c, b"bye-now")
    c.close()
    _term.remove(tid)
    time.sleep(0.5)
    assert tid not in [t["term_id"] for t in _term.list_terms()]


def test_fr_m11_rm_refuses_a_running_terminal(term_home, scratch):
    info = _term.new(["/bin/sh"], cwd=scratch)
    with pytest.raises(_term.TermError) as e:
        _term.remove(info["term_id"])
    assert e.value.code == "conflict"


def test_fr_m11_kill_ends_the_process_group(term_home, scratch):
    info = _term.new(_sh(scratch, "sleep 300 & echo child=$!; wait"), cwd=scratch)
    c = _term.Client(info["control"])
    seen = _read_until(c, b"child=")
    child = int(seen.split(b"child=")[1].split()[0])
    c.close()
    _term.kill(info["term_id"])
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        try:
            os.kill(child, 0)
        except OSError:
            break
        time.sleep(0.2)
    else:
        raise AssertionError("background child %d outlived kill" % child)


def test_fr_m11_code_cli_follows_the_current_editor_server(term_home, scratch):
    info = _term.new(_sh(scratch, 'echo hook=$VSCODE_IPC_HOOK_CLI; exec /bin/sh'), cwd=scratch)
    c = _term.Client(info["control"])
    seen = _read_until(c, b"hook=")
    hook = seen.split(b"hook=")[1].split()[0].decode()
    assert hook.startswith(_home.sockets_dir())
    first = os.path.join(scratch, "editor-1.sock")
    second = os.path.join(scratch, "editor-2.sock")
    c.set_cli_hook(first)
    deadline = time.monotonic() + 5
    while os.path.realpath(hook) != os.path.realpath(first) and time.monotonic() < deadline:
        time.sleep(0.05)
    assert os.readlink(hook) == first
    c.set_cli_hook(second)
    deadline = time.monotonic() + 5
    while os.readlink(hook) != second and time.monotonic() < deadline:
        time.sleep(0.05)
    assert os.readlink(hook) == second
    c.close()


def test_fr_m11_keeper_imports_the_standard_library_only():
    import ast
    import darkpyonix._term_keeper as keeper
    for module in (keeper, _term):
        tree = ast.parse(open(module.__file__).read())
        for node in ast.walk(tree):
            names = []
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom) and node.level == 0:
                names = [node.module or ""]
            for name in names:
                top = name.split(".")[0]
                assert top == "darkpyonix" or top in getattr(sys, "stdlib_module_names", {top}), name


# ---------------------------------------------------------------- FR-M12: restore after reboot

def _simulate_reboot(info):
    """Everything dies at once, as at a reboot: the shell and the keeper, by SIGKILL."""
    os.killpg(info["child_pid"], signal.SIGKILL)
    os.kill(info["pid"], signal.SIGKILL)
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        try:
            os.kill(info["pid"], 0)
        except OSError:
            break
        time.sleep(0.05)
    time.sleep(_term.QUERY_GRACE)


def test_fr_m12_shell_terminals_come_back_with_their_id_and_cwd(term_home, scratch):
    info = _term.new(None, cwd=scratch, project=scratch, tags={"label": "work"})
    _simulate_reboot(info)
    restored = _term.restore_all()
    assert [t["term_id"] for t in restored] == [info["term_id"]]
    again = [t for t in _term.list_terms() if t["term_id"] == info["term_id"]][0]
    assert again["cwd"] == scratch and again["tags"] == {"label": "work"}
    assert again["state"] == "running" and again.get("restored_at")
    c = _term.Client(again["control"])
    seen = _read_until(c, "재시작 후 복원됨".encode("utf-8"))
    c.input(b"pwd\n")
    seen = _read_until(c, os.path.realpath(scratch).encode())
    c.close()


def test_fr_m12_agent_terminal_is_relaunched_with_its_resume_id(term_home, scratch, monkeypatch):
    bin_dir = os.path.join(scratch, "bin")
    os.makedirs(bin_dir)
    fake = os.path.join(bin_dir, "claude")
    with open(fake, "w") as f:
        f.write('#!/bin/sh\necho "fake-claude $*"\nexec /bin/sh\n')
    os.chmod(fake, 0o755)
    monkeypatch.setenv("PATH", bin_dir + os.pathsep + os.environ["PATH"])
    info = _term.new([fake], cwd=scratch, kind="agent")
    c = _term.Client(info["control"])
    c.set_restore({"kind": "claude", "resume_id": "abc-123"})
    c.close()
    time.sleep(0.3)
    _simulate_reboot(info)
    _term.restore_all()
    again = [t for t in _term.list_terms() if t["term_id"] == info["term_id"]][0]
    c = _term.Client(again["control"])
    _read_until(c, b"fake-claude --resume abc-123")
    c.close()


def test_fr_m12_command_terminals_are_not_rerun(term_home, scratch):
    info = _term.new(["/bin/sh"], cwd=scratch, kind="command")
    _simulate_reboot(info)
    assert _term.restore_all() == []
    assert info["term_id"] not in [t["term_id"] for t in _term.list_terms()]


def test_fr_m12_restore_file_holds_no_environment(term_home, scratch, monkeypatch):
    monkeypatch.setenv("FRM12_SECRET_TOKEN", "do-not-store")
    info = _term.new(None, cwd=scratch, env={"FRM12_EXTRA": "also-not"})
    path = _term.restore_path(info["term_id"])
    text = open(path).read()
    assert "do-not-store" not in text and "also-not" not in text
    data = json.loads(text)
    assert set(data) <= {"format", "term_id", "kind", "cwd", "project", "title", "tags", "size", "agent"}
    assert oct(os.stat(path).st_mode & 0o777) == oct(0o600)


def _exits(info):
    """The user ends the terminal's shell; returns once the keeper says so."""
    c = _term.Client(info["control"])
    c.input(b"exit 0\n")
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        found = [t for t in _term.list_terms() if t["term_id"] == info["term_id"]]
        if found and found[0]["state"] == "exited":
            assert found[0]["exit"]["code"] == 0
            return c
        time.sleep(0.1)
    raise AssertionError("the shell never exited")


def _state_goes(info, timeout=10.0):
    deadline = time.monotonic() + timeout
    while os.path.exists(_term.restore_path(info["term_id"])) and time.monotonic() < deadline:
        time.sleep(0.05)
    return not os.path.exists(_term.restore_path(info["term_id"]))


def test_fr_m12_a_shell_the_user_exits_is_not_restored(term_home, scratch, monkeypatch):
    monkeypatch.setenv("DARKPYONIX_TERM_RESTORE_GRACE", "1.5")
    info = _term.new(None, cwd=scratch)
    c = _exits(info)
    assert os.path.exists(_term.restore_path(info["term_id"])), "kept for the grace time"
    assert _state_goes(info)
    # An attached client that changes its size does not bring the state of an ended shell back.
    c.resize(30, 100)
    time.sleep(0.5)
    c.close()
    assert not os.path.exists(_term.restore_path(info["term_id"]))
    os.kill(info["pid"], signal.SIGTERM)
    _wait_keepers(info["term_id"], 0)
    assert _term.restore_all() == []


def test_fr_m12_the_grace_time_is_ten_seconds():
    from darkpyonix import _term_keeper
    assert _term_keeper._restore_grace() == 10.0


def test_fr_m12_rm_and_an_idle_end_drop_the_state_within_the_grace_time(term_home, scratch, monkeypatch):
    info = _term.new(None, cwd=scratch)
    _exits(info).close()
    _term.remove(info["term_id"])
    assert _state_goes(info, 3)
    monkeypatch.setenv("DARKPYONIX_TERM_EXITED_IDLE", "0.5")
    info = _term.new(None, cwd=scratch)
    _exits(info).close()
    _wait_keepers(info["term_id"], 0, 5)
    assert not os.path.exists(_term.restore_path(info["term_id"]))


def test_fr_m12_kill_drops_the_state_at_once(term_home, scratch):
    info = _term.new(None, cwd=scratch)
    _term.kill(info["term_id"])
    assert _state_goes(info, 5)


# What an orderly shutdown sends, and in either order: c is the child's group, k the keeper.
TOGETHER = [("c", "k"), ("k", "c")]


def _orderly_shutdown(info, order, child_signals):
    for who in order:
        if who == "k":
            os.kill(info["pid"], signal.SIGTERM)
        else:
            for sig in child_signals:
                try:
                    os.killpg(info["child_pid"], sig)
                except ProcessLookupError:
                    pass  # the first signal ended it
    _wait_keepers(info["term_id"], 0)
    try:
        os.killpg(info["child_pid"], signal.SIGKILL)  # what ignored the signals
    except (ProcessLookupError, PermissionError):
        pass
    time.sleep(_term.QUERY_GRACE)


@pytest.mark.parametrize("order", TOGETHER, ids="-".join)
@pytest.mark.parametrize("code", [0, 143])
def test_fr_m12_an_agent_that_ends_itself_at_a_shutdown_comes_back(term_home, scratch, monkeypatch, code, order):
    bin_dir, fake = _fake_cli(scratch, "claude")
    with open(fake, "w") as f:
        # Python, because a shell's trap runs too late to show the difference.
        f.write("#!%s\nimport signal, sys, time\nsignal.signal(signal.SIGTERM, lambda *_: sys.exit(%d))\n"
                "print('fake-claude', *sys.argv[1:], flush=True)\ntime.sleep(60)\n" % (sys.executable, code))
    monkeypatch.setenv("PATH", bin_dir + os.pathsep + os.environ["PATH"])
    info = _term.new([fake], cwd=scratch, kind="agent")
    c = _term.Client(info["control"])
    c.set_restore({"kind": "claude", "resume_id": "abc-123"})
    _read_until(c, b"fake-claude")
    c.close()
    time.sleep(0.3)
    _orderly_shutdown(info, order, [signal.SIGTERM])
    assert [t["term_id"] for t in _term.restore_all()] == [info["term_id"]]
    again = [t for t in _term.list_terms() if t["term_id"] == info["term_id"]][0]
    c = _term.Client(again["control"])
    _read_until(c, b"fake-claude --resume abc-123")
    c.close()


@pytest.mark.parametrize("order", TOGETHER, ids="-".join)
@pytest.mark.parametrize("shell", ["zsh", "exits-on-hup"])
def test_fr_m12_a_shell_ended_by_sighup_at_a_shutdown_comes_back(term_home, scratch, monkeypatch, shell, order):
    path = shutil.which("zsh")
    if shell == "exits-on-hup":  # the same end where zsh is not installed
        path = os.path.join(scratch, "shell")
        with open(path, "w") as f:
            f.write("#!%s\nimport signal, sys, time\nsignal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
                    "signal.signal(signal.SIGHUP, lambda *_: sys.exit(129))\ntime.sleep(60)\n" % sys.executable)
        os.chmod(path, 0o755)
    if path is None:
        pytest.skip("zsh is not installed")
    monkeypatch.setenv("SHELL", path)
    monkeypatch.setenv("ZDOTDIR", scratch)
    info = _term.new(None, cwd=scratch)
    time.sleep(1.0)  # the shell sets its signals
    _orderly_shutdown(info, order, [signal.SIGTERM, signal.SIGHUP])
    assert [t["term_id"] for t in _term.restore_all()] == [info["term_id"]]
    again = [t for t in _term.list_terms() if t["term_id"] == info["term_id"]][0]
    assert again["state"] == "running" and again["cwd"] == scratch


def test_fr_m11_term_attach_types_into_the_terminal_and_detaches_with_ctrl_bracket(term_home, scratch):
    import pty
    import select
    info = _term.new(["/bin/sh"], cwd=scratch)
    pid, fd = pty.fork()
    if pid == 0:
        try:
            code = _term.main(["attach", info["term_id"]])
        except BaseException as e:
            os.write(2, ("attach failed: %r\n" % e).encode())
            code = 99
        os._exit(code)
    seen = b""

    def read_for(needle, timeout=10.0):
        nonlocal seen
        deadline = time.monotonic() + timeout
        while needle not in seen and time.monotonic() < deadline:
            r, _, _ = select.select([fd], [], [], 0.2)
            if r:
                try:
                    seen += os.read(fd, 65536)
                except OSError:
                    break
        return needle in seen

    read_for(b"$ ", timeout=5.0)
    os.write(fd, b"echo att-$((1+2))\n")
    assert read_for(b"att-3"), seen
    os.write(fd, b"\x1d")  # Ctrl-]
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        done, status = os.waitpid(pid, os.WNOHANG)
        if done:
            break
        read_for(b"\x00", timeout=0.2)
    else:
        os.kill(pid, signal.SIGKILL)
        raise AssertionError("attach did not detach: %r" % seen)
    assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0
    # The terminal itself is still running.
    assert [t["state"] for t in _term.list_terms() if t["term_id"] == info["term_id"]] == ["running"]


# ---------------------------------------------------------------- term run, attach exit, kill reach

def _front_end(scratch, args, stdin):
    import subprocess
    from conftest import SRC_ROOT
    code = "import sys; from darkpyonix import _term; sys.exit(_term.main(%r))" % (args,)
    return subprocess.run([sys.executable, "-c", code], input=stdin, capture_output=True, timeout=30,
                          env=dict(os.environ, PYTHONPATH=SRC_ROOT), cwd=scratch)


def test_fr_m11_term_run_exits_with_the_childs_code(term_home, scratch):
    out = _front_end(scratch, ["run", "--cwd", scratch, "-c", "echo r-$((2+3)); exit 7"], b"")
    assert out.returncode == 7, out.stderr
    assert b"r-5" in out.stdout
    ran = [t for t in _term.list_terms() if t["argv"][-1:] == ["echo r-$((2+3)); exit 7"]]
    assert ran and ran[0]["kind"] == "command" and ran[0]["exit"]["code"] == 7


def test_fr_m11_attach_ends_with_the_childs_code(term_home, scratch):
    info = _term.new(["/bin/sh"], cwd=scratch)
    out = _front_end(scratch, ["attach", info["term_id"]], b"exit 4\n")
    assert out.returncode == 4, out.stderr


def test_fr_m11_kill_reaches_the_foreground_process_group(term_home, scratch):
    info = _term.new(["/bin/sh", "-i"], cwd=scratch)
    c = _term.Client(info["control"])
    c.input(b"set -m; sh -c 'echo fgpid=$$; exec sleep 300'\n")
    seen = _read_until(c, b"fgpid=")
    while not seen.split(b"fgpid=")[-1][:1].isdigit() or b"\n" not in seen.split(b"fgpid=")[-1]:
        seen += _read_until(c, b"\n")
    fg = int(seen.split(b"fgpid=")[-1].split()[0])
    c.close()
    assert os.getpgid(fg) != os.getpgid(info["child_pid"])
    _term.kill(info["term_id"], sig=signal.SIGTERM)  # an interactive shell ignores SIGTERM
    # Before the SIGKILL that follows after 3 s: its hang-up would end the job anyway.
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        try:
            os.kill(fg, 0)
        except OSError:
            break
        time.sleep(0.1)
    else:
        raise AssertionError("the foreground job %d outlived kill" % fg)


# ---------------------------------------------------------------- attach --frames

def _frames_proc(scratch, term_id):
    import subprocess
    from conftest import SRC_ROOT
    code = "import sys; from darkpyonix import _term; sys.exit(_term.main(%r))" % (["attach", "--frames", term_id],)
    return subprocess.Popen([sys.executable, "-c", code], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, env=dict(os.environ, PYTHONPATH=SRC_ROOT), cwd=scratch)


def _read_frame(stream):
    import struct
    head = stream.read(4)
    assert len(head) == 4, "the relay ended early"
    (length,) = struct.unpack(">I", head)
    body = stream.read(length)
    return body[0], body[1:]


def test_fr_m11_attach_frames_relays_keeper_frames_over_stdio(term_home, scratch):
    info = _term.new(["/bin/sh"], cwd=scratch, env={"PS1": "$ "})
    p = _frames_proc(scratch, info["term_id"])
    try:
        p.stdin.write(_term.jframe(_term.HELLO, {"proto": 1}))
        p.stdin.flush()
        kind, body = _read_frame(p.stdout)
        assert kind == _term.ATTACHED, (kind, body, p.stderr.read() if p.poll() is not None else b"")
        assert json.loads(body.decode())["info"]["term_id"] == info["term_id"]
        p.stdin.write(_term.frame(_term.INPUT, b"echo fr-$((40+2))\n"))
        p.stdin.flush()
        seen = b""
        deadline = time.monotonic() + 15
        while b"fr-42" not in seen and time.monotonic() < deadline:
            kind, body = _read_frame(p.stdout)
            if kind == _term.OUTPUT:
                seen += body[8:]
            elif kind == _term.SNAPSHOT:
                (n,) = __import__("struct").unpack(">I", body[:4])
                seen += body[4 + n:]
        assert b"fr-42" in seen
        p.stdin.close()  # the end of stdin detaches
        assert p.wait(timeout=10) == 0
    finally:
        if p.poll() is None:
            p.kill()
    assert [t["state"] for t in _term.list_terms() if t["term_id"] == info["term_id"]] == ["running"]


def test_fr_m11_attach_frames_refuses_an_unknown_terminal(term_home, scratch):
    out = _front_end(scratch, ["attach", "--frames", "t_00000000000000000000"], b"")
    assert out.returncode == 1
    assert out.stdout == b""
    assert b"t_00000000000000000000" in out.stderr


def test_fr_m11_attach_frames_refuses_a_socket_folder_open_to_others(term_home, scratch):
    info = _term.new(["/bin/sh"], cwd=scratch)
    folder = os.path.dirname(info["control"])
    mode = os.stat(folder).st_mode & 0o777
    os.chmod(folder, mode | 0o022)
    try:
        out = _front_end(scratch, ["attach", "--frames", info["term_id"]], b"")
    finally:
        os.chmod(folder, mode)
    assert out.returncode == 1
    assert out.stdout == b""
    assert b"other users" in out.stderr


def _raw_frames_until_exit(client, timeout=20.0):
    """Every frame after ATTACHED as ``(length, kind, payload)``, read off the socket without
    the client's own length check, up to EXIT."""
    import struct
    deadline = time.monotonic() + timeout
    data = client.buf
    client.sock.settimeout(1.0)
    out = []
    while time.monotonic() < deadline:
        while len(data) >= 4:
            (length,) = struct.unpack(">I", data[:4])
            if len(data) < 4 + length:
                break
            kind, payload = data[4], data[5:4 + length]
            data = data[4 + length:]
            out.append((length, kind, payload))
            if kind == _term.EXIT:
                return out
        try:
            more = client.sock.recv(1 << 20)
        except OSError:
            continue
        if not more:
            break
        data += more
    raise AssertionError("no EXIT after %d frames" % len(out))


def test_fr_m11_attach_after_more_than_a_frame_of_output_gets_the_ring_in_frames(term_home, scratch):
    import struct
    script = "head -c 1500000 /dev/zero | tr '\\0' a; echo; echo END; exit 0"
    info = _term.new(_sh(scratch, script), cwd=scratch, kind="command")
    tid = info["term_id"]
    deadline = time.monotonic() + 20
    found = []
    while time.monotonic() < deadline:
        found = [t for t in _term.list_terms() if t["term_id"] == tid]
        if found and found[0]["state"] == "exited":
            break
        time.sleep(0.2)
    assert found and found[0]["state"] == "exited"
    live = found[0]["live_offset"]
    assert live > _term.MAX_FRAME

    # Without from_offset: SNAPSHOT {offset, size} and the first bytes, then OUTPUT frames.
    c = _term.Client(info["control"])
    frames = _raw_frames_until_exit(c)
    c.close()
    assert all(length <= _term.MAX_FRAME for length, _, _ in frames)
    assert frames[0][1] == _term.SNAPSHOT
    payload = frames[0][2]
    (n,) = struct.unpack(">I", payload[:4])
    head = json.loads(payload[4:4 + n].decode("utf-8"))
    assert head["offset"] == live
    ring = payload[4 + n:]
    pos = live - head["size"] + len(ring)
    for _, kind, body in frames[1:-1]:
        assert kind == _term.OUTPUT
        (offset,) = struct.unpack(">Q", body[:8])
        assert offset == pos
        ring += body[8:]
        pos += len(body) - 8
    assert len(ring) == head["size"] and pos == live
    assert ring.rstrip().endswith(b"END") and ring.count(b"a") >= 1500000

    # With from_offset: the replay comes as OUTPUT frames with contiguous offsets.
    c = _term.Client(info["control"], from_offset=100, epoch=c.attached["epoch"])
    frames = _raw_frames_until_exit(c)
    c.close()
    assert all(length <= _term.MAX_FRAME for length, _, _ in frames)
    pos, replay = 100, b""
    for _, kind, body in frames[:-1]:
        assert kind == _term.OUTPUT
        (offset,) = struct.unpack(">Q", body[:8])
        assert offset == pos
        replay += body[8:]
        pos += len(body) - 8
    assert pos == live and replay == ring[100 - (live - len(ring)):]


# ---------------------------------------------------------------- FR-M12: edge cases and the CLI

def _keepers_of(term_id):
    """The keeper processes alive for ``term_id`` (their command line carries the spec)."""
    import subprocess
    out = subprocess.run(["ps", "-axww", "-o", "pid=,args="], capture_output=True, text=True).stdout
    return [line for line in out.splitlines()
            if "_term_keeper" in line and '"term_id": "%s"' % term_id in line]


def _wait_keepers(term_id, count, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if len(_keepers_of(term_id)) == count:
            return
        time.sleep(0.1)
    assert len(_keepers_of(term_id)) == count, _keepers_of(term_id)


def _fake_cli(scratch, name):
    bin_dir = os.path.join(scratch, "bin")
    os.makedirs(bin_dir, exist_ok=True)
    path = os.path.join(bin_dir, name)
    with open(path, "w") as f:
        f.write('#!/bin/sh\necho "fake-%s $*"\nexec /bin/sh\n' % name)
    os.chmod(path, 0o755)
    return bin_dir, path


def _write_restore(term_id, body):
    os.makedirs(os.path.dirname(_term.restore_path(term_id)), mode=0o700, exist_ok=True)
    with open(_term.restore_path(term_id), "w") as f:
        f.write(body if isinstance(body, str) else json.dumps(body))


@pytest.mark.parametrize("agent,expected", [
    ("codex", b"fake-codex resume r-77"), ("gemini", b"fake-gemini --resume r-77")])
def test_fr_m12_codex_and_gemini_terminals_resume_with_their_ids(term_home, scratch, monkeypatch,
                                                                agent, expected):
    bin_dir, fake = _fake_cli(scratch, agent)
    monkeypatch.setenv("PATH", bin_dir + os.pathsep + os.environ["PATH"])
    info = _term.new([fake], cwd=scratch, kind="agent")
    c = _term.Client(info["control"])
    c.set_restore({"kind": agent, "resume_id": "r-77"})
    c.close()
    time.sleep(0.3)
    _simulate_reboot(info)
    assert [t["term_id"] for t in _term.restore_all()] == [info["term_id"]]
    again = [t for t in _term.list_terms() if t["term_id"] == info["term_id"]][0]
    c = _term.Client(again["control"])
    _read_until(c, expected)
    c.close()


def test_fr_m12_restore_twice_starts_one_keeper_per_term(term_home, scratch):
    info = _term.new(None, cwd=scratch)
    _simulate_reboot(info)
    assert [t["term_id"] for t in _term.restore_all()] == [info["term_id"]]
    assert _term.restore_all() == []
    _wait_keepers(info["term_id"], 1)
    time.sleep(0.5)
    assert len(_keepers_of(info["term_id"])) == 1


def test_fr_m12_two_restores_at_once_start_one_keeper(term_home, scratch):
    import subprocess
    from conftest import SRC_ROOT
    info = _term.new(None, cwd=scratch)
    _simulate_reboot(info)
    code = "import sys; from darkpyonix import _term; sys.exit(_term.main(['restore']))"
    env = dict(os.environ, PYTHONPATH=SRC_ROOT)
    procs = [subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, env=env, cwd=scratch) for _ in range(2)]
    for p in procs:
        out, err = p.communicate(timeout=30)
        assert p.returncode == 0, err
    time.sleep(1.0)
    assert len(_keepers_of(info["term_id"])) == 1
    assert [t["term_id"] for t in _term.list_terms()].count(info["term_id"]) == 1


def test_fr_m12_broken_restore_file_is_skipped_and_kept(term_home, scratch, capsys):
    bad = {"t_notjson00000000000000": "{not json",
           "t_format2000000000000000": {"format": 2, "term_id": "t_format2000000000000000",
                                        "kind": "shell", "cwd": scratch},
           "t_unknownkind00000000000": {"format": 1, "term_id": "t_unknownkind00000000000",
                                        "kind": "robot", "cwd": scratch}}
    for term_id, body in bad.items():
        _write_restore(term_id, body)
    assert _term.restore_all() == []
    for term_id in bad:
        assert os.path.exists(_term.restore_path(term_id))
    err = capsys.readouterr().err
    for term_id in bad:
        assert term_id in err


def test_fr_m12_missing_agent_cli_falls_back_to_a_login_shell(term_home, scratch, monkeypatch):
    empty = os.path.join(scratch, "nobin")
    os.makedirs(empty)
    monkeypatch.setenv("PATH", empty + os.pathsep + "/usr/bin:/bin")
    monkeypatch.setenv("SHELL", "/bin/sh")
    term_id = "t_noagent000000000000000"
    agent = {"kind": "gemini", "resume_id": "g-1"}
    _write_restore(term_id, {"format": 1, "term_id": term_id, "kind": "agent", "cwd": scratch,
                             "project": None, "title": "gemini", "tags": {},
                             "size": {"rows": 24, "cols": 80}, "agent": agent})
    assert [t["term_id"] for t in _term.restore_all()] == [term_id]
    again = [t for t in _term.list_terms() if t["term_id"] == term_id][0]
    assert again["argv"] == ["/bin/sh", "-l"]
    c = _term.Client(again["control"])
    _read_until(c, b"gemini")
    c.input(b"echo shell-$((3+4))\n")
    _read_until(c, b"shell-7")
    c.close()
    with open(_term.restore_path(term_id)) as f:
        assert json.load(f)["agent"] == agent


def test_fr_m12_restored_terminal_drops_its_state_when_the_user_exits(term_home, scratch, monkeypatch):
    monkeypatch.setenv("DARKPYONIX_TERM_RESTORE_GRACE", "0.5")
    info = _term.new(None, cwd=scratch)
    _simulate_reboot(info)
    _term.restore_all()
    again = [t for t in _term.list_terms() if t["term_id"] == info["term_id"]][0]
    assert os.path.exists(_term.restore_path(info["term_id"]))
    c = _term.Client(again["control"])
    c.input(b"exit 0\n")
    deadline = time.monotonic() + 10
    while os.path.exists(_term.restore_path(info["term_id"])) and time.monotonic() < deadline:
        time.sleep(0.1)
    c.close()
    assert not os.path.exists(_term.restore_path(info["term_id"]))


def test_fr_m12_term_restore_cli_prints_the_restored_announces(term_home, scratch):
    info = _term.new(None, cwd=scratch)
    _simulate_reboot(info)
    out = _front_end(scratch, ["restore"], b"")
    assert out.returncode == 0, out.stderr
    printed = json.loads(out.stdout.decode("utf-8"))
    assert [t["term_id"] for t in printed] == [info["term_id"]]
    assert printed[0]["restored_at"] and printed[0]["cwd"] == scratch
