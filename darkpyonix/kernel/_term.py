"""Persistent terminals from the outside: create, list, attach, kill, remove and restore
(SPEC FR-M11, FR-M12, PROTOCOL §7). The `darkpyonix term` CLI and the manager call this.

``python -m darkpyonix._term new|list|kill|rm|restore ...`` prints JSON.

POSIX talks to the keeper over a Unix socket, Windows over its named pipe. Standard library only;
Python 3.8+.
"""
from __future__ import annotations

import json
import os
import secrets
import selectors
import shutil
import signal
import socket
import stat
import struct
import subprocess
import sys
import threading
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple

from darkpyonix import _home
from darkpyonix._discovery import DiscoveryClient
from darkpyonix._term_keeper import (
    AGENT_RESUME, ATTACHED, ERROR, EXIT, FORMAT, HELLO, INFO, INPUT, KILL, MAX_FRAME, OUTPUT, PROTO,
    REMOVE, RESIZE, SET_CLI_HOOK, SET_RESTORE, SNAPSHOT, frame, jframe, login_shell, restore_path,
    terms_dir,
)

__all__ = [
    "ATTACHED", "Client", "ERROR", "EXIT", "INFO", "OUTPUT", "SNAPSHOT", "TermError", "kill",
    "list_terms", "new", "remove", "restore_all", "restore_path",
]

QUERY_TIMEOUT = 0.3
QUERY_GRACE = 0.5      # how long a keeper that just died may still be heard
START_TIMEOUT = 10.0


class TermError(Exception):
    def __init__(self, code: str, message: str) -> None:
        super().__init__("%s: %s" % (code, message))
        self.code = code


# ---------------------------------------------------------------- discovery

def _client() -> DiscoveryClient:
    return DiscoveryClient(_home.user_tag(), home=_home.home())


def list_terms(project: Optional[str] = None, term_id: Optional[str] = None,
               timeout: float = QUERY_TIMEOUT) -> List[Dict[str, Any]]:
    """The terminals that answer discovery now (FR-M11). Nothing is read from disk."""
    found = _client().query(kernel_id=term_id, timeout=timeout, op="term", id_field="term_id")
    if project is not None:
        found = [t for t in found if t.get("project") == project]
    return sorted(found, key=lambda t: t.get("started_at", ""))


def _find(term_id: str) -> Dict[str, Any]:
    deadline = time.monotonic() + 2.0
    while True:
        found = list_terms(term_id=term_id)
        if found:
            return found[0]
        if time.monotonic() > deadline:
            raise TermError("not_found", "no terminal %s answers discovery" % term_id)


# ---------------------------------------------------------------- create

def _launch(spec: Dict[str, Any], env: Optional[Dict[str, str]], python: Optional[str]) -> None:
    root = _home.source_root()
    code = ("import sys; sys.path.insert(0, %r); from darkpyonix import _term_keeper as k; "
            "sys.exit(k.main())" % root)
    os.makedirs(terms_dir(), mode=0o700, exist_ok=True)
    log = open(os.path.join(terms_dir(), spec["term_id"] + ".log"), "ab")
    try:
        kwargs = {}  # type: Dict[str, Any]
        if os.name == "nt":
            # Out of the caller's console and job, so ending the manager's task leaves it (FR-M7).
            kwargs["creationflags"] = DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP | CREATE_BREAKAWAY_FROM_JOB
        else:
            kwargs["start_new_session"] = True
        args = [python or sys.executable, "-c", code, json.dumps(spec)]
        try:
            subprocess.Popen(args, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=log,
                             cwd=spec.get("cwd") or None, env=env, close_fds=True, **kwargs)
        except PermissionError:
            if os.name != "nt":
                raise
            # A job that forbids breakaway: the keeper still outlives its caller, not that job.
            kwargs["creationflags"] &= ~CREATE_BREAKAWAY_FROM_JOB
            subprocess.Popen(args, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=log,
                             cwd=spec.get("cwd") or None, env=env, close_fds=True, **kwargs)
    finally:
        log.close()


DETACHED_PROCESS, CREATE_NEW_PROCESS_GROUP, CREATE_BREAKAWAY_FROM_JOB = 0x8, 0x200, 0x01000000


def _wait_started(term_id: str) -> Dict[str, Any]:
    deadline = time.monotonic() + START_TIMEOUT
    while time.monotonic() < deadline:
        found = list_terms(term_id=term_id, timeout=0.2)
        if found:
            return found[0]
    raise TermError("timeout", "the keeper of %s did not announce in %.0f s" % (term_id, START_TIMEOUT))


def new(argv: Optional[Sequence[str]] = None, cwd: Optional[str] = None,
        rows: int = 24, cols: int = 80, project: Optional[str] = None,
        tags: Optional[Dict[str, str]] = None, env: Optional[Dict[str, str]] = None,
        kind: Optional[str] = None, restore: bool = True, python: Optional[str] = None,
        term_id: Optional[str] = None, restored_at: Optional[str] = None,
        agent: Optional[Dict[str, str]] = None, notice: Optional[str] = None) -> Dict[str, Any]:
    """Start a keeper for a new terminal and return its first announce (FR-M11).

    No ``argv`` is the user's login shell (kind ``shell``); with one the kind is ``command``
    unless given. ``env`` adds to this process's environment for the child; it is never stored.
    """
    term_id = term_id or "t_" + secrets.token_hex(10)
    if kind is None:
        kind = "shell" if not argv else "command"
    spec = {
        "term_id": term_id, "argv": list(argv) if argv else login_shell(), "kind": kind,
        "cwd": os.path.abspath(cwd or os.getcwd()), "project": project, "tags": dict(tags or {}),
        "size": {"rows": rows, "cols": cols}, "restore": restore,
    }  # type: Dict[str, Any]
    if restored_at:
        spec["restored_at"] = restored_at
    if agent:
        spec["agent"] = agent
    if notice:
        spec["notice"] = notice
    child_env = dict(os.environ)
    child_env.update(env or {})
    _launch(spec, child_env, python)
    return _wait_started(term_id)


# ---------------------------------------------------------------- restore (FR-M12)

def restore_all(python: Optional[str] = None) -> List[Dict[str, Any]]:
    """Bring back every terminal whose restore state exists and whose keeper does not answer.

    The manager calls this when it starts (FR-M12). Shells come back as the login shell in their
    cwd, agents with their resume id, or a login shell when the agent's CLI is not on PATH. A
    restore file that cannot be read as format 1 is skipped and kept, with one line on stderr.
    Returns the announces of the keepers it started.
    """
    folder = terms_dir()
    try:
        names = sorted(n for n in os.listdir(folder) if n.endswith(".restore.json"))
    except FileNotFoundError:
        return []
    live = {t["term_id"] for t in list_terms(timeout=QUERY_TIMEOUT)}
    started = []
    for name in names:
        path = os.path.join(folder, name)
        try:
            with open(path, "rb") as f:
                state = json.loads(f.read().decode("utf-8"))
        except (OSError, ValueError) as e:
            _skip(name, "not readable as JSON (%s)" % e)
            continue
        term_id = state.get("term_id") if isinstance(state, dict) else None
        if (not isinstance(term_id, str) or state.get("format") != FORMAT
                or name != term_id + ".restore.json"):
            _skip(name, "not a format %d restore state for this file name" % FORMAT)
            continue
        if term_id in live:
            continue
        kind = state.get("kind")
        agent = state.get("agent")
        notice = None
        if kind == "shell":
            argv = login_shell()
        elif kind == "agent" and isinstance(agent, dict) and agent.get("kind") in AGENT_RESUME:
            argv = AGENT_RESUME[agent["kind"]](str(agent.get("resume_id", "")))
            if shutil.which(argv[0]) is None:
                notice = "%s 명령이 없어 로그인 셸로 띄웠습니다" % argv[0]
                argv = login_shell()
        else:
            _skip(name, "unknown kind %r" % (kind,))
            continue
        cwd = state.get("cwd")
        if not isinstance(cwd, str) or not os.path.isdir(cwd):
            cwd = os.path.expanduser("~")
        size = state.get("size") or {}
        started.append(new(
            argv, cwd=cwd, rows=int(size.get("rows", 24)), cols=int(size.get("cols", 80)),
            project=state.get("project"), tags=state.get("tags") or {}, kind=kind, python=python,
            term_id=term_id, restored_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            agent=agent if kind == "agent" else None, notice=notice,
        ))
    return started


def _skip(name: str, why: str) -> None:
    sys.stderr.write("darkpyonix term restore: skipped %s: %s; the file is kept\n" % (name, why))


# ---------------------------------------------------------------- the keeper socket

def _connect(control: str, timeout: float) -> Any:
    """A socket, or on Windows a ``_winpipe.PipeSocket`` with the same calls."""
    from darkpyonix import _winpipe
    if _winpipe.is_pipe_name(control):
        pipe = _winpipe.connect_client(control, timeout)
        if not _winpipe.same_server_account(pipe):
            pipe.close()
            raise TermError("forbidden", "the pipe %s is served by another account" % control)
        sock = _winpipe.PipeSocket(pipe)  # type: Any
    else:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(timeout)
        sock.connect(control)
    sock.settimeout(timeout)
    return sock


class Client:
    """One connection to a keeper (PROTOCOL §7.2). ``next`` yields ``(kind, body)``; output and
    snapshot bodies are ``{"offset", "data"}`` and advance :attr:`offset`."""

    def __init__(self, control: str, from_offset: Optional[int] = None,
                 epoch: Optional[str] = None, timeout: float = 5.0) -> None:
        self.sock = _connect(control, timeout)
        self.buf = b""
        self.offset = 0
        hello = {"proto": PROTO}  # type: Dict[str, Any]
        if from_offset is not None:
            hello["from_offset"] = from_offset
            hello["epoch"] = epoch
        self.sock.sendall(jframe(HELLO, hello))
        first = self.next(timeout=timeout)
        if first is None:
            raise TermError("timeout", "no ATTACHED")
        kind, body = first
        if kind == ERROR:
            raise TermError(body.get("code", "error"), body.get("message", ""))
        if kind != ATTACHED:
            raise TermError("bad_frame", "expected ATTACHED, got %d" % kind)
        self.attached = body

    def _recv_exact(self, n: int, deadline: float) -> Optional[bytes]:
        while len(self.buf) < n:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            self.sock.settimeout(remaining)
            try:
                data = self.sock.recv(65536)
            except socket.timeout:
                return None
            if not data:
                raise TermError("closed", "the keeper closed the connection")
            self.buf += data
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def next(self, timeout: float = 5.0) -> Optional[Tuple[int, Any]]:
        deadline = time.monotonic() + timeout
        if len(self.buf) < 4:
            more = self._recv_exact(4, deadline)
            if more is None:
                return None
            self.buf = more + self.buf
        (length,) = struct.unpack(">I", self.buf[:4])
        if length < 1 or length > MAX_FRAME + 16:
            raise TermError("bad_frame", "length %d" % length)
        body = self._recv_exact(4 + length, deadline)
        if body is None:
            return None
        kind, payload = body[4], body[5:]
        if kind == OUTPUT:
            (offset,) = struct.unpack(">Q", payload[:8])
            data = payload[8:]
            self.offset = offset + len(data)
            return kind, {"offset": offset, "data": data}
        if kind == SNAPSHOT:
            (n,) = struct.unpack(">I", payload[:4])
            head = json.loads(payload[4:4 + n].decode("utf-8"))
            self.offset = head["offset"]
            return kind, {"offset": head["offset"], "data": payload[4 + n:]}
        return kind, json.loads(payload.decode("utf-8")) if payload else {}

    def input(self, data: bytes) -> None:
        self.sock.sendall(frame(INPUT, data))

    def resize(self, rows: int, cols: int) -> None:
        self.sock.sendall(jframe(RESIZE, {"rows": rows, "cols": cols}))

    def kill(self, sig: Optional[Any] = None) -> None:
        self.sock.sendall(jframe(KILL, {} if sig is None else {"signal": int(sig)}))

    def set_cli_hook(self, path: str) -> None:
        self.sock.sendall(jframe(SET_CLI_HOOK, {"path": path}))

    def set_restore(self, agent: Dict[str, str]) -> None:
        self.sock.sendall(jframe(SET_RESTORE, {"agent": agent}))

    def remove(self) -> None:
        self.sock.sendall(jframe(REMOVE, {}))

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass


def kill(term_id: str, sig: Optional[Any] = None) -> None:
    """End the terminal's process group: SIGHUP, then SIGKILL after 3 s (FR-M11)."""
    c = Client(_find(term_id)["control"])
    try:
        c.kill(sig)
        time.sleep(0.05)
    finally:
        c.close()


def remove(term_id: str) -> None:
    """End the keeper of a finished terminal; a running one is refused (``conflict``)."""
    c = Client(_find(term_id)["control"])
    try:
        c.remove()
        while True:
            got = c.next(timeout=1.0)
            if got is None:
                return
            kind, body = got
            if kind == ERROR:
                raise TermError(body.get("code", "error"), body.get("message", ""))
    except TermError as e:
        if e.code == "closed":
            return
        raise
    finally:
        c.close()


DETACH_KEY = b"\x1d"  # Ctrl-]


def _exit_code(body: Dict[str, Any]) -> int:
    """The child's exit as a process exit code: its code, or 128 + the signal that ended it."""
    if body.get("code") is not None:
        return int(body["code"])
    if body.get("signal") is not None:
        return 128 + int(body["signal"])
    return 1


def run(argv: Optional[Sequence[str]] = None, command: Optional[str] = None,
        cwd: Optional[str] = None, project: Optional[str] = None,
        tags: Optional[Dict[str, str]] = None) -> int:
    """``term run``: a new ``command`` terminal, attached here; returns the child's exit code.

    ``command`` runs through the user's shell, as ``sh -c`` would (VS Code's automationProfile).
    """
    if command is not None:
        shell = login_shell()[0]
        argv = [shell, "/c", command] if os.name == "nt" else [shell, "-c", command]
    if not argv:
        raise TermError("bad_request", "term run needs -c COMMAND or argv")
    size = (24, 80)
    try:
        got = os.get_terminal_size(1)
        size = (got.lines, got.columns)
    except OSError:
        pass
    info = new(list(argv), cwd=cwd, rows=size[0], cols=size[1], project=project, tags=tags,
               kind="command")
    return attach(info["term_id"])


def attach(term_id: str) -> int:
    """Attach this terminal to the persistent one until Ctrl-] (FR-M11). The keeper's output
    goes to stdout, stdin goes to the shell, and this terminal's size follows. Detaching, or the
    connection ending, leaves the persistent terminal as it is: 0. When the child exits while
    attached, returns its exit code (128 + signal). The end of stdin only stops the input."""
    info = _find(term_id)
    c = Client(info["control"])
    if os.name == "nt" or not os.isatty(0):
        return _attach_threaded(c)
    import termios
    import tty
    stdin, stdout = 0, 1
    is_tty = os.isatty(stdin)
    saved = termios.tcgetattr(stdin) if is_tty else None

    def follow_size(*_: Any) -> None:
        try:
            size = os.get_terminal_size(stdout)
            c.resize(size.lines, size.columns)
        except OSError:
            pass

    if is_tty:
        tty.setraw(stdin)
        follow_size()
        signal.signal(signal.SIGWINCH, follow_size)
    sel = selectors.DefaultSelector()
    sel.register(stdin, selectors.EVENT_READ, "in")
    sel.register(c.sock, selectors.EVENT_READ, "keeper")
    try:
        while True:
            for key, _ in sel.select(timeout=1.0):
                if key.data == "in":
                    data = os.read(stdin, 65536)
                    if not data:
                        sel.unregister(stdin)  # no more input; the output goes on until EXIT
                        continue
                    if DETACH_KEY in data:
                        before = data.split(DETACH_KEY, 1)[0]
                        if before:
                            c.input(before)
                        return 0
                    c.input(data)
                else:
                    while True:
                        got = c.next(timeout=0.05)
                        if got is None:
                            break
                        kind, body = got
                        if kind in (OUTPUT, SNAPSHOT):
                            os.write(stdout, body["data"])
                        elif kind == EXIT:
                            return _exit_code(body)
                        if not c.buf:
                            break
    except TermError as e:
        if e.code == "closed":
            return 0
        raise
    finally:
        if saved is not None:
            termios.tcsetattr(stdin, termios.TCSADRAIN, saved)
        c.close()


def _check_own_socket(control: str) -> None:
    """POSIX side of the account check (PROTOCOL §3.2) for ``attach --frames``: the socket and
    its folder belong to this user and the folder is closed to other users' writes."""
    st = os.lstat(control)
    folder = os.path.dirname(control)
    dst = os.lstat(folder)
    uid = os.getuid()
    if not stat.S_ISSOCK(st.st_mode):
        raise TermError("forbidden", "%s is not a socket" % control)
    if st.st_uid != uid or dst.st_uid != uid:
        raise TermError("forbidden", "%s belongs to another user" % control)
    if not stat.S_ISDIR(dst.st_mode) or dst.st_mode & 0o022:
        raise TermError("forbidden", "%s is open to other users" % folder)


def attach_frames(term_id: str) -> int:
    """Relay the keeper's socket over stdio, byte for byte (FR-M11 ``attach --frames``): the
    caller writes every frame, ``HELLO`` first. Refused (1, the reason on stderr) unless the
    keeper runs as this account: the socket check on POSIX, the pipe server's SID on Windows.
    Ends with 0 when the keeper closes the connection or stdin ends; the terminal goes on."""
    from darkpyonix import _winpipe
    try:
        control = _find(term_id)["control"]
        if not _winpipe.is_pipe_name(control):
            _check_own_socket(control)
        sock = _connect(control, 5.0)
    except (TermError, OSError) as e:
        print("darkpyonix term: %s" % e, file=sys.stderr)
        return 1
    sock.settimeout(None)
    stdin, stdout = 0, 1
    if os.name == "nt":  # pragma: no cover - needs Windows
        import msvcrt
        msvcrt.setmode(stdin, os.O_BINARY)  # type: ignore[attr-defined]
        msvcrt.setmode(stdout, os.O_BINARY)  # type: ignore[attr-defined]

    def pump_input() -> None:
        try:
            while True:
                data = os.read(stdin, 65536)
                if not data:
                    break
                sock.sendall(data)
        except OSError:
            pass
        finally:
            try:
                sock.shutdown(socket.SHUT_RDWR)  # wakes the reader below
            except OSError:
                pass

    threading.Thread(target=pump_input, name="term-frames-in", daemon=True).start()
    try:
        while True:
            data = sock.recv(65536)
            if not data:
                break
            view = memoryview(data)
            while view:
                view = view[os.write(stdout, view):]
    except OSError:
        pass
    finally:
        sock.close()
    return 0


def _attach_threaded(c: Client) -> int:
    """``attach`` where stdin cannot be selected (Windows) or is not a terminal: one thread sends
    stdin to the shell, this one writes the output and follows the console's size."""
    stdin, stdout = 0, 1
    restore = _console_vt_mode() if os.name == "nt" else None
    done = threading.Event()

    def pump_input() -> None:
        try:
            while not done.is_set():
                data = os.read(stdin, 65536)
                if not data:
                    return  # no more input; the output goes on until EXIT
                if DETACH_KEY in data:
                    before = data.split(DETACH_KEY, 1)[0]
                    if before:
                        c.input(before)
                    break
                c.input(data)
        except (OSError, TermError):
            return
        done.set()

    threading.Thread(target=pump_input, name="dkp-attach-in", daemon=True).start()
    size = None
    try:
        while not done.is_set():
            try:
                now = os.get_terminal_size(stdout)
                if now != size:
                    size = now
                    c.resize(now.lines, now.columns)
            except OSError:
                pass
            got = c.next(timeout=0.2)
            if got is None:
                continue
            kind, body = got
            if kind in (OUTPUT, SNAPSHOT):
                os.write(stdout, body["data"])
            elif kind == EXIT:
                return _exit_code(body)
        return 0
    except TermError as e:
        if e.code == "closed":
            return 0
        raise
    finally:
        done.set()
        if restore is not None:
            restore()
        c.close()


def _console_vt_mode() -> Any:  # pragma: no cover - needs Windows
    """Put the Windows console in raw VT mode; returns the function that puts it back, or None."""
    import ctypes
    from ctypes import wintypes
    k32 = ctypes.WinDLL("kernel32", use_last_error=True)
    h_in, h_out = k32.GetStdHandle(-10), k32.GetStdHandle(-11)
    old_in, old_out = wintypes.DWORD(), wintypes.DWORD()
    if not k32.GetConsoleMode(h_in, ctypes.byref(old_in)):
        return None  # stdin is a pipe or a file
    k32.GetConsoleMode(h_out, ctypes.byref(old_out))
    ENABLE_PROCESSED_INPUT, ENABLE_LINE_INPUT, ENABLE_ECHO_INPUT = 0x1, 0x2, 0x4
    ENABLE_VIRTUAL_TERMINAL_INPUT, ENABLE_VIRTUAL_TERMINAL_PROCESSING = 0x200, 0x4
    raw = (old_in.value & ~(ENABLE_PROCESSED_INPUT | ENABLE_LINE_INPUT | ENABLE_ECHO_INPUT)) | ENABLE_VIRTUAL_TERMINAL_INPUT
    k32.SetConsoleMode(h_in, raw)
    k32.SetConsoleMode(h_out, old_out.value | ENABLE_VIRTUAL_TERMINAL_PROCESSING)

    def put_back() -> None:
        k32.SetConsoleMode(h_in, old_in.value)
        k32.SetConsoleMode(h_out, old_out.value)
    return put_back


# ---------------------------------------------------------------- CLI backend

def main(argv: Optional[Sequence[str]] = None) -> int:
    import argparse
    parser = argparse.ArgumentParser(prog="darkpyonix term")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_new = sub.add_parser("new")
    p_new.add_argument("--cwd")
    p_new.add_argument("--size", default="24x80")
    p_new.add_argument("--project")
    p_new.add_argument("--tag", action="append", default=[])
    p_new.add_argument("--env", action="append", default=[])
    p_new.add_argument("--kind", choices=["shell", "agent", "command"])
    p_new.add_argument("--no-restore", action="store_true")
    p_new.add_argument("argv", nargs=argparse.REMAINDER)
    p_list = sub.add_parser("list")
    p_list.add_argument("--project")
    p_list.add_argument("--json", action="store_true")
    p_kill = sub.add_parser("kill")
    p_kill.add_argument("term_id")
    p_kill.add_argument("--signal")
    p_attach = sub.add_parser("attach")
    p_attach.add_argument("--frames", action="store_true")
    p_attach.add_argument("term_id")
    p_run = sub.add_parser("run")
    p_run.add_argument("--cwd")
    p_run.add_argument("--project")
    p_run.add_argument("--tag", action="append", default=[])
    p_run.add_argument("-c", dest="command")
    p_run.add_argument("argv", nargs=argparse.REMAINDER)
    p_rm = sub.add_parser("rm")
    p_rm.add_argument("term_id")
    sub.add_parser("restore")
    a = parser.parse_args(argv)
    try:
        if a.cmd == "new":
            rows, cols = (int(x) for x in a.size.lower().split("x"))
            cmd = [x for x in a.argv if x != "--"] if a.argv else None
            info = new(cmd, cwd=a.cwd, rows=rows, cols=cols, project=a.project,
                       tags=dict(t.split("=", 1) for t in a.tag),
                       env=dict(e.split("=", 1) for e in a.env), kind=a.kind,
                       restore=not a.no_restore)
            print(json.dumps(info))
        elif a.cmd == "list":
            terms = list_terms(project=a.project)
            if a.json:
                print(json.dumps(terms))
            else:
                for t in terms:
                    print("%s  %-7s  %s  %s" % (t["term_id"], t["state"], t.get("cwd", ""), " ".join(t.get("argv", []))))
        elif a.cmd == "kill":
            sig = getattr(signal, a.signal) if a.signal and hasattr(signal, a.signal) else (int(a.signal) if a.signal else None)
            kill(a.term_id, sig)
        elif a.cmd == "attach":
            return attach_frames(a.term_id) if a.frames else attach(a.term_id)
        elif a.cmd == "run":
            return run([x for x in a.argv if x != "--"] or None, command=a.command, cwd=a.cwd,
                       project=a.project, tags=dict(t.split("=", 1) for t in a.tag))
        elif a.cmd == "rm":
            remove(a.term_id)
        elif a.cmd == "restore":
            print(json.dumps(restore_all()))
    except TermError as e:
        print("darkpyonix term: %s" % e, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
