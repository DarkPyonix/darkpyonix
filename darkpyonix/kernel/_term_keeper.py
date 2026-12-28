"""The persistent terminal keeper: one process per terminal (SPEC FR-M11, FR-M12, PROTOCOL §7).

The keeper owns the PTY and the child, keeps the output in a ring with growing offsets, serves
any number of clients on a user-only Unix socket, and announces itself over the same multicast
discovery as kernels. It writes no record of itself; the only file it keeps is the restore state
of FR-M12 (cwd, kind, tags and an agent's resume id; never the environment or the screen).

POSIX uses a PTY and a Unix socket; Windows a ConPTY in a job object and a user-only named pipe
(``_conpty``, ``_winpipe``). Standard library only; Python 3.8+.
"""
from __future__ import annotations

import errno
import json
import os
import secrets
import selectors
import signal
import socket
import struct
import sys
import threading
import time
from typing import Any, Dict, List, Optional

if os.name != "nt":
    import fcntl
    import pty
    import termios

from darkpyonix import _home
from darkpyonix._discovery import DiscoveryResponder

PROTO = 1
FORMAT = 1
RING = 4 << 20
MAX_FRAME = 1 << 20
CHUNK = 64 * 1024
KILL_GRACE = 3.0

HELLO, INPUT, RESIZE, KILL, SET_CLI_HOOK, REMOVE, SET_RESTORE = 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07
ATTACHED, SNAPSHOT, OUTPUT, INFO, EXIT, ERROR = 0x81, 0x82, 0x83, 0x84, 0x85, 0x86

RESTORED_LINE = "\x1b[2m재시작 후 복원됨\x1b[0m\r\n".encode("utf-8")

# The agents FR-M12 can relaunch, and how each resumes a session by id.
AGENT_RESUME = {
    "claude": lambda rid: ["claude", "--resume", rid],
    "codex": lambda rid: ["codex", "resume", rid],
    "gemini": lambda rid: ["gemini", "--resume", rid],
}


def _seconds(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return default


def _idle_limit() -> float:
    return _seconds("DARKPYONIX_TERM_EXITED_IDLE", 86400.0)


def _restore_grace() -> float:
    """How long the restore state of a child that ended by itself is kept (FR-M12). A shutdown
    signals the child and the keeper together, so a keeper that lives on saw the user's own exit."""
    return _seconds("DARKPYONIX_TERM_RESTORE_GRACE", 10.0)


def terms_dir() -> str:
    return _home.subdir("terms")


def restore_path(term_id: str) -> str:
    return os.path.join(terms_dir(), term_id + ".restore.json")


def control_address(term_id: str) -> str:
    """The keeper's socket (POSIX) or pipe name (Windows), announced as ``control``."""
    if os.name == "nt":
        from darkpyonix import _winpipe
        return _winpipe.pipe_name(_home.user_tag(), term_id)
    return _home.control_path(term_id)


def cli_hook_path(term_id: str) -> str:
    if os.name == "nt":
        from darkpyonix import _winpipe
        return _winpipe.pipe_name(_home.user_tag(), "vscode-cli-" + term_id)
    folder = os.path.join(_home.sockets_dir(), "vscode-cli")
    os.makedirs(folder, mode=0o700, exist_ok=True)
    return os.path.join(folder, term_id + ".sock")


def login_shell() -> List[str]:
    if os.name == "nt":
        return [os.environ.get("COMSPEC") or "cmd.exe"]
    shell = os.environ.get("SHELL") or "/bin/sh"
    return [shell, "-l"]


def frame(kind: int, body: bytes) -> bytes:
    return struct.pack(">IB", len(body) + 1, kind) + body


def jframe(kind: int, obj: Dict[str, Any]) -> bytes:
    return frame(kind, json.dumps(obj, separators=(",", ":")).encode("utf-8"))


class _TermResponder(DiscoveryResponder):
    OP = "term"
    BYE = "term_bye"
    ID = "term_id"


class _PosixPty:
    """The child on a PTY in its own session; ``fileno`` is the PTY master."""

    def __init__(self, argv: List[str], cwd: str, env: Dict[str, str], rows: int, cols: int) -> None:
        pid, fd = pty.fork()
        if pid == 0:
            try:
                os.chdir(cwd)
                os.execvpe(argv[0], argv, env)
            except BaseException as e:
                os.write(2, ("darkpyonix term: cannot run %s: %s\r\n" % (argv[0], e)).encode())
            os._exit(127)
        self.pid, self.fd = pid, fd
        self.resize(rows, cols)
        os.set_blocking(fd, False)

    def fileno(self) -> int:
        return self.fd

    def read(self) -> Optional[bytes]:
        try:
            return os.read(self.fd, CHUNK)
        except (BlockingIOError, InterruptedError):
            return None
        except OSError as e:
            if e.errno != errno.EIO:
                raise
            return b""

    def write(self, data: bytes) -> None:
        try:
            os.write(self.fd, data)
        except OSError:
            pass

    def resize(self, rows: int, cols: int) -> None:
        try:
            fcntl.ioctl(self.fd, termios.TIOCSWINSZ, struct.pack("HHHH", rows, cols, 0, 0))
        except OSError:
            pass

    def signal(self, sig: Any) -> None:
        signum = signal.SIGHUP
        if isinstance(sig, str) and hasattr(signal, sig):
            signum = getattr(signal, sig)
        elif isinstance(sig, int):
            signum = sig
        self._signal_groups(signum)

    def force_kill(self) -> None:
        self._signal_groups(signal.SIGKILL)

    def _signal_groups(self, signum: int) -> None:
        """The shell's group, and the terminal's foreground job when it is another group."""
        groups = [self.pid]
        try:
            fg = os.tcgetpgrp(self.fd)
            if fg > 0 and fg != self.pid:
                groups.insert(0, fg)
        except OSError:
            pass
        for group in groups:
            try:
                os.killpg(group, signum)
            except OSError:
                pass

    def finish(self) -> Dict[str, Any]:
        try:
            os.close(self.fd)
        except OSError:
            pass
        try:
            _, status = os.waitpid(self.pid, 0)
        except ChildProcessError:
            status = 0
        if os.WIFSIGNALED(status):
            return {"code": None, "signal": os.WTERMSIG(status)}
        return {"code": os.WEXITSTATUS(status), "signal": None}


class _Taken(Exception):
    """Another keeper of the same term_id is alive."""


class _Client:
    def __init__(self, sock: socket.socket) -> None:
        self.sock = sock
        self.inbuf = b""
        self.out = bytearray()
        self.hello = False


class Keeper:
    def __init__(self, spec: Dict[str, Any]) -> None:
        self.term_id = spec["term_id"]
        self.kind = spec.get("kind") or "shell"
        self.argv = spec.get("argv") or login_shell()
        self.cwd = spec.get("cwd") or os.getcwd()
        self.project = spec.get("project")
        self.tags = spec.get("tags") or {}
        self.rows, self.cols = spec.get("size", {}).get("rows", 24), spec.get("size", {}).get("cols", 80)
        self.restore = bool(spec.get("restore", True)) and self.kind != "command"
        self.agent = spec.get("agent")
        self.restored_at = spec.get("restored_at")
        self.notice = spec.get("notice")
        self.title = os.path.basename(self.argv[0])
        self.started_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        self.epoch = secrets.token_hex(8)
        self.ring = bytearray()
        self.base = 0
        self.state = "running"
        self.exit = None  # type: Optional[Dict[str, Any]]
        self.clients = {}  # type: Dict[int, _Client]
        self.idle_since = time.monotonic()
        self.kill_at = None  # type: Optional[float]
        self.drop_at = None  # type: Optional[float]  # when the restore state goes
        self.removing = False
        self.control = control_address(self.term_id)
        self.hook = cli_hook_path(self.term_id)
        self.sel = selectors.DefaultSelector()
        self.pty = None  # type: Any
        self.child = 0
        self.hook_target = ""
        self._incoming = []  # type: List[socket.socket]  # Windows: pipe connections to register
        self._incoming_lock = threading.Lock()
        self._lock_fd = -1
        self.responder = _TermResponder(self.info, _home.user_tag())

    # ------------------------------------------------------------ state

    @property
    def live_offset(self) -> int:
        return self.base + len(self.ring)

    def info(self) -> Dict[str, Any]:
        body = {
            "home": _home.home(), "term_id": self.term_id, "pid": os.getpid(), "child_pid": self.child,
            "control": self.control, "state": self.state, "argv": self.argv, "cwd": self.cwd,
            "project": self.project, "tags": self.tags, "title": self.title, "kind": self.kind,
            "size": {"rows": self.rows, "cols": self.cols}, "live_offset": self.live_offset,
            "clients": len(self.clients), "started_at": self.started_at, "host": socket.gethostname(),
            "keeper": {"proto": PROTO, "version": _version()},
        }  # type: Dict[str, Any]
        if self.exit is not None:
            body["exit"] = self.exit
        if self.restored_at:
            body["restored_at"] = self.restored_at
        return body

    def write_restore(self) -> None:
        if not self.restore or self.state != "running":
            return
        data = {"format": FORMAT, "term_id": self.term_id, "kind": self.kind, "cwd": self.cwd,
                "project": self.project, "title": self.title, "tags": self.tags,
                "size": {"rows": self.rows, "cols": self.cols}}  # type: Dict[str, Any]
        if self.agent:
            data["agent"] = self.agent
        os.makedirs(terms_dir(), mode=0o700, exist_ok=True)
        _home.write_private(restore_path(self.term_id), json.dumps(data).encode("utf-8"))

    def drop_restore(self) -> None:
        try:
            os.unlink(restore_path(self.term_id))
        except FileNotFoundError:
            pass

    # ------------------------------------------------------------ child

    def spawn(self) -> None:
        env = dict(os.environ)
        env["VSCODE_IPC_HOOK_CLI"] = self.hook
        env.setdefault("TERM", "xterm-256color")
        if os.name == "nt":
            from darkpyonix._conpty import ConPty
            self.pty = ConPty(self.argv, self.cwd, env, self.rows, self.cols)
        else:
            self.pty = _PosixPty(self.argv, self.cwd, env, self.rows, self.cols)
        self.child = self.pty.pid
        self.sel.register(self.pty, selectors.EVENT_READ, "pty")

    def _append(self, data: bytes) -> None:
        offset = self.live_offset
        self.ring += data
        if len(self.ring) > RING:
            cut = len(self.ring) - RING
            del self.ring[:cut]
            self.base += cut
        out = frame(OUTPUT, struct.pack(">Q", offset) + data)
        for c in list(self.clients.values()):
            if c.hello:
                self._send(c, out)

    def _child_exited(self) -> None:
        try:
            self.sel.unregister(self.pty)
        except (KeyError, ValueError):
            pass
        self.exit = dict(self.pty.finish(), at=_now())
        self.state = "exited"
        self.idle_since = time.monotonic()
        # A terminal ended through KILL is not brought back after a reboot, and one killed by a
        # signal from outside (the machine going down) is. One that ended with a code was ended by
        # the user, or by itself at a shutdown: it is the user's if this keeper outlives the grace.
        if self.kill_at is not None:
            self.drop_restore()
        elif self.exit["signal"] is None:
            self.drop_at = time.monotonic() + _restore_grace()
        self.kill_at = None
        out = jframe(EXIT, {"code": self.exit["code"], "signal": self.exit["signal"]})
        for c in list(self.clients.values()):
            if c.hello:
                self._send(c, out)
        self.responder.announce_now()

    # ------------------------------------------------------------ clients

    def _send(self, c: _Client, data: bytes) -> None:
        c.out += data
        if len(c.out) > RING + MAX_FRAME:
            self._drop(c)  # too slow: it reattaches with from_offset
            return
        self._flush(c)

    def _flush(self, c: _Client) -> None:
        try:
            while c.out:
                n = c.sock.send(c.out)
                del c.out[:n]
        except (BlockingIOError, InterruptedError):
            pass
        except OSError:
            self._drop(c)
            return
        events = selectors.EVENT_READ | (selectors.EVENT_WRITE if c.out else 0)
        try:
            self.sel.modify(c.sock, events, c)
        except (KeyError, ValueError):
            pass

    def _drop(self, c: _Client) -> None:
        fd = c.sock.fileno()
        if fd in self.clients:
            del self.clients[fd]
            try:
                self.sel.unregister(c.sock)
            except (KeyError, ValueError):
                pass
            c.sock.close()
            if not self.clients:
                self.idle_since = time.monotonic()
            self.responder.announce_now()

    def _accept(self, listener: socket.socket) -> None:
        try:
            sock, _ = listener.accept()
        except OSError:
            return
        sock.setblocking(False)
        c = _Client(sock)
        self.clients[sock.fileno()] = c
        self.sel.register(sock, selectors.EVENT_READ, c)

    def _read_client(self, c: _Client) -> None:
        try:
            data = c.sock.recv(CHUNK)
        except (BlockingIOError, InterruptedError):
            return
        except OSError:
            data = b""
        if not data:
            self._drop(c)
            return
        c.inbuf += data
        while len(c.inbuf) >= 5:
            (length,) = struct.unpack(">I", c.inbuf[:4])
            if length < 1 or length > MAX_FRAME:
                self._send(c, jframe(ERROR, {"code": "bad_frame", "message": "length %d" % length}))
                self._drop(c)
                return
            if len(c.inbuf) < 4 + length:
                return
            kind, body = c.inbuf[4], c.inbuf[5:4 + length]
            c.inbuf = c.inbuf[4 + length:]
            if not self._handle(c, kind, body) or c.sock.fileno() not in self.clients:
                return

    def _handle(self, c: _Client, kind: int, body: bytes) -> bool:
        if not c.hello and kind != HELLO:
            self._send(c, jframe(ERROR, {"code": "bad_frame", "message": "HELLO first"}))
            self._drop(c)
            return False
        if kind == INPUT:
            if self.state == "running":
                self.pty.write(body)
            return True
        try:
            msg = json.loads(body.decode("utf-8")) if body else {}
        except ValueError:
            self._send(c, jframe(ERROR, {"code": "bad_frame", "message": "not JSON"}))
            return True
        if kind == HELLO:
            return self._hello(c, msg)
        if kind == RESIZE:
            self.rows, self.cols = int(msg.get("rows", self.rows)), int(msg.get("cols", self.cols))
            if self.state == "running":
                self.pty.resize(self.rows, self.cols)
            self.write_restore()
            self.responder.announce_now()
        elif kind == KILL:
            self._kill(msg.get("signal"))
        elif kind == SET_CLI_HOOK:
            self._set_hook(str(msg.get("path", "")))
        elif kind == SET_RESTORE:
            agent = msg.get("agent")
            if isinstance(agent, dict) and agent.get("kind") in AGENT_RESUME and agent.get("resume_id"):
                self.agent = {"kind": agent["kind"], "resume_id": str(agent["resume_id"])}
                self.write_restore()
            else:
                self._send(c, jframe(ERROR, {"code": "bad_frame", "message": "unknown agent"}))
        elif kind == REMOVE:
            if self.state != "exited":
                self._send(c, jframe(ERROR, {"code": "conflict", "message": "the terminal is running"}))
            else:
                self.removing = True
        else:
            self._send(c, jframe(ERROR, {"code": "bad_frame", "message": "unknown frame %d" % kind}))
        return True

    def _hello(self, c: _Client, msg: Dict[str, Any]) -> bool:
        if msg.get("proto") != PROTO:
            self._send(c, jframe(ERROR, {"code": "unsupported_proto", "message": "proto %s" % msg.get("proto")}))
            self._drop(c)
            return False
        c.hello = True
        self._send(c, jframe(ATTACHED, {"proto": PROTO, "epoch": self.epoch, "info": self.info()}))
        start = msg.get("from_offset")
        if (isinstance(start, int) and msg.get("epoch") == self.epoch
                and self.base <= start <= self.live_offset):
            self._send_from(c, bytes(self.ring[start - self.base:]), start)
        else:
            # A snapshot longer than one frame continues as OUTPUT frames (PROTOCOL §7.2).
            ring = bytes(self.ring)
            head = json.dumps({"offset": self.live_offset, "size": len(ring)}).encode("utf-8")
            first = min(len(ring), CHUNK)
            self._send(c, frame(SNAPSHOT, struct.pack(">I", len(head)) + head + ring[:first]))
            self._send_from(c, ring[first:], self.base + first)
        if self.exit is not None:
            self._send(c, jframe(EXIT, {"code": self.exit["code"], "signal": self.exit["signal"]}))
        self.responder.announce_now()
        return True

    def _send_from(self, c: _Client, data: bytes, offset: int) -> None:
        """Send ``data`` starting at ``offset`` as OUTPUT frames of at most CHUNK bytes."""
        for pos in range(0, len(data), CHUNK):
            self._send(c, frame(OUTPUT, struct.pack(">Q", offset + pos) + data[pos:pos + CHUNK]))

    def _kill(self, sig: Any) -> None:
        if self.state != "running":
            return
        self.pty.signal(sig)
        self.kill_at = time.monotonic() + KILL_GRACE

    def _set_hook(self, target: str) -> None:
        if not target:
            return
        if os.name == "nt":
            self.hook_target = target  # the relay reads it for each new `code` connection
            return
        tmp = self.hook + ".%d.tmp" % os.getpid()
        try:
            if os.path.lexists(tmp):
                os.unlink(tmp)
            os.symlink(target, tmp)
            os.replace(tmp, self.hook)
        except OSError:
            pass

    # ------------------------------------------------------------ main loop

    def run(self) -> int:
        try:
            listener, pipes = self._listen()
        except _Taken:
            return 0  # another keeper already holds this term_id (FR-M12: one keeper per terminal)
        if self.restored_at:
            self.ring += RESTORED_LINE
        if self.notice:
            self.ring += ("\x1b[2m%s\x1b[0m\r\n" % self.notice).encode("utf-8")
        self.spawn()
        self.write_restore()
        self._running = True
        signal.signal(signal.SIGTERM, lambda *_: self._stop())
        if hasattr(signal, "SIGHUP"):
            signal.signal(signal.SIGHUP, signal.SIG_IGN)
        self.responder.start()
        try:
            while self._running:
                for key, events in self.sel.select(timeout=0.5):
                    if key.data == "listen":
                        self._accept(listener)
                    elif key.data == "wake":
                        self._take_incoming(listener)
                    elif key.data == "pty":
                        self._read_pty()
                    else:
                        c = key.data
                        if events & selectors.EVENT_WRITE:
                            self._flush(c)
                        if events & selectors.EVENT_READ and c.sock.fileno() in self.clients:
                            self._read_client(c)
                if self.kill_at is not None and time.monotonic() > self.kill_at and self.state == "running":
                    self.pty.force_kill()
                if self._running and self.drop_at is not None and time.monotonic() > self.drop_at:
                    self.drop_restore()
                    self.drop_at = None
                if self.removing and not any(c.out for c in self.clients.values()):
                    break
                if (self.state == "exited" and not self.clients
                        and time.monotonic() - self.idle_since > _idle_limit()):
                    if self.drop_at is not None:
                        self.drop_restore()
                    break
        finally:
            self.responder.stop(bye=True)
            for c in list(self.clients.values()):
                c.sock.close()
            for p in pipes:
                p.stop()
            listener.close()
            if os.name != "nt":
                for path in (self.control, self.hook, self.control + ".lock"):
                    try:
                        os.unlink(path)
                    except OSError:
                        pass
            if self.removing:
                self.drop_restore()
            if self._lock_fd >= 0:
                os.close(self._lock_fd)
        return 0

    def _stop(self) -> None:
        self._running = False

    def _read_pty(self) -> None:
        data = self.pty.read()
        if data is None:
            return
        if data:
            self._append(data)
        else:
            self._child_exited()

    # ------------------------------------------------------------ listening

    def _listen(self) -> Any:
        """The control listener and, on Windows, the pipe listeners that feed it.

        POSIX listens on a 0600 Unix socket. On Windows each accepted pipe connection arrives as one
        end of a socket pair (``_winpipe``); ``listener`` is then the wake-up socket that says so.

        Raises ``_Taken`` when another keeper of this ``term_id`` is alive: POSIX holds an exclusive
        ``flock`` on ``<control>.lock`` for the keeper's life; Windows creates the control pipe as
        its first instance, which fails while another process owns that name.
        """
        if os.name == "nt":
            from darkpyonix import _winpipe
            try:
                control = _winpipe.PipeListener(self.control, self._deliver)
            except OSError:
                raise _Taken()
            listener, self._wake = socket.socketpair()
            listener.setblocking(False)
            self.sel.register(listener, selectors.EVENT_READ, "wake")
            hook = _winpipe.PipeListener(self.hook, self._relay_cli)
            control.start()
            hook.start()
            return listener, [control, hook]
        os.makedirs(os.path.dirname(self.control), mode=0o700, exist_ok=True)
        fd = os.open(self.control + ".lock", os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            raise _Taken()
        self._lock_fd = fd
        if os.path.lexists(self.control):
            os.unlink(self.control)
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        old = os.umask(0o177)
        try:
            listener.bind(self.control)
        finally:
            os.umask(old)
        listener.listen(16)
        listener.setblocking(False)
        self.sel.register(listener, selectors.EVENT_READ, "listen")
        return listener, []

    def _deliver(self, sock: socket.socket) -> None:
        with self._incoming_lock:
            self._incoming.append(sock)
        try:
            self._wake.send(b"x")
        except OSError:
            pass

    def _take_incoming(self, wake: socket.socket) -> None:
        try:
            wake.recv(4096)
        except OSError:
            pass
        with self._incoming_lock:
            taken, self._incoming = self._incoming, []
        for sock in taken:
            sock.setblocking(False)
            c = _Client(sock)
            self.clients[sock.fileno()] = c
            self.sel.register(sock, selectors.EVENT_READ, c)

    def _relay_cli(self, sock: socket.socket) -> None:
        """Windows: pass one `code` CLI connection through to the editor server set by SET_CLI_HOOK."""
        from darkpyonix import _winpipe
        target = self.hook_target
        if not target:
            sock.close()
            return
        try:
            pipe = _winpipe.connect_client(target, 5.0)
        except OSError:
            sock.close()
            return

        def up() -> None:
            try:
                while True:
                    data = sock.recv(CHUNK)
                    if not data:
                        break
                    pipe.write(data)
            except OSError:
                pass
            pipe.abort()

        def down() -> None:
            try:
                while True:
                    data = pipe.read(CHUNK, None)
                    if not data:
                        break
                    sock.sendall(data)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

        threading.Thread(target=up, name="dkp-cli-up", daemon=True).start()
        threading.Thread(target=down, name="dkp-cli-down", daemon=True).start()


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _version() -> str:
    try:
        from darkpyonix import __version__
        return str(__version__)
    except Exception:
        return "0"


def main(argv: Optional[List[str]] = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    spec = json.loads(args[0])
    return Keeper(spec).run()


if __name__ == "__main__":
    sys.exit(main())
