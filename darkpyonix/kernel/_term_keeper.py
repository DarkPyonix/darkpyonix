"""The persistent terminal keeper: one process per terminal (SPEC FR-M11, FR-M12, PROTOCOL §7).

The keeper owns the PTY and the child, keeps the output in a ring with growing offsets, serves
any number of clients on a user-only Unix socket, and announces itself over the same multicast
discovery as kernels. It writes no record of itself; the only file it keeps is the restore state
of FR-M12 (cwd, kind, tags and an agent's resume id; never the environment or the screen).

POSIX only. Standard library only; Python 3.8+.
"""
from __future__ import annotations

import errno
import fcntl
import json
import os
import pty
import secrets
import selectors
import signal
import socket
import struct
import sys
import termios
import time
from typing import Any, Dict, List, Optional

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


def _idle_limit() -> float:
    try:
        return float(os.environ.get("DARKPYONIX_TERM_EXITED_IDLE", "86400"))
    except ValueError:
        return 86400.0


def terms_dir() -> str:
    return _home.subdir("terms")


def restore_path(term_id: str) -> str:
    return os.path.join(terms_dir(), term_id + ".restore.json")


def cli_hook_path(term_id: str) -> str:
    folder = os.path.join(_home.sockets_dir(), "vscode-cli")
    os.makedirs(folder, mode=0o700, exist_ok=True)
    return os.path.join(folder, term_id + ".sock")


def login_shell() -> List[str]:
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
        self.removing = False
        self.control = _home.control_path(self.term_id)
        self.hook = cli_hook_path(self.term_id)
        self.sel = selectors.DefaultSelector()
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
        if not self.restore:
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
        argv = self.argv
        pid, fd = pty.fork()
        if pid == 0:
            try:
                os.chdir(self.cwd)
                os.execvpe(argv[0], argv, env)
            except BaseException as e:
                os.write(2, ("darkpyonix term: cannot run %s: %s\r\n" % (argv[0], e)).encode())
            os._exit(127)
        self.child, self.fd = pid, fd
        self._winsize()
        os.set_blocking(fd, False)
        self.sel.register(fd, selectors.EVENT_READ, "pty")

    def _winsize(self) -> None:
        try:
            fcntl.ioctl(self.fd, termios.TIOCSWINSZ, struct.pack("HHHH", self.rows, self.cols, 0, 0))
        except OSError:
            pass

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
            self.sel.unregister(self.fd)
        except (KeyError, ValueError):
            pass
        try:
            os.close(self.fd)
        except OSError:
            pass
        try:
            _, status = os.waitpid(self.child, 0)
        except ChildProcessError:
            status = 0
        if os.WIFSIGNALED(status):
            self.exit = {"code": None, "signal": os.WTERMSIG(status), "at": _now()}
        else:
            self.exit = {"code": os.WEXITSTATUS(status), "signal": None, "at": _now()}
        self.state = "exited"
        self.idle_since = time.monotonic()
        # A shell the user ended, or one ended through KILL, is not brought back after a reboot. One
        # killed by a signal from outside (the machine going down) keeps its restore state.
        if self.exit["signal"] is None or self.kill_at is not None:
            self.drop_restore()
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
                try:
                    os.write(self.fd, body)
                except OSError:
                    pass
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
                self._winsize()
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
            data = bytes(self.ring[start - self.base:])
            if data:
                self._send(c, frame(OUTPUT, struct.pack(">Q", start) + data))
        else:
            head = json.dumps({"offset": self.live_offset, "size": len(self.ring)}).encode("utf-8")
            self._send(c, frame(SNAPSHOT, struct.pack(">I", len(head)) + head + bytes(self.ring)))
        if self.exit is not None:
            self._send(c, jframe(EXIT, {"code": self.exit["code"], "signal": self.exit["signal"]}))
        self.responder.announce_now()
        return True

    def _kill(self, sig: Any) -> None:
        if self.state != "running":
            return
        signum = signal.SIGHUP
        if isinstance(sig, str) and hasattr(signal, sig):
            signum = getattr(signal, sig)
        elif isinstance(sig, int):
            signum = sig
        try:
            os.killpg(self.child, signum)
        except OSError:
            pass
        self.kill_at = time.monotonic() + KILL_GRACE

    def _set_hook(self, target: str) -> None:
        if not target:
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
        self.child, self.fd = 0, -1
        os.makedirs(os.path.dirname(self.control), mode=0o700, exist_ok=True)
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
        if self.restored_at:
            self.ring += RESTORED_LINE
        self.spawn()
        self.write_restore()
        signal.signal(signal.SIGTERM, lambda *_: self._stop())
        signal.signal(signal.SIGHUP, signal.SIG_IGN)
        self._running = True
        self.responder.start()
        try:
            while self._running:
                for key, events in self.sel.select(timeout=0.5):
                    if key.data == "listen":
                        self._accept(listener)
                    elif key.data == "pty":
                        self._read_pty()
                    else:
                        c = key.data
                        if events & selectors.EVENT_WRITE:
                            self._flush(c)
                        if events & selectors.EVENT_READ and c.sock.fileno() in self.clients:
                            self._read_client(c)
                if self.kill_at is not None and time.monotonic() > self.kill_at and self.state == "running":
                    try:
                        os.killpg(self.child, signal.SIGKILL)
                    except OSError:
                        pass
                if self.removing and not any(c.out for c in self.clients.values()):
                    break
                if (self.state == "exited" and not self.clients
                        and time.monotonic() - self.idle_since > _idle_limit()):
                    break
        finally:
            self.responder.stop(bye=True)
            for c in list(self.clients.values()):
                c.sock.close()
            listener.close()
            for path in (self.control, self.hook):
                try:
                    os.unlink(path)
                except OSError:
                    pass
            if self.removing:
                self.drop_restore()
        return 0

    def _stop(self) -> None:
        self._running = False

    def _read_pty(self) -> None:
        try:
            data = os.read(self.fd, CHUNK)
        except (BlockingIOError, InterruptedError):
            return
        except OSError as e:
            if e.errno != errno.EIO:
                raise
            data = b""
        if data:
            self._append(data)
        else:
            self._child_exited()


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
