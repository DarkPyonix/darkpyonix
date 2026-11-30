"""The Windows side of the terminal keeper (SPEC FR-M11): a ConPTY child in a job object.

``ConPty`` has the same surface as the keeper's POSIX PTY. Its output reaches the keeper's selector
through a socket pair fed by a reader thread, because ``select`` on Windows takes sockets only.
``kill`` ends the job, so everything the shell started ends with it. Standard library only; the
Win32 calls go through ``ctypes``. Imported on Windows only.
"""
from __future__ import annotations

import os
import shutil
import socket
import subprocess
import threading
from typing import Any, Dict, List, Optional

CHUNK = 64 * 1024


class _Api:  # pragma: no cover - needs Windows
    _instance = None  # type: Optional[_Api]

    @classmethod
    def get(cls) -> "_Api":
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

    def __init__(self) -> None:
        import ctypes
        from ctypes import wintypes
        self.ct, self.wt = ctypes, wintypes
        k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        H, D, B, P = wintypes.HANDLE, wintypes.DWORD, wintypes.BOOL, ctypes.c_void_p

        class COORD(ctypes.Structure):
            _fields_ = [("X", ctypes.c_short), ("Y", ctypes.c_short)]

        class STARTUPINFOW(ctypes.Structure):
            _fields_ = [("cb", D), ("lpReserved", wintypes.LPWSTR), ("lpDesktop", wintypes.LPWSTR),
                        ("lpTitle", wintypes.LPWSTR), ("dwX", D), ("dwY", D), ("dwXSize", D),
                        ("dwYSize", D), ("dwXCountChars", D), ("dwYCountChars", D),
                        ("dwFillAttribute", D), ("dwFlags", D), ("wShowWindow", wintypes.WORD),
                        ("cbReserved2", wintypes.WORD), ("lpReserved2", P), ("hStdInput", H),
                        ("hStdOutput", H), ("hStdError", H)]

        class STARTUPINFOEXW(ctypes.Structure):
            _fields_ = [("StartupInfo", STARTUPINFOW), ("lpAttributeList", P)]

        class PROCESS_INFORMATION(ctypes.Structure):
            _fields_ = [("hProcess", H), ("hThread", H), ("dwProcessId", D), ("dwThreadId", D)]

        self.COORD, self.STARTUPINFOEXW, self.PROCESS_INFORMATION = COORD, STARTUPINFOEXW, PROCESS_INFORMATION

        def proto(name: str, res: Any, *args: Any) -> Any:
            fn = getattr(k32, name)
            fn.restype, fn.argtypes = res, list(args)
            return fn

        self.CreatePipe = proto("CreatePipe", B, ctypes.POINTER(H), ctypes.POINTER(H), P, D)
        self.CreatePseudoConsole = proto("CreatePseudoConsole", ctypes.c_long, COORD, H, H, D,
                                         ctypes.POINTER(H))
        self.ResizePseudoConsole = proto("ResizePseudoConsole", ctypes.c_long, H, COORD)
        self.ClosePseudoConsole = proto("ClosePseudoConsole", None, H)
        self.InitializeProcThreadAttributeList = proto("InitializeProcThreadAttributeList", B, P, D, D,
                                                       ctypes.POINTER(ctypes.c_size_t))
        self.UpdateProcThreadAttribute = proto("UpdateProcThreadAttribute", B, P, D, ctypes.c_size_t,
                                               P, ctypes.c_size_t, P, P)
        self.DeleteProcThreadAttributeList = proto("DeleteProcThreadAttributeList", None, P)
        self.CreateProcessW = proto("CreateProcessW", B, wintypes.LPCWSTR, wintypes.LPWSTR, P, P, B, D,
                                    P, wintypes.LPCWSTR, ctypes.POINTER(STARTUPINFOEXW),
                                    ctypes.POINTER(PROCESS_INFORMATION))
        self.CreateJobObjectW = proto("CreateJobObjectW", H, P, wintypes.LPCWSTR)
        self.AssignProcessToJobObject = proto("AssignProcessToJobObject", B, H, H)
        self.TerminateJobObject = proto("TerminateJobObject", B, H, wintypes.UINT)
        self.ResumeThread = proto("ResumeThread", D, H)
        self.WaitForSingleObject = proto("WaitForSingleObject", D, H, D)
        self.GetExitCodeProcess = proto("GetExitCodeProcess", B, H, ctypes.POINTER(D))
        self.ReadFile = proto("ReadFile", B, H, P, D, ctypes.POINTER(D), P)
        self.WriteFile = proto("WriteFile", B, H, P, D, ctypes.POINTER(D), P)
        self.CloseHandle = proto("CloseHandle", B, H)

    def check(self, ok: Any) -> None:
        if not ok:
            raise self.ct.WinError(self.ct.get_last_error())


def environment_block(env: Dict[str, str]) -> str:
    """``CREATE_UNICODE_ENVIRONMENT`` block: ``k=v`` entries sorted without case, double NUL at the end."""
    items = sorted(env.items(), key=lambda kv: kv[0].upper())
    return "".join("%s=%s\0" % (k, v) for k, v in items) + "\0"


def command_line(argv: List[str], env: Dict[str, str]) -> List[str]:
    """``argv`` with its program resolved on the child's ``PATH`` (``CreateProcessW`` searches ours)."""
    found = shutil.which(argv[0], path=env.get("PATH") or env.get("Path"))
    return [found or argv[0]] + list(argv[1:])


class ConPty:  # pragma: no cover - needs Windows
    """A child on a pseudo console. ``sock`` is readable when output (or end of output) is there."""

    def __init__(self, argv: List[str], cwd: str, env: Dict[str, str], rows: int, cols: int) -> None:
        a = self.a = _Api.get()
        ct, wt = a.ct, a.wt
        self._lock = threading.Lock()
        self._closed = False
        in_read, in_write, out_read, out_write = wt.HANDLE(), wt.HANDLE(), wt.HANDLE(), wt.HANDLE()
        a.check(a.CreatePipe(ct.byref(in_read), ct.byref(in_write), None, 0))
        a.check(a.CreatePipe(ct.byref(out_read), ct.byref(out_write), None, 0))
        self.hpc = wt.HANDLE()
        hr = a.CreatePseudoConsole(a.COORD(cols, rows), in_read, out_write, 0, ct.byref(self.hpc))
        a.CloseHandle(in_read)
        a.CloseHandle(out_write)
        if hr != 0:
            raise OSError("CreatePseudoConsole failed (0x%08x)" % (hr & 0xFFFFFFFF))
        self._in, self._out = in_write, out_read

        size = ct.c_size_t()
        a.InitializeProcThreadAttributeList(None, 1, 0, ct.byref(size))
        attrs = ct.create_string_buffer(size.value)
        a.check(a.InitializeProcThreadAttributeList(attrs, 1, 0, ct.byref(size)))
        PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE = 0x00020016
        a.check(a.UpdateProcThreadAttribute(attrs, 0, PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE, self.hpc,
                                            ct.sizeof(wt.HANDLE), None, None))
        si = a.STARTUPINFOEXW()
        si.StartupInfo.cb = ct.sizeof(a.STARTUPINFOEXW)
        # Null standard handles: without them the child takes the keeper's redirected ones (NUL and
        # the log file) instead of the pseudo console's, and a shell reading NUL exits at once.
        STARTF_USESTDHANDLES = 0x100
        si.StartupInfo.dwFlags = STARTF_USESTDHANDLES
        si.lpAttributeList = ct.cast(attrs, ct.c_void_p)
        pi = a.PROCESS_INFORMATION()
        EXTENDED_STARTUPINFO_PRESENT, CREATE_UNICODE_ENVIRONMENT, CREATE_SUSPENDED = 0x80000, 0x400, 0x4
        cmd = ct.create_unicode_buffer(subprocess.list2cmdline(command_line(argv, env)))
        block = ct.create_unicode_buffer(environment_block(env))
        try:
            a.check(a.CreateProcessW(
                None, cmd, None, None, False,
                EXTENDED_STARTUPINFO_PRESENT | CREATE_UNICODE_ENVIRONMENT | CREATE_SUSPENDED,
                ct.cast(block, ct.c_void_p), cwd, ct.byref(si), ct.byref(pi)))
        finally:
            a.DeleteProcThreadAttributeList(attrs)
        self.process = pi.hProcess
        self.pid = int(pi.dwProcessId)
        # The job holds the shell and all it starts, so KILL ends the whole tree (FR-M11).
        self.job = a.CreateJobObjectW(None, None)
        a.check(self.job)
        a.check(a.AssignProcessToJobObject(self.job, self.process))
        a.ResumeThread(pi.hThread)
        a.CloseHandle(pi.hThread)

        self._near, self.sock = socket.socketpair()
        self.sock.setblocking(False)
        threading.Thread(target=self._pump, name="dkp-conpty-out", daemon=True).start()
        threading.Thread(target=self._wait, name="dkp-conpty-wait", daemon=True).start()

    def fileno(self) -> int:
        return self.sock.fileno()

    def _pump(self) -> None:
        a, ct = self.a, self.a.ct
        buf = ct.create_string_buffer(CHUNK)
        n = a.wt.DWORD()
        try:
            while a.ReadFile(self._out, buf, CHUNK, ct.byref(n), None) and n.value:
                self._near.sendall(buf.raw[:n.value])
        except OSError:
            pass
        try:
            self._near.shutdown(socket.SHUT_WR)
        except OSError:
            pass

    def _wait(self) -> None:
        # The output pipe ends only when the pseudo console closes, so close it once the child ends.
        self.a.WaitForSingleObject(self.process, 0xFFFFFFFF)
        self._close_console()

    def _close_console(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
        self.a.ClosePseudoConsole(self.hpc)

    def read(self) -> Optional[bytes]:
        """Output, ``b""`` at the end, ``None`` when nothing is there yet."""
        try:
            return self.sock.recv(CHUNK)
        except (BlockingIOError, InterruptedError):
            return None
        except OSError:
            return b""

    def write(self, data: bytes) -> None:
        a, ct = self.a, self.a.ct
        n = a.wt.DWORD()
        view = memoryview(bytes(data))
        while view:
            if not a.WriteFile(self._in, bytes(view), len(view), ct.byref(n), None) or not n.value:
                return
            view = view[n.value:]

    def resize(self, rows: int, cols: int) -> None:
        with self._lock:
            if not self._closed:
                self.a.ResizePseudoConsole(self.hpc, self.a.COORD(cols, rows))

    def signal(self, sig: Any) -> None:
        """Windows has no signals for a console tree: end the job (SPEC FR-M11)."""
        self.force_kill()

    def force_kill(self) -> None:
        self.a.TerminateJobObject(self.job, 1)

    def finish(self) -> Dict[str, Any]:
        a, ct = self.a, self.a.ct
        a.WaitForSingleObject(self.process, 5000)
        code = a.wt.DWORD()
        a.GetExitCodeProcess(self.process, ct.byref(code))
        self._close_console()
        for h in (self._in, self._out, self.process, self.job):
            a.CloseHandle(h)
        for s in (self.sock, self._near):
            try:
                s.close()
            except OSError:
                pass
        return {"code": int(code.value), "signal": None}

