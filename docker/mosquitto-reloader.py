#!/usr/bin/env python3
"""Single-purpose authenticated Mosquitto SIGHUP helper."""

import fcntl
import hashlib
import hmac
import json
import re
import tempfile
from pathlib import Path
import os
import signal
import stat
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TOKEN = os.environ.get("OWNER_ACL_RELOAD_TOKEN", "")
LOG_PATH = os.environ.get("MOSQUITTO_LOG_PATH", "/mosquitto/log/mosquitto.log")
ACL_PATH = os.environ.get("MOSQUITTO_ACL_PATH", "/mosquitto/config/acl")
PASSWD_PATH = os.environ.get("MOSQUITTO_PASSWD_PATH", "/mosquitto/config/passwd")
RELOAD_ACK_TIMEOUT_SECONDS = float(os.environ.get("MOSQUITTO_RELOAD_ACK_TIMEOUT_SECONDS", "3"))
RELOAD_MARKER = b"Reloading config."
RELOAD_LOCK = threading.Lock()
RELOAD_FIFO = os.environ.get("MOSQUITTO_RELOAD_FIFO", "")


def open_reload_fifo(path: str) -> int:
    """Open only the broker UID's private FIFO, without waiting for a reader."""
    if not os.path.isabs(path) or os.path.realpath(path) != path:
        raise RuntimeError("Mosquitto control FIFO must have a canonical path without symlinks")
    directory = os.stat(os.path.dirname(path), follow_symlinks=False)
    if not stat.S_ISDIR(directory.st_mode) or directory.st_uid != os.getuid() \
            or directory.st_gid != os.getgid() or stat.S_IMODE(directory.st_mode) != 0o700:
        raise RuntimeError("Mosquitto control directory is not privately owned by the broker UID")
    metadata = os.stat(path, follow_symlinks=False)
    if not stat.S_ISFIFO(metadata.st_mode) or metadata.st_uid != os.getuid() \
            or metadata.st_gid != os.getgid() or stat.S_IMODE(metadata.st_mode) != 0o600:
        raise RuntimeError("Mosquitto control endpoint is not the broker UID's private FIFO")
    descriptor = os.open(path, os.O_WRONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    opened = os.fstat(descriptor)
    if (opened.st_dev, opened.st_ino) != (metadata.st_dev, metadata.st_ino):
        os.close(descriptor)
        raise RuntimeError("Mosquitto control FIFO changed while opening it")
    return descriptor


def ensure_config_ownership() -> None:
    """Rewrite broker config files owned by another UID as the broker runtime UID.

    Mosquitto rejects password/ACL files it does not own (warning today, load
    failure in future releases). The backend writes ``acl`` atomically as its own
    UID, so ownership must be normalised immediately before every reload.
    """
    for path in (ACL_PATH, PASSWD_PATH):
        try:
            metadata = os.stat(path, follow_symlinks=False)
        except FileNotFoundError:
            continue
        if metadata.st_uid == os.getuid():
            continue
        # newuser and enrollment replace passwd under this directory lock.
        # Taking a snapshot before acquiring it can resurrect the old file.
        directory = os.open(os.path.dirname(path), os.O_RDONLY | os.O_DIRECTORY)
        try:
            fcntl.flock(directory, fcntl.LOCK_EX)
            metadata = os.stat(path, follow_symlinks=False)
            if metadata.st_uid != os.getuid():
                rewrite_as_runtime_user(path, metadata)
        finally:
            os.close(directory)


def rewrite_as_runtime_user(path: str, metadata: os.stat_result) -> None:
    temporary = f"{path}.{os.getpid()}.owner"
    try:
        with open(path, "rb") as source:
            content = source.read()
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o640)
        with os.fdopen(descriptor, "wb") as destination:
            destination.write(content)
            destination.flush()
            os.fsync(destination.fileno())
        os.chmod(temporary, 0o640)
        os.replace(temporary, path)
        print(
            f"[mosquitto-reloader] normalised {path} ownership "
            f"{metadata.st_uid}:{metadata.st_gid} -> {os.getuid()}:{os.getgid()}",
            flush=True,
        )
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass



def ensure_log_permissions() -> None:
    metadata = os.stat(LOG_PATH, follow_symlinks=False)
    if metadata.st_uid != os.getuid():
        raise RuntimeError("Mosquitto log is not owned by the broker runtime UID")
    if stat.S_IMODE(metadata.st_mode) != 0o640:
        os.chmod(LOG_PATH, 0o640, follow_symlinks=False)


def capture_log_cursor(log_path: str = LOG_PATH) -> tuple[int, int, int]:
    metadata = os.stat(log_path, follow_symlinks=False)
    return metadata.st_dev, metadata.st_ino, metadata.st_size


def wait_for_reload_ack(
    cursor: tuple[int, int, int],
    timeout_seconds: float = RELOAD_ACK_TIMEOUT_SECONDS,
    log_path: str = LOG_PATH,
) -> bool:
    """Wait for a reload marker appended after cursor, tolerating log rotation."""
    device, inode, offset = cursor
    trailing = b""
    deadline = time.monotonic() + timeout_seconds
    while True:
        try:
            with open(log_path, "rb", buffering=0) as broker_log:
                metadata = os.fstat(broker_log.fileno())
                if (metadata.st_dev, metadata.st_ino) != (device, inode) or metadata.st_size < offset:
                    device, inode, offset = metadata.st_dev, metadata.st_ino, 0
                    trailing = b""
                broker_log.seek(offset)
                appended = broker_log.read()
                if appended:
                    candidate = trailing + appended
                    if RELOAD_MARKER in candidate:
                        return True
                    trailing = candidate[-(len(RELOAD_MARKER) - 1):]
                    offset = broker_log.tell()
        except FileNotFoundError:
            # A rotating logger may briefly remove the path before recreating it.
            device, inode, offset = -1, -1, 0
            trailing = b""

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        time.sleep(min(0.05, remaining))


def resolve_broker_pid(proc_root: Path = Path('/proc')) -> int:
    matches = []
    for entry in proc_root.iterdir():
        if not entry.name.isdecimal() or int(entry.name) == os.getpid():
            continue
        try:
            if (entry / 'comm').read_bytes().strip() == b'mosquitto':
                matches.append(int(entry.name))
        except OSError:
            continue  # A process may exit during enumeration.
    if len(matches) != 1:
        raise RuntimeError('Expected one Mosquitto process in the shared PID namespace')
    return matches[0]


def signal_and_wait_for_reload(
    log_path: str = LOG_PATH,
    timeout_seconds: float = RELOAD_ACK_TIMEOUT_SECONDS,
) -> bool:
    cursor = capture_log_cursor(log_path)
    if RELOAD_FIFO:
        descriptor = open_reload_fifo(RELOAD_FIFO)
        try:
            if os.write(descriptor, b"reload\n") != 7:
                raise RuntimeError("Mosquitto reload command was not written completely")
        finally:
            os.close(descriptor)
    else:
        os.kill(resolve_broker_pid(), signal.SIGHUP)
    return wait_for_reload_ack(cursor, timeout_seconds, log_path)


def require_scoped_broker() -> None:
    marker = Path(LOG_PATH).with_name(".ukmesh-session-scope-v3")
    descriptor = os.open(marker, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o600:
            raise RuntimeError("invalid broker session marker")
        try:
            fcntl.flock(descriptor, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        raise RuntimeError("broker session isolation is inactive")
    finally:
        os.close(descriptor)


PLAIN_USERNAME = re.compile(r"[a-z][a-z0-9-]{0,23}")
LEGACY_USERNAME = re.compile(r"(?:obs-[0-9a-f]{24}|obs\.[a-z][a-z0-9-]{0,23})")


def username_available(username: str) -> bool:
    if not PLAIN_USERNAME.fullmatch(username):
        return False
    path = Path(PASSWD_PATH)
    marker = path.parent / "enrolled-users" / username
    names = {username.encode(), ("obs." + username).encode()}
    return not marker.exists() and all(line.partition(b":")[0] not in names
                                       for line in path.read_bytes().splitlines())


def install_credential(username: str, hashed: str) -> None:
    if not (PLAIN_USERNAME.fullmatch(username) or LEGACY_USERNAME.fullmatch(username)) or not re.fullmatch(
            r"\$7\$101\$[A-Za-z0-9+/]{16}\$[A-Za-z0-9+/]{86}==", hashed):
        raise ValueError("invalid credential")
    path = Path(PASSWD_PATH)
    descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        # newuser takes the same directory inode lock for password mutations.
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        before = path.read_bytes()
        entry = (username + ":" + hashed).encode("ascii")
        matches = [line for line in before.splitlines() if line.partition(b":")[0] == username.encode()]
        alias = username[4:] if username.startswith("obs.") else "obs." + username
        if not matches and any(line.partition(b":")[0] == alias.encode() for line in before.splitlines()):
            raise ValueError("username already used")
        if matches and matches != [entry]:
            raise ValueError("reserved username already in use")
        if PLAIN_USERNAME.fullmatch(username):
            # Persist account provenance before making the password usable. A retry
            # of this job can finish after a crash without exposing an unscoped login.
            markers = path.parent / "enrolled-users"
            markers.mkdir(mode=0o750, exist_ok=True)
            marker = markers / username
            # The marker binds the pending installation to this exact hash even
            # if an interrupted write did not reach the password file.
            fingerprint = hashlib.sha256(entry).hexdigest().encode("ascii")
            if marker.exists():
                if marker.read_bytes() != fingerprint:
                    raise ValueError("username already used")
            else:
                with tempfile.NamedTemporaryFile(dir=markers, delete=False) as temp:
                    try:
                        temp.write(fingerprint)
                        temp.flush()
                        os.fsync(temp.fileno())
                        os.replace(temp.name, marker)
                    finally:
                        Path(temp.name).unlink(missing_ok=True)
            directory = os.open(markers, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
            os.fsync(descriptor)
        if matches:
            return
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as out:
            try:
                out.write(before)
                if before and not before.endswith(b"\n"):
                    out.write(b"\n")
                out.write(entry + b"\n")
                out.flush()
                os.fchmod(out.fileno(), 0o640)
                os.fsync(out.fileno())
                os.replace(out.name, path)
                os.fsync(descriptor)
            finally:
                Path(out.name).unlink(missing_ok=True)
    finally:
        os.close(descriptor)


class Handler(BaseHTTPRequestHandler):
    server_version = "meshcore-mosquitto-reloader/1"

    def _send(self, status: int, body: bytes = b"") -> None:
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def do_GET(self) -> None:
        if self.path == "/healthz":
            try:
                ensure_log_permissions()
                if RELOAD_FIFO:
                    os.close(open_reload_fifo(RELOAD_FIFO))
            except (OSError, RuntimeError):
                self._send(503, b'{"status":"unhealthy"}')
                return
            self._send(200, b'{"status":"ok"}')
        else:
            self._send(404, b'{"error":"not found"}')

    def do_POST(self) -> None:
        supplied = self.headers.get("Authorization", "")
        expected = f"Bearer {TOKEN}"
        enroll = self.path in ("/enroll", "/username-available") and os.environ.get("MQTT_SELF_ENROLLMENT") == "true"
        # Signed owner accounts may check names without ever enabling /enroll.
        site = (os.environ.get("UKMESH_DEVICE_ENV"), os.environ.get("UKMESH_DEVICE_ORIGIN"))
        signed_site = site == ("dev", "https://dev.ukmesh.com") or (
            site == ("production", "https://www.ukmesh.com")
            and os.environ.get("UKMESH_DEVICE_TEMPORARY") == "false"
            and os.environ.get("MQTT_SELF_ENROLLMENT") == "false")
        inventory = (self.path == "/username-available" and signed_site
                     and os.environ.get("UKMESH_DEVICE_INVENTORY") == "true")
        if self.path != "/reload" and not (enroll or inventory):
            self._send(404, b'{"error":"not found"}')
            return
        if not hmac.compare_digest(supplied, expected):
            self._send(403, b'{"error":"forbidden"}')
            return
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length < 0 or length > (512 if enroll or inventory else 16):
            self._send(413, b'{"error":"payload too large"}')
            return
        payload = self.rfile.read(length)
        try:
            with RELOAD_LOCK:
                if enroll or inventory:
                    try:
                        if not inventory:
                            require_scoped_broker()
                        record = json.loads(payload)
                        if self.path == "/username-available":
                            self._send(204 if username_available(record["username"]) else 409)
                            return
                        install_credential(record["username"], record["hash"])
                    except (TypeError, KeyError, ValueError):
                        self._send(409, b'{"error":"credential rejected"}')
                        return
                ensure_config_ownership()
                ensure_log_permissions()
                acknowledged = signal_and_wait_for_reload()
        except (OSError, RuntimeError) as error:
            print(f"[mosquitto-reloader] reload failed: {error}", flush=True)
            self._send(503, b'{"error":"reload failed"}')
            return
        if not acknowledged:
            print("[mosquitto-reloader] reload was not acknowledged by mosquitto", flush=True)
            self._send(504, b'{"error":"reload not acknowledged"}')
            return
        self._send(204)

    def log_message(self, fmt: str, *args: object) -> None:
        print(f"[mosquitto-reloader] {self.address_string()} {fmt % args}", flush=True)


def main() -> None:
    if len(TOKEN) < 32:
        raise RuntimeError("OWNER_ACL_RELOAD_TOKEN must contain at least 32 characters")
    if not 0 < RELOAD_ACK_TIMEOUT_SECONDS < 5:
        raise RuntimeError("MOSQUITTO_RELOAD_ACK_TIMEOUT_SECONDS must be between 0 and 5")
    ensure_log_permissions()
    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()


if __name__ == "__main__":
    main()
