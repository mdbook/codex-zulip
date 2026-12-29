"""Own a locked private Unix app-server and its remote TUI. Never starts a shared daemon."""
import argparse
import ctypes
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import stat
import subprocess
import time


def parent_death_signal(parent_pid):
    # Linux-specific transport. Configure both children before exec and cover
    # the race where the host died between fork and prctl.
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(1, signal.SIGTERM, 0, 0, 0) != 0:  # PR_SET_PDEATHSIG
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))
    if os.getppid() != parent_pid:
        os.kill(os.getpid(), signal.SIGTERM)


def private_directory(path, create=False):
    if create:
        path.mkdir(mode=0o700, exist_ok=True)
    info = path.lstat()
    if not path.is_absolute() or not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o700:
        raise ValueError('private state directory must be absolute, owned, non-symlink and mode 0700')
    return path


def socket_path(home):
    suffix = hashlib.sha256(str(Path(home).resolve()).encode()).hexdigest()[:16]
    runtime = os.environ.get('XDG_RUNTIME_DIR')
    root = private_directory(Path(runtime)) if runtime else Path('/tmp')
    return root/('codex-zulip-%d-%s' % (os.getuid(), suffix))/'app.sock'


def validate_target(path):
    if not path.is_absolute() or os.path.normpath(str(path)) != str(path) or '..' in path.parts:
        raise ValueError('canonical socket path must be absolute and normalized')
    parent = path.parent.lstat()
    info = path.lstat()
    if stat.S_ISLNK(parent.st_mode) or parent.st_uid != os.getuid() or stat.S_IMODE(parent.st_mode) != 0o700:
        raise ValueError('canonical socket parent must be owned, non-symlink and mode 0700')
    if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o600:
        raise ValueError('canonical target must be an owned socket mode 0600')
    return path


def read_endpoint(path):
    path = Path(path)
    info = path.lstat()
    parent = path.parent.lstat()
    if not stat.S_ISDIR(parent.st_mode) or parent.st_uid != os.getuid() or stat.S_IMODE(parent.st_mode) != 0o700:
        raise ValueError('endpoint receipt directory must be owned and private')
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o600:
        raise ValueError('endpoint receipt must be an owned private regular file')
    value = json.loads(path.read_text())
    return validate_target(Path(value['socket']))


def prepare(path):
    parent = path.parent.lstat()
    if stat.S_ISLNK(parent.st_mode) or parent.st_uid != os.getuid() or stat.S_IMODE(parent.st_mode) != 0o700:
        raise ValueError('private server directory must be owned by this uid and mode 0700')
    if path.exists() or path.is_symlink():
        raise ValueError('refusing pre-existing server alias or socket')


def remove_same(path, snapshot):
    try:
        info = path.lstat()
    except FileNotFoundError:
        return
    if info.st_uid == os.getuid() and (info.st_dev, info.st_ino) == snapshot:
        path.unlink()


def process_start(pid):
    """Kernel start time of a process in clock ticks since boot, or None when it cannot be read."""
    try:
        text = Path('/proc/%d/stat' % pid).read_text(errors='replace')
    except OSError:
        return None
    # The command name is in parentheses and may itself contain spaces or ')'.
    return int(text.rpartition(')')[2].split()[19])  # field 22 of proc(5) stat


def host_alive(value):
    """Whether the process that wrote this receipt still runs. Process numbers get reused."""
    try:
        os.kill(value['pid'], 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return False  # Another user's process: the receipt is ours, so its host is gone.
    started = value.get('started')
    # An older receipt has no start time: assume it is the host rather than remove a live one's files.
    return started is None or process_start(value['pid']) == started


def cleanup_stale(path):
    receipt = path.parent/'endpoint.json'
    if not receipt.exists():
        return
    info = receipt.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o600:
        raise ValueError('stale receipt is not private and owned')
    value = json.loads(receipt.read_text())
    if host_alive(value):
        raise ValueError('private host is still alive')
    target = Path(value['socket'])
    if target.exists() or target.is_symlink():
        validate_target(target)
        with socket.socket(socket.AF_UNIX) as probe:
            probe.settimeout(1)
            try:
                probe.connect(str(target))
            except ConnectionRefusedError:
                pass
            else:
                raise ValueError('stale endpoint is still listening')
    for name, snapshot in value['snapshots'].items():
        owned = Path(name)
        if owned not in (path, target):
            raise ValueError('unexpected stale cleanup path')
        remove_same(owned, tuple(snapshot))
    receipt.unlink()


def run(path, wrapper, config_check, tui, env=None):
    # Private for the host's own files; both Codex children get the caller's mask back, because
    # the files the agent creates in the user's project inherit it.
    caller_umask = os.umask(0o077)
    private_directory(path.parent, create=True)
    cleanup_stale(path)
    prepare(path)
    server = ui = None
    parent_pid = os.getpid()
    target = None
    snapshots = {}
    receipt = path.parent/'endpoint.json'
    # Codex creates an alias even for short bind paths; validate the new target before use.
    endpoint = 'unix://'+str(path)
    logfd = os.open(str(path.parent/'zulip-server.log'), os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW, 0o600)
    with os.fdopen(logfd, 'a') as log:
        try:
            subprocess.run([config_check], check=True, env=env, timeout=25)
            server = subprocess.Popen([wrapper, 'app-server', '--listen', endpoint], env=env,
                                      stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True, umask=caller_umask,
                                      preexec_fn=lambda: parent_death_signal(parent_pid))
            deadline = time.monotonic()+30
            while not path.exists():
                if server.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError('private app-server did not become ready')
                time.sleep(.05)
            info = path.lstat()
            if info.st_uid != os.getuid():
                raise ValueError('new socket alias must be owned by this uid')
            snapshots[path] = (info.st_dev, info.st_ino)
            if stat.S_ISLNK(info.st_mode):
                link = os.readlink(path)  # Exactly one read of this new child-created link.
                if os.path.normpath(link) != link:
                    raise ValueError('new socket alias target must be normalized')
                target = Path(link)
                if not target.is_absolute():
                    raise ValueError('socket target must be absolute')
                validate_target(target)
            else:
                path.chmod(0o600)
                target = validate_target(path)
            info = target.lstat()
            snapshots[target] = (info.st_dev, info.st_ino)
            endpoint = 'unix://'+str(target)  # Every later connection uses the validated canonical path.
            from bridge import private_json
            private_json(receipt, dict(socket=str(target), pid=os.getpid(), started=process_start(os.getpid()),
                                       snapshots={str(p):v for p,v in snapshots.items()}))
            subprocess.run([config_check], check=True, env=env, timeout=25)
            ui = subprocess.Popen([wrapper, '--remote', endpoint]+tui, env=env, umask=caller_umask,
                                  preexec_fn=lambda: parent_death_signal(parent_pid))
            while server.poll() is None and ui.poll() is None:
                time.sleep(.1)
            return ui.returncode if ui.returncode is not None else 1
        finally:
            if ui is not None and ui.poll() is None:
                ui.terminate()
                try:
                    ui.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    ui.kill()
                    ui.wait()
            if server is not None:
                try:
                    os.killpg(server.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    server.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    os.killpg(server.pid, signal.SIGKILL)
                    server.wait()
            for owned, snapshot in snapshots.items():
                remove_same(owned, snapshot)
            if receipt.exists():
                value = json.loads(receipt.read_text())
                if value.get('pid') == os.getpid():
                    receipt.unlink()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--socket-path', help='print the short private socket path for this CODEX_HOME')
    p.add_argument('--socket')
    p.add_argument('--wrapper')
    p.add_argument('--config-check')
    p.add_argument('tui', nargs=argparse.REMAINDER)
    a = p.parse_args()
    if a.socket_path:
        print(socket_path(a.socket_path))
        return
    if not (a.socket and a.wrapper and a.config_check):
        p.error('--socket --wrapper --config-check are required to start the private server')
    def stop(signum, frame):
        raise SystemExit(128+signum)
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGHUP, stop)
    raise SystemExit(run(Path(a.socket), a.wrapper, a.config_check, a.tui[1:] if a.tui[:1] == ['--'] else a.tui))


if __name__ == '__main__':
    main()
