"""Install the reviewed local plugin into one dedicated CODEX_HOME. No credentials are read."""
import argparse
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import time

from bridge import GAPFILL, Store, check_setting, gapfill_fits, private_json, validate
from server import Bus, ENVELOPE, GapfillExhausted


FILES = ('.codex-plugin/plugin.json', '.mcp.json', 'hooks/hooks.json',
         'app_server.py', 'bridge.py', 'server.py', 'hook.py', 'host.py')
OPTIONS = ('thread_file', 'bus_env', 'channel', 'cwd', 'driver_socket', 'socket', 'endpoint_file', 'zbus')


def saved(home):
    """The config of an earlier run. Never fails on bad content: setup must be able to repair it."""
    try:
        cfg = json.loads((Path(home)/'zulip/config.json').read_text())
    except FileNotFoundError:
        return {'enabled': False}
    except ValueError:
        cfg = None
    if not isinstance(cfg, dict):
        print('The saved config is unreadable; its settings are lost.')
        return {'enabled': True}  # --disable did not write this, so the plugin was not turned off.
    cfg['enabled'] = cfg.get('enabled', False) is not False
    at = cfg.get('disabled_at')
    if type(at) not in (int, float) or not math.isfinite(at):
        cfg.pop('disabled_at', None)
    return cfg


def merged(previous, changes):
    """Saved settings with this run's options on top. An empty option goes back to the default."""
    cfg = {}
    for key, value in previous.items():
        if key in ('enabled', 'disabled_at') or key in changes:
            continue
        try:
            check_setting(key, value)
            cfg[key] = value
        except ValueError as exc:
            print('Saved setting '+key+' is not valid and is dropped: '+str(exc))
    if not {'gapfill_count', 'gapfill_max'} & set(changes) and not gapfill_fits(cfg):
        print('Saved gapfill_count exceeds gapfill_max; both are dropped.')
        cfg.pop('gapfill_count', None)
        cfg.pop('gapfill_max', None)
    cfg.update((key, value) for key, value in changes.items() if value != '')
    # A dropped or missing list is not an empty one: it must never open the agent to everyone.
    if not cfg.get('allow_from') and not (cfg.get('allow_from') == [] and cfg.get('allow_anyone')):
        raise ValueError('name who may wake the agent with --allow-from, or pass --allow-anyone')
    missing = [key for key in ('thread_file', 'bus_env', 'channel', 'cwd') if not cfg.get(key)]
    if missing:
        raise ValueError('installation requires '+' '.join('--'+key.replace('_', '-') for key in missing))
    return dict(cfg, enabled=True)


def legacy_dir(thread_file):
    return Path(thread_file).parent/'bus'


def require_drained(thread_file):
    events = legacy_dir(thread_file)/'events'
    for path in events.glob('*.json'):
        event = json.loads(path.read_text())
        if event.get('state') not in ('replied', 'ignored'):
            raise ValueError('legacy bus has unfinished message '+str(event['id'])+'; drain it before enabling the plugin')


def import_legacy(store, thread_file):
    established = store.baseline() is not None
    floor = store.baseline() or 0
    if store.rejected(floor):
        raise ValueError('existing plugin boundary is a rejected id; operator must restore an authenticated baseline')
    legacy = legacy_dir(thread_file)
    if (legacy/'baseline').exists():
        established = True
        legacy_floor = int((legacy/'baseline').read_text().strip())
        if store.rejected(legacy_floor):
            raise ValueError('legacy boundary is a rejected id; operator must restore an authenticated baseline')
        floor = max(floor, legacy_floor)
    with store.connect() as db:
        for path in (legacy_dir(thread_file)/'events').glob('*.json'):
            event = json.loads(path.read_text())
            if event.get('authenticated') is False or store.rejected(event['id']):
                continue
            established = True
            floor = max(floor, event['id'])
            db.execute('INSERT OR IGNORE INTO messages(id,state,at) VALUES (?,?,?)',
                       (event['id'], 'ignored', event.get('received', time.time())))
        if not established:
            return  # First install must still establish a current authenticated inbox boundary.
        db.execute('INSERT OR REPLACE INTO meta VALUES (?,?)', ('baseline', str(floor)))
        for row in list(db.execute("SELECT key,value FROM meta WHERE key LIKE 'scan:%'")):
            db.execute('UPDATE meta SET value=? WHERE key=?', (str(max(floor, int(row['value']))), row['key']))
        db.execute('INSERT OR IGNORE INTO meta VALUES (?,?)', ('scan:dms', str(floor)))


def disable(home, legacy_thread_file=None):
    """Turn the plugin off. Settings and waiting messages stay for the next install.

    With legacy_thread_file, waiting messages move to the bus/events files beside it instead.
    """
    store = Store(home)
    previous = saved(home)
    disabled = dict(previous, enabled=False)
    if previous['enabled']:
        disabled['disabled_at'] = time.time()
    private_json(store.root/'config.json', disabled)
    # A previous daemon may still be shutting down. Never migrate under an active sender.
    with open(store.root/'listener.lock', 'a') as lock:
        deadline = time.monotonic()+5
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise ValueError('plugin listener has not stopped; retry at an idle seam')
                time.sleep(.1)
        store.recover()
        if legacy_thread_file:
            export_legacy(store, legacy_thread_file)
        rows = store.pending()
        waiting = [r['id'] for r in rows if r['state'] == 'pending']
        uncertain = [r['id'] for r in rows if r['state'] == 'uncertain']
        if waiting:
            print('Waiting messages stay saved; those the settings then allow are delivered after the next install: '
                  +json.dumps(waiting))
        if uncertain:
            print('Uncertain messages require manual review; they will not replay: '+json.dumps(uncertain))


def export_legacy(store, thread_file):
    """Hand waiting messages to the older file-based bus. The caller holds the listener lock."""
    if store.rejected(store.baseline() or 0):
        raise ValueError('plugin boundary is a rejected id; operator must restore an authenticated baseline')
    root = legacy_dir(thread_file)
    events = root/'events'
    events.mkdir(mode=0o700, parents=True, exist_ok=True)
    baseline = root/'baseline'
    if not baseline.exists():
        baseline.write_text(str(store.baseline() or 0)+'\n')
        baseline.chmod(0o600)
    with store.connect() as db:
        rows = list(db.execute('SELECT * FROM messages'))
    for row in rows:
        if row['state'] == 'legacy' or (row['state'] == 'ignored' and row['error'] is not None):
            continue
        event = dict(id=row['id'], state='ignored', why='handled by zulip plugin', received=int(row['at']),
                     authenticated=True)
        if row['state'] == 'pending':
            msg = json.loads(row['payload'])
            event.update(state='queued', sender=msg['sender_email'], text=msg['content'])
            if msg['type'] == 'stream':
                event.update(channel=msg['stream'], topic=msg['topic'])
        private_json(events/('%d.json' % row['id']), event)
        if row['state'] == 'pending':
            store.update(row['id'], state='legacy', payload=None)


def message_time(message):
    for key in ('timestamp', 'ts', 'time', 'date_sent', 'sent_at', 'msg_ts'):
        value = message.get(key)
        if type(value) in (int, float) and math.isfinite(value):
            return value/1000 if value > 10_000_000_000 else value
        if isinstance(value, str):
            try:
                stamp = datetime.fromisoformat(value.replace('Z', '+00:00'))
                return stamp.replace(tzinfo=stamp.tzinfo or timezone.utc).timestamp()
            except ValueError:
                pass
    raise ValueError('return boundary requires an authenticated message timestamp')


def reset_return(store, cfg, previous):
    if store.baseline() is None:
        return  # Keep first-install history seeding in the listener.
    bus = Bus(cfg)
    reason = 'plugin disabled'
    if previous.get('enabled', True):
        try:
            bus.recent(store)
            return  # A continuously enabled restart must keep its thread and checkpoints.
        except GapfillExhausted:
            reason = 'scan outside gap-fill window'
    cutoff = time.time()-15*60
    if 'disabled_at' in previous:
        # Zulip times are whole seconds: a message from the second of the disable may have come after it.
        # Keep that whole second above the boundary; the ledger drops what was already taken in.
        cutoff = math.floor(previous['disabled_at'])-1
    boundary = store.baseline()
    maximum = cfg.get('gapfill_max', 5000)
    for _, args in bus.lanes():
        text = bus.run(args+[str(maximum)])
        ids = sorted({int(m.group(1)) for line in text.split('\n')
                      for m in [ENVELOPE.match(line)] if m})
        # IDs are time ordered. Text envelopes are hints, never authority for a cutoff.
        low, high = 0, len(ids)
        while low < high:
            middle = (low+high)//2
            mid = ids[middle]
            if store.rejected(mid):
                raise ValueError('return boundary is a rejected id')
            if message_time(bus.read(mid)) <= cutoff:
                low = middle+1
            else:
                high = middle
        if low == 0 and len(ids) >= maximum:
            raise ValueError('return window exceeds gapfill_max; preserve switch messages before retrying')
        if low:
            boundary = max(boundary, ids[low-1])
    thread = Path(cfg['thread_file'])
    moved = 'none'
    if thread.exists():
        backup = thread.with_name(thread.name+'.pre-return-'+str(time.time_ns()))
        thread.rename(backup)
        moved = backup.name
    with store.connect() as db:
        # The baseline also suppresses old candidates in the listener's initial read window.
        db.execute('UPDATE meta SET value=? WHERE key=?', (str(boundary), 'baseline'))
        db.execute("UPDATE meta SET value=? WHERE key LIKE 'scan:%'", (str(boundary),))
    print('zulip: return reset (%s): baseline and all scan:*=%d; thread moved=%s' %
          (reason, boundary, moved))


def install(home, source, cfg):
    """Check everything first and write the enabled config last: a failed run enables nothing."""
    root = source.parents[1]
    boot = os.environ.get('CODEX_BOOT_DMS_HOOK')
    if boot is None:
        boot = cfg.get('boot_dms_hook')
    if boot is None:
        # The installed bundle is outside the checkout; keep the shared helper's source path.
        boot = str(root/'bin/boot-dms-hook.sh')
    cfg = dict(cfg, enabled=True, boot_dms_hook=boot)
    validate(cfg)
    require_drained(cfg['thread_file'])
    env = dict(os.environ, CODEX_HOME=str(home))

    def cli(*args):
        result = subprocess.run(['codex', 'plugin', *args, '--json'], env=env,
                                text=True, capture_output=True, timeout=60)
        if result.returncode:
            raise RuntimeError('codex plugin '+args[0]+' failed: '+result.stderr[-300:])
        return json.loads(result.stdout)

    cli('marketplace', 'add', str(root))
    manifest = root/'.agents/plugins/marketplace.json'
    marketplace = json.loads(manifest.read_text())['name'] if manifest.exists() else 'fleet-local'
    result = cli('add', 'zulip@'+marketplace)
    installed = Path(result['installedPath'])
    if not installed.resolve().is_relative_to(home.resolve()):
        raise ValueError('Codex returned an installed path outside this home')
    for name in FILES:
        if (installed/name).read_bytes() != (source/name).read_bytes():
            raise ValueError('installed bundle differs from reviewed source: '+name)
    store = Store(home)
    previous = saved(home)
    with open(store.root/'listener.lock', 'a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError('plugin listener is active; enable only at an idle seam') from None
        # Codex 0.164 expands PLUGIN_ROOT in hooks, but leaves it literal in MCP argv.
        # Native CLI installedPath is authoritative; a private pointer bootstraps stdio without guesses.
        private_json(store.root/'package.json', {'root': str(installed.resolve())})
        trust_hooks(home, root, installed, cfg, env)
        with store.connect() as db:
            established = db.execute("SELECT 1 FROM meta WHERE key LIKE 'scan:%' LIMIT 1").fetchone()
        import_legacy(store, cfg['thread_file'])
        if established:
            reset_return(store, cfg, previous)
        # The dispatcher checks again before each send. Doing it here too tells the operator now.
        store.recheck(cfg)
        held = store.filtered()
        if held:
            print('Saved messages these settings do not allow are held back, not delivered: '+json.dumps(held))
        private_json(store.root/'config.json', cfg)
    return installed


def trust_hooks(home, root, installed, cfg, env):
    driver = os.environ.get('CODEX_DRIVER', str(root/'bin/codex-driver'))
    if not driver:
        print('CODEX_DRIVER is empty: hooks are not trusted. Review and trust them in Codex with /hooks.')
        return
    try:
        subprocess.run([driver, 'trust-hooks', '--codex-home', str(home),
                        '--cwd', cfg['cwd'], '--hooks-file', str(installed/'hooks/hooks.json'),
                        '--sha256', hashlib.sha256((installed/'hooks/hooks.json').read_bytes()).hexdigest()],
                       env=env, check=True, timeout=60)
    except FileNotFoundError:
        raise ValueError('no driver at '+driver+'; set CODEX_DRIVER="" to install without one') from None


def main():
    p = argparse.ArgumentParser(description=__doc__, epilog='A re-run keeps every saved setting that '
                                'no option names. An empty value sets an optional one back to its default.')
    p.add_argument('--home', required=True)
    for name in OPTIONS:
        p.add_argument('--'+name.replace('_', '-'))
    for name, (default, highest) in GAPFILL.items():
        p.add_argument('--'+name.replace('_', '-'), type=int, help='1 to %d, default %d' % (highest, default))
    p.add_argument('--resolve', type=int)
    p.add_argument('--outcome', choices=('delivered', 'dropped', 'requeue'))
    p.add_argument('--reason')
    p.add_argument('--disable', action='store_true', help='turn off; settings and waiting messages are kept')
    p.add_argument('--legacy-export', action='store_true',
                   help='with --disable: move waiting messages to bus/events beside --thread-file, for a driver that reads them')
    p.add_argument('--allow-from', help='comma-separated addresses that may wake the agent')
    p.add_argument('--allow-anyone', action='store_true', help='let everyone who can message the bot wake the agent')
    p.add_argument('--follow', action=argparse.BooleanOptionalAction, help='also deliver posts from --channel')
    p.add_argument('--notice', help='replaces the untrusted-data warning put above each delivered message')
    a = p.parse_args()
    if a.resolve is not None:
        if not (a.outcome and a.reason):
            p.error('--resolve requires --outcome and --reason after reviewing actual history')
        Store(Path(a.home)).resolve(a.resolve, a.outcome, a.reason)
        print('resolved message '+str(a.resolve)+' as '+a.outcome)
        return
    if a.legacy_export and not (a.disable and a.thread_file):
        p.error('--legacy-export requires --disable and --thread-file')
    if a.disable:
        disable(Path(a.home), a.thread_file if a.legacy_export else None)
        return
    changes = {key: getattr(a, key) for key in (*OPTIONS, *GAPFILL, 'follow', 'notice')
               if getattr(a, key) is not None}
    allow_from = [s.strip() for s in (a.allow_from or '').split(',') if s.strip()]
    if a.allow_anyone and allow_from:
        p.error('use --allow-from or --allow-anyone, not both')
    if a.allow_anyone or a.allow_from is not None:
        changes.update(allow_from=allow_from, allow_anyone=a.allow_anyone)
    try:
        cfg = merged(saved(a.home), changes)
    except ValueError as exc:
        p.error(str(exc))
    print('installed '+str(install(Path(a.home), Path(__file__).resolve().parent, cfg)))


if __name__ == '__main__':
    os.umask(0o077)
    main()
