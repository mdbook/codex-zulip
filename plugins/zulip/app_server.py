"""Synchronous client to the owning Codex 0.164 managed daemon."""
import itertools
import json
import os
import socket
from pathlib import Path


class RpcError(Exception):
    def __init__(self, error):
        self.code = error.get('code')
        super().__init__(error.get('message', 'JSON-RPC error'))


class UncertainDelivery(Exception):
    """A request may have reached the daemon. Reconcile history before any retry."""


class Client:
    def __init__(self, home, endpoint=None, endpoint_file=None):
        import websocket
        if endpoint_file:
            from host import read_endpoint
            endpoint = read_endpoint(endpoint_file)
        path = Path(endpoint or Path(home) / 'app-server-control/app-server-control.sock')
        # Linux's sun_path limit also applies to an otherwise valid long CODEX_HOME.
        sock = socket.socket(socket.AF_UNIX)
        directory = os.open(str(path.parent), os.O_RDONLY | os.O_DIRECTORY)
        try:
            sock.settimeout(10)
            sock.connect('/proc/self/fd/%d/%s' % (directory, path.name))
            self.ws = websocket.create_connection('ws://localhost/', socket=sock, timeout=15,
                                                  suppress_origin=True, redirect_limit=0)
        except Exception:
            sock.close()
            raise
        finally:
            os.close(directory)
        self.ids = itertools.count(1)
        self.events = []
        self.call('initialize', {'clientInfo': {'name': 'zulip', 'version': '0.1.0'},
                                'capabilities': {'experimentalApi': True}})
        self.ws.send(json.dumps({'method': 'initialized'}))

    def call(self, method, params):
        ident = next(self.ids)
        try:
            self.ws.send(json.dumps({'id': ident, 'method': method, 'params': params}))
            for _ in range(10000):
                msg = json.loads(self.ws.recv())
                if msg.get('id') == ident and 'method' not in msg:
                    if 'error' in msg:
                        raise RpcError(msg['error'])
                    return msg.get('result', {})
                # We never answer permission or other server requests on behalf of the UI.
                if 'method' in msg and 'id' not in msg:
                    self.events.append(msg['method'])
                    self.events = self.events[-100:]
            raise RuntimeError('notification limit exceeded')
        except RpcError:
            raise
        except Exception as exc:
            self.close()
            raise UncertainDelivery(type(exc).__name__) from exc

    def close(self):
        self.ws.close()

    def latest(self, thread):
        turns = self.call('thread/turns/list', {'threadId': thread, 'limit': 1})['data']
        return turns[0] if turns else {}

    def seen(self, thread, marker, client_id):
        # Reconcile only against actual user messages, never quoted tool/assistant output.
        cursor = None
        for _ in range(20):
            result = self.call('thread/items/list', {'threadId': thread, 'limit': 100,
                                                    'sortDirection': 'desc', 'cursor': cursor})
            for entry in result['data']:
                item = entry['item']
                if item.get('type') == 'userMessage' and item.get('clientId') == client_id:
                    text = '\n'.join(c.get('text', '') for c in item.get('content', [])
                                     if c.get('type') == 'text')
                    if text.startswith(marker+'\n'):
                        return True
            cursor = result.get('nextCursor')
            if not cursor:
                break
        return False
