"""Bounded, temporary logs; access is scoped to request token and caller identity."""
import threading
import time

LOCK = threading.Lock()
LOGS = {}
MAX_CHARS = 200000
TTL = 3600


def create(token, owner):
    with LOCK:
        now = time.time()
        for key in list(LOGS):
            if now - LOGS[key]['updated'] > TTL:
                del LOGS[key]
        if token in LOGS:
            raise ValueError('日志请求标识重复，请重新提交')
        if len(LOGS) >= 64:
            finished = [key for key in LOGS if LOGS[key]['done']]
            if not finished:
                raise ValueError('日志容量已满，请稍后重试')
            del LOGS[min(finished, key=lambda key: LOGS[key]['updated'])]
        LOGS[token] = dict(owner=owner, text='', done=False, updated=now, truncated=False)


def append(token, text, done=False):
    with LOCK:
        item = LOGS.get(token)
        if item is None:
            return
        content = item['text'] + text
        item['truncated'] = item['truncated'] or len(content) > MAX_CHARS
        item['text'] = content[-MAX_CHARS:]
        item['done'] = done
        item['updated'] = time.time()


def read(token, owner):
    with LOCK:
        item = LOGS.get(token)
        if item is None or item['owner'] != owner or time.time() - item['updated'] > TTL:
            return None
        return {key: item[key] for key in ('text', 'done', 'truncated')}
