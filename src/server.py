import http.server
import socketserver
import json
import threading
import subprocess
import os
import tempfile
import time
import logging
import uuid
import re
import shlex
from urllib.parse import urlparse, parse_qs
import query_logs

from pyspark.sql import SparkSession
from sql_script import validate_script, execute_script
import config as CFG

PORT = CFG.PORT
MAX_ROWS = CFG.MAX_ROWS
BASE = CFG.ROOT
LOCK = threading.Lock()
_spark = None
SID = None


QUEUE = threading.Condition()
TASKS = []
MAX_QUEUED = CFG.MAX_QUEUED

# 任务列表悬停提示里展示的 SQL 上限（字符），防止超长 SQL 拖慢 /api/status 轮询
SQL_TIP_MAX = 4000

_DB_RE = re.compile(r'^[A-Za-z_][A-Za-z0-9_]*$')
# 在线新增授权码时的格式约束（与文件格式兼容：不含冒号、空白、逗号）
_CODE_RE = re.compile(r'^[A-Za-z0-9_.\-]{4,64}$')
# 授权码文件读改写互斥，避免两个管理员同时操作互相覆盖
ACCESS_FILE_LOCK = threading.Lock()

ACCESS_LOG_FILE = os.path.join(BASE, 'access.log')


def _init_access_logger():
    lg = logging.getLogger('access')
    if lg.handlers:
        return lg
    lg.setLevel(logging.INFO)
    fmt = logging.Formatter('%(asctime)s | %(message)s', '%Y-%m-%d %H:%M:%S')
    try:
        fh = logging.FileHandler(ACCESS_LOG_FILE, encoding='utf-8')
        fh.setFormatter(fmt)
        lg.addHandler(fh)
    except Exception:
        pass
    sh = logging.StreamHandler()
    sh.setFormatter(fmt)
    lg.addHandler(sh)
    return lg


access_logger = _init_access_logger()


def sql_preview(sql, limit=400):
    text = ' '.join(str(sql or '').split())
    return text if len(text) <= limit else text[:limit] + '...'


# ---------------- 会话（服务端 Cookie，避免依赖浏览器本地存储） ----------------
SESSION_COOKIE = 'spark_session'
SESSION_TTL_SEC = 30 * 86400
SESSIONS = {}
SESSIONS_LOCK = threading.Lock()


def session_create(user, code=''):
    token = uuid.uuid4().hex
    with SESSIONS_LOCK:
        SESSIONS[token] = {'user': user, 'code': code, 'ts': time.time()}
    return token


def _session_item(token):
    if not token:
        return None
    with SESSIONS_LOCK:
        item = SESSIONS.get(token)
        if not item:
            return None
        if time.time() - item['ts'] > SESSION_TTL_SEC:
            SESSIONS.pop(token, None)
            return None
        return item


def session_user(token):
    item = _session_item(token)
    return item['user'] if item else None


def session_code(token):
    """会话建立时使用的授权码（用于判断管理员、删除授权码后失效）。"""
    item = _session_item(token)
    return (item.get('code') or '') if item else ''


def session_drop(token):
    if token:
        with SESSIONS_LOCK:
            SESSIONS.pop(token, None)


def session_drop_by_code(code):
    """删除使用该授权码建立的所有会话，使授权码删除立即生效。"""
    if not code:
        return
    with SESSIONS_LOCK:
        for token in [t for t, item in SESSIONS.items() if item.get('code') == code]:
            SESSIONS.pop(token, None)


def parse_cookies(header):
    out = {}
    for part in (header or '').split(';'):
        if '=' in part:
            k, v = part.split('=', 1)
            out[k.strip()] = v.strip()
    return out

def state_start(sql, mode, client_ip, user=''):
    import uuid
    with QUEUE:
        if any(t['client_ip'] == client_ip for t in TASKS):
            raise ValueError('当前 IP 已有运行或排队中的任务，请等待完成后再提交')
        if sum(t['status'] == 'queued' for t in TASKS) >= MAX_QUEUED:
            raise ValueError('等待队列已满（%d 个），请稍后重试' % MAX_QUEUED)
        task = dict(id=uuid.uuid4().hex[:10], user=(user or ''), sql=sql, client_ip=client_ip,
                    mode=mode, status='queued',
                    submitted_ms=int(time.time()*1000), started_ms=0)
        TASKS.append(task)
        QUEUE.notify_all()
        while TASKS[0] is not task:
            QUEUE.wait()
        task['status'] = 'running'
        task['started_ms'] = int(time.time()*1000)
        return task

def state_end(task):
    with QUEUE:
        TASKS.remove(task)
        QUEUE.notify_all()

def queue_status(client_ip=None):
    with QUEUE:
        tasks = [dict(t) for t in TASKS]
    client_busy = any(t['client_ip'] == client_ip for t in tasks)
    for t in tasks:
        mine = (t.get('client_ip') == client_ip)
        t.pop('client_ip', None)
        t['mine'] = bool(mine)
        if not mine:
            # 别人的任务不返回 SQL：悬停提示只有任务 ID
            t.pop('sql', None)
            continue
        # 自己的任务：SQL 用于悬停提示，超长时截断，避免每 1.2 秒轮询传输过大
        sql = t.get('sql') or ''
        if len(sql) > SQL_TIP_MAX:
            t['sql'] = sql[:SQL_TIP_MAX] + '\n…（已截断，共 %d 字符）' % len(sql)
    now = int(time.time()*1000)
    position = 0
    for task in tasks:
        if task['status'] == 'queued':
            position += 1
        task['position'] = position if task['status'] == 'queued' else 0
        task['elapsed_ms'] = now - (task['started_ms'] or task['submitted_ms'])
    active = sum(t['status'] == 'running' for t in tasks)
    return dict(client_busy=client_busy, running=bool(active), count=len(tasks), running_count=active,
                queued_count=len(tasks)-active, max_running=1, max_queued=MAX_QUEUED, tasks=tasks)

def get_spark():
    global _spark
    if _spark is None:
        builder = SparkSession.builder.appName(CFG.APP_NAME)
        if CFG.METASTORE_URIS:
            builder = builder.config('spark.hadoop.hive.metastore.uris', CFG.METASTORE_URIS)
            builder = builder.enableHiveSupport()
        _spark = builder.getOrCreate()
    return _spark


_CATALOG_CACHE = {'ts': 0, 'data': None}
_CATALOG_LOCK = threading.Lock()


def build_catalog():
    """仅扫描表名用于补全，不读取字段或备注。"""
    data = {'databases': [], 'tables': {}, 'errors': [],
            'built_at': time.strftime('%Y-%m-%d %H:%M:%S')}
    skip = set(s.strip() for s in CFG.CATALOG_SKIP_DBS.split(',') if s.strip())
    only = set(s.strip() for s in CFG.CATALOG_DBS.split(',') if s.strip())
    try:
        spark = get_spark()
        dbs = [row[0] for row in spark.sql('SHOW DATABASES').collect()]
    except Exception as e:
        data['errors'].append('SHOW DATABASES: %s' % e)
        dbs = []
    for db in dbs:
        if db in skip or (only and db not in only):
            continue
        data['databases'].append(db)
        names = []
        try:
            tables = spark.catalog.listTables(db)
        except Exception as e:
            data['errors'].append('%s: %s' % (db, e))
            tables = []
        names = [t.name for t in tables]
        if db not in data['tables']:
            data['tables'][db] = names
    with _CATALOG_LOCK:
        _CATALOG_CACHE['ts'] = time.time()
        _CATALOG_CACHE['data'] = data
    return data


def get_catalog():
    """读补全缓存；缓存过期或尚未初始化时现场构建一次。

    只注册「带库名」的 key，强制补全走全限定名，避免同名表歧义：
      - "库.表"  -> [字段...]   （输入 eafs.ads_cust_limit_result. 提示字段）
      - "库"     -> [表名...]   （输入 eafs. 提示该库表名，插入后即为 库.表）
    裸表名不再注册，所以单写 ads_cust_limit_result. 不会提示字段。
    """
    now = time.time()
    with _CATALOG_LOCK:
        cached = _CATALOG_CACHE['data']
        if cached is not None and now - _CATALOG_CACHE['ts'] < CFG.CATALOG_TTL_SEC:
            return cached
    return build_catalog()


def strip_sql_comments(sql):
    import re
    sql = re.sub(r'/\*.*?\*/', ' ', sql, flags=re.S)
    sql = re.sub(r'--[^\n]*', ' ', sql)
    return sql.strip()


def run_local(sql, db=None):
    """常驻 SparkContext 内执行（排队）"""
    with LOCK:
        spark = get_spark()
        if db:
            spark.sql('USE `%s`' % db)
        return execute_script(spark, sql, MAX_ROWS)


def run_yarn(sql, db=None, log_token=None):
    """大计算：起独立 spark-submit，不占常驻会话"""
    metastore_uris = CFG.METASTORE_URIS
    if not metastore_uris:
        metastore_uris = (get_spark().sparkContext._jsc.hadoopConfiguration()
                          .get('hive.metastore.uris') or '').strip()
    if not metastore_uris:
        raise ValueError('未找到远程 Metastore 地址，请在 config.py 配置 METASTORE_URIS 后重启服务')
    if db:
        sql = 'USE `%s`;\n%s' % (db, sql)
    sql_dir = os.path.join(BASE, 'sql')
    os.makedirs(sql_dir, exist_ok=True)
    fd, path = tempfile.mkstemp(prefix=time.strftime('query_%Y%m%d_%H%M%S_'),
                                suffix='.sql', dir=sql_dir, text=True)
    with os.fdopen(fd, 'w', encoding='utf-8') as f:
        f.write(sql)
    env = dict(os.environ, HADOOP_USER_NAME=CFG.HADOOP_USER)
    try:
        cmd = [CFG.SPARK_SUBMIT, '--master', CFG.MASTER_YARN,
               '--deploy-mode', CFG.DEPLOY_MODE_YARN,
               '--conf', 'spark.sql.catalogImplementation=hive',
               '--conf', 'spark.hadoop.hive.metastore.uris=' + metastore_uris,
               '--driver-memory', CFG.DRIVER_MEMORY_YARN]
        if CFG.EXECUTOR_MEMORY_YARN:
            cmd += ['--executor-memory', CFG.EXECUTOR_MEMORY_YARN]
        if CFG.EXECUTOR_CORES_YARN:
            cmd += ['--executor-cores', CFG.EXECUTOR_CORES_YARN]
        if CFG.NUM_EXECUTORS_YARN:
            cmd += ['--num-executors', CFG.NUM_EXECUTORS_YARN]
        cmd += [os.path.join(BASE, 'src', 'run_query.py'), path, str(MAX_ROWS)]
        query_logs.append(log_token, '正在启动 spark-submit（YARN / client）…\n')
        query_logs.append(log_token, '执行命令：\n' + ' '.join(shlex.quote(str(arg)) for arg in cmd) + '\n\n')
        env['PYTHONUNBUFFERED'] = '1'
        p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                             universal_newlines=True, errors='replace', env=env)
        result = []
        error_tail = ['']

        def drain(stream, is_stdout):
            try:
                for line in stream:
                    if is_stdout:
                        try:
                            value = json.loads(line)
                            if isinstance(value, dict) and ('rows' in value or 'error' in value):
                                result[:] = [value]
                                continue  # 查询结果单独返回，不写入日志面板。
                        except (ValueError, TypeError):
                            pass
                    query_logs.append(log_token, line)
                    if not is_stdout:
                        error_tail[0] = (error_tail[0] + line)[-CFG.ERROR_TAIL_CHARS:]
            finally:
                stream.close()

        readers = [threading.Thread(target=drain, args=(p.stdout, True)),
                   threading.Thread(target=drain, args=(p.stderr, False))]
        for reader in readers:
            reader.daemon = True
            reader.start()
        try:
            p.wait(timeout=CFG.YARN_TIMEOUT_SEC)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()
            query_logs.append(log_token, '\n提交进程已超时终止；YARN 应用状态需另行确认。\n')
            return {"error": "查询超时（%d 秒）" % CFG.YARN_TIMEOUT_SEC}
        finally:
            for reader in readers:
                reader.join(timeout=5)
        query_logs.append(log_token, '\nspark-submit 已退出，退出码：%d\n' % p.returncode)
        if result:
            if p.returncode and not result[0].get('error'):
                return {'error': error_tail[0] or 'spark-submit 非正常退出'}
            return result[0]
        return {"error": error_tail[0] or '执行失败：未收到查询结果'}
    finally:
        query_logs.append(log_token, '\nSQL 文件已保留：%s\n' % path)


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def _cookies(self):
        return parse_cookies(self.headers.get('Cookie'))

    def _access_code(self):
        return (self.headers.get('X-Access-Code') or '').strip()

    def _cookie_code(self):
        return (self._cookies().get('spark_sql_access_code') or '').strip()

    def _session_token(self):
        return (self._cookies().get(SESSION_COOKIE) or '').strip()

    def _user(self):
        """当前身份：header 授权码 / cookie 授权码 / 会话 token 对应的用户名。"""
        if not CFG.ACCESS_CODES:
            return ''
        code = self._access_code() or self._cookie_code()
        if code and code in CFG.ACCESS_CODE_MAP:
            return (CFG.ACCESS_CODE_MAP.get(code) or '').strip()
        return self._session_user() or ''

    def _session_user(self):
        return session_user(self._session_token())

    def _session_code(self):
        return session_code(self._session_token())

    def _is_admin(self):
        """管理员 = access_codes.txt 第一条有效授权码；环境变量来源不支持在线管理。"""
        admin = CFG.admin_code()
        if not admin or CFG.ACCESS_CODES_FROM_ENV:
            return False
        code = self._access_code() or self._cookie_code() or self._session_code()
        return code == admin

    def _check_auth(self):
        """校验访问凭证：header 授权码、cookie 授权码或服务端会话；未配置时放行。"""
        codes = CFG.ACCESS_CODES
        if not codes:
            return True
        got = self._access_code()
        if got and got in codes:
            return True
        ck = self._cookie_code()
        if ck and ck in codes:
            return True
        if self._session_user() is not None:
            return True
        access_logger.warning('%s | code=%s | AUTH_FAIL | %s %s',
                              self.client_address[0], got or ck or '<空>',
                              self.command, self.path)
        data = json.dumps({'error': '需要访问授权码', 'auth_required': True},
                          ensure_ascii=False).encode('utf-8')
        self.send_response(401)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('WWW-Authenticate', 'AccessCode realm="sql-console"')
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)
        return False

    def _handle_login(self):
        """校验授权码并签发会话 Cookie（HttpOnly，浏览器自动保存）。"""
        client_ip = self.client_address[0]
        try:
            length = int(self.headers.get('Content-Length') or 0)
            payload = json.loads(self.rfile.read(length).decode('utf-8') or '{}')
        except Exception:
            payload = {}
        code = (payload.get('code') or '').strip()
        codes = CFG.ACCESS_CODES
        if not codes:
            self._send(200, json.dumps({'ok': True, 'auth_enabled': False, 'user': ''},
                                       ensure_ascii=False), 'application/json; charset=utf-8')
            return
        if code not in codes:
            access_logger.warning('%s | code=%s | LOGIN_FAIL', client_ip, code or '<空>')
            self._send(401, json.dumps({'ok': False, 'error': '授权码无效'},
                                       ensure_ascii=False), 'application/json; charset=utf-8')
            return
        user = (CFG.ACCESS_CODE_MAP.get(code) or '').strip()
        token = session_create(user, code)
        body = json.dumps({'ok': True, 'auth_enabled': True, 'user': user},
                          ensure_ascii=False).encode('utf-8')
        self.send_response(200)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Set-Cookie',
                         '%s=%s; Path=/; Max-Age=%d; HttpOnly; SameSite=Lax'
                         % (SESSION_COOKIE, token, SESSION_TTL_SEC))
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)
        access_logger.info('%s | user=%s | LOGIN_OK', client_ip, user or '-')

    def _handle_logout(self):
        token = self._session_token()
        session_drop(token)
        body = json.dumps({'ok': True}, ensure_ascii=False).encode('utf-8')
        self.send_response(200)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Set-Cookie',
                         '%s=; Path=/; Max-Age=0; HttpOnly; SameSite=Lax' % SESSION_COOKIE)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    # ---------------- 授权码管理（仅管理员） ----------------
    def _read_json(self):
        try:
            length = int(self.headers.get('Content-Length') or 0)
            return json.loads(self.rfile.read(length).decode('utf-8') or '{}')
        except Exception:
            return {}

    def _admin_error(self, msg):
        self._send(200, json.dumps({'ok': False, 'error': msg}, ensure_ascii=False),
                   'application/json; charset=utf-8')

    def _admin_ready(self):
        """管理员校验 + 来源校验；返回 True 表示可以继续。"""
        if not self._is_admin():
            self._send(403, json.dumps({'error': '仅管理员可管理授权码'}, ensure_ascii=False),
                       'application/json; charset=utf-8')
            return False
        if CFG.ACCESS_CODES_FROM_ENV:
            self._send(400, json.dumps(
                {'error': '授权码来自环境变量 SPARK_WEB_ACCESS_CODES，无法在线管理'},
                ensure_ascii=False), 'application/json; charset=utf-8')
            return False
        return True

    def _handle_admin_codes_get(self):
        if not self._admin_ready():
            return
        codes = [{'code': c,
                  'user': (CFG.ACCESS_CODE_MAP.get(c) or ''),
                  'admin': (i == 0)}
                 for i, c in enumerate(CFG.ACCESS_CODES)]
        self._send(200, json.dumps({'ok': True, 'codes': codes}, ensure_ascii=False),
                   'application/json; charset=utf-8')

    def _handle_admin_codes_post(self):
        if not self._admin_ready():
            return
        payload = self._read_json()
        action = (payload.get('action') or '').strip().lower()
        code = (payload.get('code') or '').strip()
        user = (payload.get('user') or '').strip()

        if action == 'add':
            if not code:
                # 留空则自动生成，避免管理员自己想一个弱口令
                code = uuid.uuid4().hex[:12]
            if not _CODE_RE.match(code):
                self._admin_error('授权码只能包含字母、数字、下划线、点、短横线，长度 4~64')
                return
            if ':' in user:
                self._admin_error('用户名不能包含冒号')
                return
            if len(user) > 32:
                self._admin_error('用户名最多 32 个字符')
                return
            pairs = [(c, CFG.ACCESS_CODE_MAP.get(c) or '') for c in CFG.ACCESS_CODES]
            if any(c == code for c, _ in pairs):
                self._admin_error('授权码已存在')
                return
            pairs.append((code, user))
        elif action == 'delete':
            if not code:
                self._admin_error('缺少授权码')
                return
            if code == CFG.admin_code():
                self._admin_error('不能删除管理员授权码')
                return
            pairs = [(c, CFG.ACCESS_CODE_MAP.get(c) or '') for c in CFG.ACCESS_CODES]
            if code not in [c for c, _ in pairs]:
                self._admin_error('授权码不存在')
                return
            pairs = [p for p in pairs if p[0] != code]
        else:
            self._admin_error('未知操作：%s' % (action or '空'))
            return

        try:
            with ACCESS_FILE_LOCK:
                CFG.save_access_codes(pairs)
                CFG.reload_access_codes()
        except Exception as e:
            access_logger.error('%s | ADMIN | %s code=%s 写文件失败: %s',
                                self.client_address[0], action, code, e)
            self._admin_error('写入 access_codes.txt 失败：%s' % e)
            return

        if action == 'delete':
            # 删除后让用该码建立的会话立即失效
            session_drop_by_code(code)
        access_logger.info('%s | user=%s | ADMIN | %s code=%s | 现有 %d 个',
                           self.client_address[0], self._user() or '-', action, code,
                           len(CFG.ACCESS_CODES))
        self._send(200, json.dumps({'ok': True, 'code': code, 'user': user},
                                   ensure_ascii=False),
                   'application/json; charset=utf-8')

    def _send(self, code, body, ctype):
        data = body.encode('utf-8')
        self.send_response(code)
        self.send_header('Content-Type', ctype)
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path.startswith('/api/') and not self._check_auth():
            return
        if self.path.startswith('/api/whoami'):
            self._send(200, json.dumps({'auth_enabled': bool(CFG.ACCESS_CODES),
                                        'user': self._user(),
                                        'is_admin': self._is_admin()}, ensure_ascii=False),
                       'application/json; charset=utf-8')
            return
        if self.path.startswith('/api/admin/codes'):
            self._handle_admin_codes_get()
            return
        if self.path.startswith('/api/status'):
            body = queue_status(self.client_address[0])
            self._send(200, json.dumps(body, ensure_ascii=False), 'application/json; charset=utf-8')
            return
        if self.path.startswith('/api/logs?'):
            token = parse_qs(urlparse(self.path).query).get('token', [''])[0]
            body = query_logs.read(token, (self.client_address[0], self._user()))
            self._send(200 if body is not None else 404,
                       json.dumps(body or {'error': '日志尚未创建或已过期'}, ensure_ascii=False),
                       'application/json; charset=utf-8')
            return
        if self.path == '/api/databases':
            try:
                databases = [row[0] for row in get_spark().sql('SHOW DATABASES').collect()]
                self._send(200, json.dumps({'databases': databases}, ensure_ascii=False),
                           'application/json; charset=utf-8')
            except Exception as e:
                self._send(500, json.dumps({'error': str(e)}, ensure_ascii=False),
                           'application/json; charset=utf-8')
            return
        if self.path.startswith('/api/catalog'):
            self._send(200, json.dumps(get_catalog(), ensure_ascii=False), 'application/json; charset=utf-8')
            return
        if self.path.startswith('/static/'):
            rel = self.path[len('/static/'):].split('?', 1)[0]
            rel = os.path.normpath(rel).replace('\\', '/')
            if rel.startswith('..') or os.path.isabs(rel):
                self._send(404, 'not found', 'text/plain; charset=utf-8')
                return
            path = os.path.join(BASE, 'web', 'static', rel)
            if not os.path.isfile(path):
                self._send(404, 'not found', 'text/plain; charset=utf-8')
                return
            ext = os.path.splitext(path)[1].lower()
            ctype = {'.js': 'application/javascript; charset=utf-8',
                     '.css': 'text/css; charset=utf-8'}.get(ext, 'application/octet-stream')
            with open(path, 'rb') as f:
                data = f.read()
            self.send_response(200)
            self.send_header('Content-Type', ctype)
            self.send_header('Cache-Control', 'public, max-age=86400')
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return
        if self.path in ('/', '/index.html'):
            with open(os.path.join(BASE, CFG.INDEX_FILE), encoding='utf-8') as f:
                self._send(200, f.read(), 'text/html; charset=utf-8')
        else:
            self._send(404, 'not found', 'text/plain; charset=utf-8')

    def do_POST(self):
        if self.path == '/api/login':
            self._handle_login()
            return
        if self.path == '/api/logout':
            self._handle_logout()
            return
        if not self._check_auth():
            return
        if self.path == '/api/admin/codes':
            self._handle_admin_codes_post()
            return
        client_ip = self.client_address[0]
        if self.path != '/api/query':
            self._send(404, 'not found', 'text/plain; charset=utf-8')
            return
        try:
            length = int(self.headers.get('Content-Length') or 0)
            payload = json.loads(self.rfile.read(length).decode('utf-8') or '{}')
        except Exception as e:
            self._send(200, json.dumps({'error': '请求解析失败: %s' % e}, ensure_ascii=False),
                       'application/json; charset=utf-8')
            return
        sql = (payload.get('sql') or '').strip()
        if not sql:
            self._send(200, json.dumps({'error': 'SQL 不能为空'}, ensure_ascii=False),
                       'application/json; charset=utf-8')
            return
        mode = (payload.get('mode') or 'local').lower()
        if mode not in ('local', 'yarn'):
            mode = 'local'
        db = (payload.get('db') or '').strip()
        if db and not _DB_RE.match(db):
            self._send(200, json.dumps({'error': '数据库名不合法：%s' % db}, ensure_ascii=False),
                       'application/json; charset=utf-8')
            return
        stripped = strip_sql_comments(sql)
        if not stripped:
            self._send(200, json.dumps({'error': 'SQL 不能为空（仅注释）'}, ensure_ascii=False),
                       'application/json; charset=utf-8')
            return
        first = stripped.split(None, 1)[0].lower()
        import re as _re
        # 不再改写用户 SQL：只标记"没写 LIMIT"，由前端提示（结果仍由 MAX_ROWS 截断）
        limit_missing = bool(mode == 'local' and first == 'select'
                             and not _re.search(r'\blimit\s+\d+', stripped, _re.I))
        try:
            validate_script(sql)
        except ValueError as e:
            access_logger.warning('%s | user=%s | code=%s | DENY | %s',
                                  client_ip, self._user() or '-', self._access_code() or '<空>', sql_preview(sql))
            self._send(200, json.dumps({'error': str(e)}, ensure_ascii=False),
                       'application/json; charset=utf-8')
            return
        log_token = None
        try:
            if mode == 'yarn':
                requested_token = payload.get('log_token')
                if requested_token and not re.fullmatch(r'[a-f0-9]{32}', str(requested_token)):
                    raise ValueError('日志请求标识无效')
                log_token = requested_token or uuid.uuid4().hex
                query_logs.create(log_token, (client_ip, self._user()))
                query_logs.append(log_token, '请求已接收，等待执行…\n')
        except ValueError as e:
            self._send(200, json.dumps({'error': str(e)}, ensure_ascii=False),
                       'application/json; charset=utf-8')
            return
        try:
            client_ip = self.client_address[0]
            task = state_start(sql, mode, client_ip, self._user() or '')
        except ValueError as e:
            query_logs.append(log_token, str(e) + '\n', done=True)
            access_logger.warning('%s | user=%s | code=%s | BUSY | %s',
                                  client_ip, self._user() or '-', self._access_code() or '<空>', sql_preview(sql))
            self._send(200, json.dumps({'error': str(e)}, ensure_ascii=False),
                       'application/json; charset=utf-8')
            return
        started = time.time()
        try:
            result = run_yarn(sql, db, log_token) if mode == 'yarn' else run_local(sql, db)
        except Exception as e:
            result = {"error": "执行异常: %s" % e}
        finally:
            if 'result' in locals() and result.get('error'):
                query_logs.append(log_token, str(result['error']) + '\n')
            query_logs.append(log_token, '执行结束。\n', done=True)
            state_end(task)
        result['task_id'] = task['id']
        result['queue_wait_ms'] = task['started_ms'] - task['submitted_ms']
        result['elapsed_ms'] = int((time.time() - started) * 1000)
        result['limit_missing'] = limit_missing
        result['limit_added'] = False
        result['executed_sql'] = sql
        elapsed = time.time() - started
        if result.get('error'):
            access_logger.info('%s | user=%s | code=%s | db=%s | mode=%s | FAIL | %.2fs | rows=%d | %s | error=%s',
                               client_ip, self._user() or '-', self._access_code() or '<空>', db or '-',
                               mode, elapsed, len(result.get('rows') or []), sql_preview(sql),
                               str(result.get('error'))[:200])
        else:
            access_logger.info('%s | user=%s | code=%s | db=%s | mode=%s | OK | %.2fs | rows=%d | %s',
                               client_ip, self._user() or '-', self._access_code() or '<空>', db or '-',
                               mode, elapsed, len(result.get('rows') or []), sql_preview(sql))
        self._send(200, json.dumps(result, ensure_ascii=False), 'application/json; charset=utf-8')


class Server(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True


if __name__ == '__main__':
    print('warming up SparkSession...', flush=True)
    get_spark()
    print('serving on %d (resident mode)' % PORT, flush=True)
    Server((CFG.HOST, PORT), Handler).serve_forever()
