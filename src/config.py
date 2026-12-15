"""spark-web 集中配置。

配置来源优先级：spark-web.conf（INI） > 环境变量 > 代码默认值。
配置文件默认位于本文件同目录，可用环境变量 SPARK_WEB_CONF 指定其他路径。
改完配置后重启 spark-web 服务生效。

注意：Local 的启动路径、master、driver 内存在 spark-web.sh 或 systemd
ExecStart 中设置，本文件的 [local] master 只是保留字段。
"""
import configparser
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONF_FILE = os.environ.get('SPARK_WEB_CONF') or os.path.join(ROOT, 'conf', 'spark-web.conf')

# interpolation=None：避免值里的 % 被当成插值语法
_parser = configparser.ConfigParser(interpolation=None)
try:
    _parser.read(CONF_FILE, encoding='utf-8')
except Exception:
    # 配置文件损坏时退回环境变量 + 代码默认值，不让服务起不来
    _parser = configparser.ConfigParser(interpolation=None)


def _section(name):
    if not _parser.has_section(name):
        return {}
    return {k: (v or '').strip() for k, v in _parser.items(name)}


_WEB = _section('web')
_HIVE = _section('hive')
_SPARK = _section('spark')
_LOCAL = _section('local')
_YARN = _section('yarn')
_CATALOG = _section('catalog')
_ACCESS = _section('access')


def _raw(section, key, env_name, default):
    """取值：配置文件 > 环境变量 > 默认值；配置文件里的空值视为未设置。"""
    val = section.get(key)
    if val:
        return val
    env = os.environ.get(env_name)
    if env not in (None, ''):
        return env
    return default


def _raw_int(section, key, env_name, default):
    try:
        return int(_raw(section, key, env_name, default))
    except (TypeError, ValueError):
        return int(default)


# ---------------- [Web] HTTP 服务（承载两种查询模式） ----------------
HOST = _raw(_WEB, 'host', 'SPARK_WEB_HOST', '0.0.0.0')            # 监听地址
PORT = _raw_int(_WEB, 'port', 'SPARK_WEB_PORT', 10001)            # 监听端口
INDEX_FILE = _raw(_WEB, 'index_file', 'SPARK_WEB_INDEX', 'web/index.html')

# ---------------- [共用] 查询结果与排队 ----------------
MAX_ROWS = _raw_int(_WEB, 'max_rows', 'SPARK_WEB_MAX_ROWS', 10000)        # 单次最多返回行数
MAX_QUEUED = _raw_int(_WEB, 'max_queued', 'SPARK_WEB_MAX_QUEUED', 20)     # 等待队列上限
ERROR_TAIL_CHARS = _raw_int(_WEB, 'error_tail_chars', 'SPARK_WEB_ERROR_TAIL', 2000)

# ---------------- [共用] SQL 白名单 ----------------
# 逗号分隔，首词命中即放行
ALLOWED_STATEMENTS = tuple(
    s.strip().lower()
    for s in _raw(_WEB, 'allowed_statements', 'SPARK_WEB_ALLOWED',
                  'select,show,desc,describe,with,use,explain,insert,alter,create,drop,set,refresh').split(',')
    if s.strip()
)

# ---------------- [共用] Hive Metastore ----------------
# 留空 = Local 沿用启动环境配置；YARN 从 Local 会话的 Hadoop 配置读取
METASTORE_URIS = _raw(_HIVE, 'metastore_uris', 'SPARK_WEB_METASTORE_URIS', '').strip()

# ---------------- [Spark] 安装目录（Local 与 YARN 共用） ----------------
SPARK_HOME = _raw(_SPARK, 'home', 'SPARK_HOME', '/usr/lib/spark')
SPARK_SUBMIT = os.path.join(SPARK_HOME, 'bin', 'spark-submit')

# ---------------- [Local] 常驻会话 ----------------
APP_NAME = _raw(_LOCAL, 'app_name', 'SPARK_WEB_APP_NAME', 'sparkdesk-server')
# Local 启动参数：由 spark-web.sh 读取，用于 spark-submit --master / --driver-memory
MASTER_LOCAL = _raw(_LOCAL, 'master', 'SPARK_WEB_MASTER_LOCAL', 'local[2]')
DRIVER_MEMORY_LOCAL = _raw(_LOCAL, 'driver_memory', 'SPARK_WEB_DRIVER_MEMORY_LOCAL', '1g')

# ---------------- [YARN] 每次请求启动的独立 Spark 应用 ----------------
APP_NAME_YARN = _raw(_YARN, 'app_name', 'SPARK_WEB_APP_NAME_YARN', 'sparkdesk')

MASTER_YARN = 'yarn'
# Web 从本机子进程 stdout 收集结果，目前只支持 client 部署模式
DEPLOY_MODE_YARN = 'client'

DRIVER_MEMORY_YARN = _raw(_YARN, 'driver_memory', 'SPARK_WEB_DRIVER_MEMORY_YARN', '3g')
# 留空 = 沿用 Spark/YARN 默认
EXECUTOR_MEMORY_YARN = _raw(_YARN, 'executor_memory', 'SPARK_WEB_EXECUTOR_MEMORY', '')
EXECUTOR_CORES_YARN = _raw(_YARN, 'executor_cores', 'SPARK_WEB_EXECUTOR_CORES', '')
NUM_EXECUTORS_YARN = _raw(_YARN, 'num_executors', 'SPARK_WEB_NUM_EXECUTORS', '')

YARN_TIMEOUT_SEC = _raw_int(_YARN, 'timeout_sec', 'SPARK_WEB_YARN_TIMEOUT', 900)

# 仅设置 YARN 子进程的 HADOOP_USER_NAME；Local 使用启动环境的 HADOOP_USER_NAME
HADOOP_USER = _raw(_YARN, 'hadoop_user', 'SPARK_WEB_HADOOP_USER', 'hive')

# ---------------- [Web] 访问控制（两种查询模式共用） ----------------
_access_file = _raw(_ACCESS, 'file', 'SPARK_WEB_ACCESS_FILE', 'conf/access_codes.txt')
ACCESS_FILE = _access_file if os.path.isabs(_access_file) else os.path.join(ROOT, _access_file)

# 文件不存在时使用的默认文件头
ACCESS_FILE_HEADER = (
    '# SparkDesk 访问授权码\n'
    '# 格式：授权码:用户名    （用户名可省略，只写授权码）\n'
    '# 第一条有效授权码为管理员，可在页脚「授权码管理」中新增/删除\n'
    '# 注意：本文件含明文授权码，权限保持 600\n'
)


def _read_codes_file():
    """读取授权码文件（每行 `授权码[:用户名]`，# 开头为注释）。"""
    try:
        with open(ACCESS_FILE, encoding='utf-8') as f:
            return [line.strip() for line in f
                    if line.strip() and not line.strip().startswith('#')]
    except IOError:
        return []


def _build_code_map(items):
    """把 `授权码[:用户名]` 列表转成有序字典（Python 3.6 dict 保持插入顺序）。"""
    m = {}
    for item in items:
        item = (item or '').strip()
        if not item:
            continue
        if ':' in item:
            code, user = item.split(':', 1)
            m[code.strip()] = user.strip()
        else:
            m[item] = ''
    return m


def _configured_codes():
    """配置文件/环境变量中直接给出的授权码（非 access_codes.txt 来源）。"""
    return (_raw(_ACCESS, 'codes', 'SPARK_WEB_ACCESS_CODES', '')
            or os.environ.get('SPARK_WEB_ACCESS_CODE', ''))


def load_access_codes():
    """加载授权码：配置里的 codes > access_codes.txt。返回 (map, 有序元组)。"""
    raw = _configured_codes()
    items = raw.split(',') if raw else _read_codes_file()
    m = _build_code_map(items)
    return m, tuple(m.keys())


# 授权码来自配置/环境变量（而非授权码文件）时为 True：
# 此时文件写入不会生效，页面上的在线「授权码管理」会禁用。
ACCESS_CODES_FROM_ENV = bool(_configured_codes())
ACCESS_CODE_MAP, ACCESS_CODES = load_access_codes()


def reload_access_codes():
    """重新读取授权码（在线新增/删除后调用），无需重启服务。"""
    global ACCESS_CODE_MAP, ACCESS_CODES
    ACCESS_CODE_MAP, ACCESS_CODES = load_access_codes()
    return ACCESS_CODE_MAP, ACCESS_CODES


def admin_code():
    """管理员 = 第一条有效授权码；未配置授权码时返回空串。"""
    return ACCESS_CODES[0] if ACCESS_CODES else ''


def save_access_codes(pairs):
    """把 [(授权码, 用户名)] 写回授权码文件。

    - 保留原文件中的注释行；
    - 先写临时文件再 os.replace，避免写一半损坏；
    - 权限保持 600（明文授权码）。
    """
    keep = []
    try:
        with open(ACCESS_FILE, encoding='utf-8') as f:
            for line in f:
                s = line.rstrip('\n')
                if s.strip().startswith('#') or not s.strip():
                    keep.append(s)
    except IOError:
        keep = []
    if not any(s.strip().startswith('#') for s in keep):
        keep = ACCESS_FILE_HEADER.rstrip('\n').split('\n')

    tmp = ACCESS_FILE + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        for s in keep:
            f.write(s + '\n')
        for code, user in pairs:
            f.write(('%s:%s\n' % (code, user)) if user else (code + '\n'))
    try:
        os.chmod(tmp, 0o600)
    except OSError:
        pass
    os.replace(tmp, ACCESS_FILE)
    return ACCESS_FILE


# ---------------- [Web / Local] 自动补全目录 ----------------
# 通过 Local 常驻会话扫描；即使界面选 YARN，补全仍来自 Local
CATALOG_DBS = _raw(_CATALOG, 'dbs', 'SPARK_WEB_CATALOG_DBS', '')       # 空 = 所有库
CATALOG_SKIP_DBS = _raw(_CATALOG, 'skip_dbs', 'SPARK_WEB_CATALOG_SKIP',
                        'information_schema,_global_temp')
CATALOG_TTL_SEC = _raw_int(_CATALOG, 'ttl_sec', 'SPARK_WEB_CATALOG_TTL', 60)
