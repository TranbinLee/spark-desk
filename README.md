# SparkDesk

BigData SQL Console —— 基于常驻 SparkSession 的网页 SQL 查询工作台。

一个轻量、无外部依赖（除 Spark 自带 pyspark）的内网 SQL 控制台，前端为 CodeMirror 5 单页，后端为 Python 标准库 HTTP 服务，提供 Local / YARN 两种执行模式。

## 功能特性

- **双执行模式**
  - Local：常驻 SparkSession，毫秒级启动，适合小查询、`SHOW`/`DESC`。
  - YARN：每次 `spark-submit` 独立提交（client 模式），适合大计算，不占常驻会话。
- **SQL 白名单**：首词校验，默认放行 `select/show/desc/describe/with/use/explain/insert/alter/create/drop/set/refresh`。
- **授权码鉴权**：明文授权码文件，支持在线管理（增删），会话 Cookie 30 天。
- **任务队列**：每 IP 单任务 + 等待队列上限，跨页签共享进度。
- **YARN 实时日志**：弹窗每秒刷新，打印完整 `spark-submit` 命令，日志有界（20 万字符 / 64 请求 / 1 小时 TTL）。
- **库/表自动补全**：独立加载 `SHOW DATABASES`，表名缓存 60 秒。
- **YARN SQL 落盘**：提交的 SQL 保留到 `sql/` 目录便于追溯。
- **离线可用**：CodeMirror 及插件本地化到 `web/static/`，不依赖 CDN。

## 架构

```text
浏览器 (web/index.html, CodeMirror 5)
   │ HTTP (Python http.server, 端口 10001)
src/server.py ──┬── Local：常驻 SparkSession（getOrCreate）
                └── YARN：spark-submit --deploy-mode client → src/run_query.py
                         └─ 共用 Hive Metastore（thrift）
```

## 目录结构

```text
src/                  Python 源码（server/config/sql_script/run_query/query_logs）
web/                  前端（index.html + static/ CodeMirror 资源）
conf/                 配置模板（spark-web.conf.example、access_codes.txt.example）
docs/                 部署与运维文档（DEPLOY.md）
scripts/              打包脚本（build.sh + pack.py）
tests/                单元测试
spark-web.sh          启停脚本（不依赖 systemd）
README.md / LICENSE
```

## 前置条件

| 依赖 | 要求 |
|---|---|
| Spark | 3.1.x（`/usr/lib/spark`），自带 pyspark，无需 pip 安装 |
| Python | 3.6+ |
| HDFS | NameNode 可达 |
| Hive Metastore | 可达（默认 `thrift://<host>:9083`） |
| 端口 | 10001 空闲 |

> **必须用 `spark-submit` 启动**，直接 `python3 src/server.py` 会报 `ModuleNotFoundError: No module named 'pyspark'`。

## 快速开始

```bash
# 1. 准备配置
cp conf/spark-web.conf.example conf/spark-web.conf
cp conf/access_codes.txt.example conf/access_codes.txt
vi conf/spark-web.conf        # 填 Metastore 地址、Spark 目录、运行用户
vi conf/access_codes.txt      # 填授权码（格式：授权码:用户名，可多行）

# 2. 权限
chmod +x spark-web.sh
chmod 600 conf/access_codes.txt

# 3. 启动
./spark-web.sh start
# 期望输出：已就绪: http://0.0.0.0:10001 (PID xxxxx)

# 4. 验证
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:10001/            # 200
curl -s -X POST -H 'Content-Type: application/json' \
     -d '{"code":"你的授权码"}' http://127.0.0.1:10001/api/login           # 200 + user
```

浏览器打开 `http://<host>:10001`，输入授权码登录。

## 配置

优先级：`conf/spark-web.conf` > 环境变量 > 代码默认值。详见 `conf/spark-web.conf.example` 内注释与 `docs/DEPLOY.md`。

关键项：

| 配置 | 说明 |
|---|---|
| `[web] port` | 监听端口（默认 10001） |
| `[web] allowed_statements` | SQL 白名单，逗号分隔 |
| `[hive] metastore_uris` | Hive Metastore 地址（Local / YARN 共用） |
| `[spark] home` | Spark 安装目录 |
| `[yarn] timeout_sec` | 单次 YARN 查询超时（默认 900） |
| `[yarn] hadoop_user` | YARN 子进程 HDFS 用户 |
| `[access] file` | 授权码文件路径 |

## 鉴权

- 授权码写在 `conf/access_codes.txt`（`授权码:用户名` 每行一条，`#` 为注释）。
- 第一条有效授权码为管理员，可在页脚「授权码管理」在线增删（写入授权码文件）。
- 授权码文件留空 = 不启用鉴权（**仅限完全隔离环境**）。
- 也可用环境变量 `SPARK_WEB_ACCESS_CODES` 直接注入（此时文件不生效、在线管理禁用）。

## 测试

```bash
python3 -m unittest tests.test_query_logs -v
```

## 安全边界（重要）

本工具定位为**内网 / 隔离环境**使用，默认安全假设基于此：

- 授权码为**明文**存储（`conf/access_codes.txt`，权限应为 600），HTTP 无 TLS，不适用于公网直连。
- SQL 白名单默认放行 `insert/alter/create/drop/set` 等**写操作**：任何持有授权码的用户都可改动数据。请按需收紧 `allowed_statements`，或配合 Kerberos / 统一认证使用。
- 访问日志 `access.log` 会记录授权码与 SQL，注意权限与轮转（见 `docs/DEPLOY.md`）。
- 会话 Cookie 有效期 30 天，服务重启会清空会话。

## 第三方库

`web/static/` 内的 CodeMirror 5 及插件（`codemirror.min.js`、`sql.min.js` 等）版权归其原作者所有，遵循 [MIT License](https://codemirror.net/LICENSE)。

## License

[MIT](./LICENSE) © 2026 TranbinLee
