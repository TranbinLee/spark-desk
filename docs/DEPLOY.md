# SparkDesk 部署说明

BigData SQL Console：基于常驻 SparkSession 的 SQL 查询工作台。

## 本次部署包（2026-12-09）

数据库下拉框独立通过 SHOW DATABASES 加载；表名补全另行加载。已移除结果列备注及全表字段扫描。

- YARN 显式使用 client 模式，与 Local 共用指定的 Metastore。
- YARN 旁的“日志”按钮打开实时日志弹窗，打印完整 spark-submit 命令。
- YARN SQL 保存到部署目录的 `sql/`，执行后保留。
- 配置文件已标注 Local、YARN 和共用参数。

迁移时先检查 `conf/spark-web.conf`、`spark-web.sh` 的路径、用户及资源配置。
可调参数统一写在部署目录的 `conf/spark-web.conf`（INI 格式），优先级为
**配置文件 > 环境变量 > 代码默认值**。例如：

```bash
vi /opt/spark-web/conf/spark-web.conf
#   [web]      port = 10001
#   [hive]     metastore_uris = thrift://实际Metastore主机:9083
#   [yarn]     hadoop_user = 实际运行用户
#   [yarn]     spark_home = /实际/Spark安装目录
#   [access]   file = conf/access_codes.txt
./spark-web.sh start
```

仍可用环境变量临时覆盖（conf 中留空的键才生效）：`SPARK_WEB_PORT`、
`SPARK_HOME`、`SPARK_WEB_METASTORE_URIS`、`SPARK_WEB_HADOOP_USER` 等。
配置文件路径本身可用 `SPARK_WEB_CONF` 指定。
部署前调整 `conf/access_codes.txt` 的授权码；升级已有环境时保留现场配置及授权码。
新环境分别用 Local / YARN 执行 `SHOW DATABASES` 和 `SELECT 1`，
确认数据库一致、日志弹窗正常，并检查 `sql/` 中的文件。

## 1. 前置条件

| 依赖 | 要求 | 检查命令 |
|---|---|---|
| Spark | 3.1.x，`/usr/lib/spark` | `/usr/lib/spark/bin/spark-submit --version` |
| Python | 3.6+（随 Spark 使用，无需单独装包） | `python3 --version` |
| HDFS | NameNode 可达 | `hdfs dfs -ls /` |
| Hive Metastore | 可达（默认 `thrift://<host>:9083`） | `ss -lnt | grep 9083` |
| 用户身份 | 访问 HDFS 用 `hive` | `HADOOP_USER_NAME=hive` |
| 端口 | 10001 空闲 | `ss -lnt | grep :10001` |

> `pyspark` 无需 pip 安装，由 `spark-submit` 自带（`PYTHONPATH` 指向 `/usr/lib/spark/python/lib/*.zip`）。
> **必须用 `spark-submit` 启动**，直接 `python3 src/server.py` 会报 `ModuleNotFoundError: No module named 'pyspark'`。

## 2. 包内容

```text
src/                 Python 源码（server/config/sql_script/run_query/query_logs）
web/                 前端（index.html + static/ CodeMirror 资源）
conf/                配置模板（spark-web.conf.example、access_codes.txt.example）
spark-web.sh         启停脚本（不依赖 systemd）
README.md            项目说明
LICENSE              MIT
docs/DEPLOY.md       本文件
```

## 3. 部署步骤

```bash
# 3.1 解压到部署目录
mkdir -p /opt/spark-web
unzip spark-web-YYYYMMDD.zip -d /opt/spark-web
cd /opt/spark-web

# 3.2 权限
chmod +x spark-web.sh

# 3.3 从模板复制配置
cp conf/spark-web.conf.example conf/spark-web.conf
cp conf/access_codes.txt.example conf/access_codes.txt
chmod 600 conf/access_codes.txt

# 3.4 配置授权码（格式：授权码:用户名，可多行）
vi conf/access_codes.txt
#   your-code-here:你的名字
# 留空 = 不启用授权（仅限完全隔离环境）

# 3.5 按需调整 conf/spark-web.conf（一般保持默认）
#   [web]   port = 10001   max_rows = 10000   max_queued = 20
#           allowed_statements = select,show,desc,...
#   [yarn]  timeout_sec = 900
#   改完执行 ./spark-web.sh restart 生效

# 3.6 启动
./spark-web.sh start
# 期望输出：已就绪: http://0.0.0.0:10001 (PID xxxxx)

# 3.7 验证
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:10001/            # 200
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:10001/api/status  # 401
curl -s -X POST -H 'Content-Type: application/json' \
     -d '{"code":"your-code-here"}' http://127.0.0.1:10001/api/login        # 200 + user

# 3.8 浏览器打开
# http://<host>:10001  → 输入授权码 → 右上角显示「用户：xxx」
```

## 4. 运维命令

### YARN 实时日志

点击 YARN 按钮旁的“日志”按钮打开日志弹窗，每秒刷新一次。
提交时不自动弹出，不占编辑器或结果区空间。可取消自动滚动，通过关闭按钮或 Esc 关闭；
关闭弹窗不会停止查询或日志收集，结束后仍可重新打开查看。
显示 spark-submit 的 stdout/stderr（包含 client Driver 日志），查询结果 JSON 单独返回。
Executor 容器完整日志仍需通过 YARN 查看，本面板不主动拉取所有容器日志。
日志接口沿用 Web 鉴权，并校验请求标识、来源 IP 和用户。
每个请求最多保留最近 20 万字符，最多暂存 64 个请求；结束记录可被淘汰，
一小时未更新的记录不可再读取。服务重启清空日志；刷新页面不恢复之前的日志面板。
更新部署时须同步 `src/server.py`、`src/query_logs.py`、`web/index.html`，重启服务并刷新页面。

### Local / YARN 共用 Metastore

在 `conf/spark-web.conf` 的 `[hive] metastore_uris` 设置现场实际地址（推荐），
或用环境变量临时覆盖（conf 中该键留空时生效）：

```bash
vi /opt/spark-web/conf/spark-web.conf     # [hive] metastore_uris = thrift://实际Metastore主机:9083
./spark-web.sh restart
```

使用 systemd 时同样改 `conf/spark-web.conf` 后重启服务。
配置后 Local 会话和 YARN 子进程共用此地址。未配置时，YARN 从 Local 会话的
Hadoop 配置读取 `hive.metastore.uris` 并显式传入；地址为空则报错，不使用隐式本地 Metastore。
YARN 命令显式指定 `--deploy-mode client` 和 `spark.sql.catalogImplementation=hive`。
当前结果通过提交进程 stdout 返回，SQL 文件也位于提交机，因此不能直接改为 cluster。
YARN 提交用的 SQL 保存到部署目录下的 `sql/`，例如
`/opt/spark-web/sql/query_20261209_153000_abcd1234.sql`。
目录自动创建，文件名包含时间和随机后缀；内容包含实际执行的 SQL（含选库时添加的 USE）。
成功、失败或超时后均保留，不自动清理，日志中显示完整路径。
此功能针对 YARN 生成的脚本，Local 查询不生成文件。
部署后分别在两种模式执行 `SHOW DATABASES` 验证；本地尚未连接现场环境验证。

```bash
cd /opt/spark-web
./spark-web.sh status     # 查看 PID 与端口
./spark-web.sh restart    # 重启（会清空会话，用户需重新登录）
./spark-web.sh stop       # 停止
```

文件：

```text
/opt/spark-web/spark-web.pid    运行 PID
/opt/spark-web/spark-web.out    启动输出（Spark 日志 + 访问日志镜像）
/opt/spark-web/access.log       访问日志（IP / 用户 / 授权码 / SQL / 结果）
```

## 5. 端口说明

| 端口 | 用途 | 是否对外 |
|---|---|---|
| 10001 | Web 服务（唯一需要放行的端口） | 是 |
| 4040 | Spark UI（监控用，可关） | 是（默认 `*`） |
| 55501 等随机 | py4j Python/JVM 通信 | 否（仅 `127.0.0.1`） |
| YARN 模式临时端口 | driver UI / AM / executor | 短暂存在 |

关闭或限制 Spark UI（在 `spark-web.sh` 的启动参数里追加）：

```bash
--conf spark.ui.enabled=false                 # 完全关闭
--conf spark.ui.bindAddress=127.0.0.1         # 只绑本机
```

## 6. 日志与轮转（可选）

日志文件 `/opt/spark-web/access.log`，默认无轮转。建议加：

```bash
# /etc/logrotate.d/spark-web
/opt/spark-web/access.log {
    daily
    rotate 30
    dateext
    dateformat -%Y%m%d
    compress
    delaycompress
    missingok
    notifempty
    copytruncate
    create 644 root root
}

# /etc/cron.d/spark-web-logrotate
10 3 * * * root /usr/sbin/logrotate -s /var/lib/logrotate/spark-web.state /etc/logrotate.d/spark-web
```

> 必须用 `copytruncate`：Python 的 FileHandler 持有文件句柄，重命名方式会导致新日志写不进。

## 7. 开机自启（可选，不用 systemd）

```bash
# /etc/cron.d/spark-web-boot
@reboot root /opt/spark-web/spark-web.sh start >/dev/null 2>&1
```

## 8. 常见问题

**Q1：启动报 `ModuleNotFoundError: pyspark`**
用了 `python3 src/server.py`。必须 `./spark-web.sh start`（内部走 `spark-submit`）。

**Q2：端口 10001 被占用**
```bash
ss -lntp | grep :10001        # 找到 PID 后 kill
# 或改 conf/spark-web.conf 的 [web] port（spark-web.sh 会自动读取同一键）
```

**Q3：页面能打开但所有接口 401**
授权码未配置或输入错误。检查 `conf/access_codes.txt`，重启后重新登录。

**Q4：刷新后又要输入授权码**
浏览器禁用了 Cookie/存储，或换了访问地址（不同 host/port 是两个 origin）。页脚会显示存储状态。

**Q5：查询很慢**
- 1000 行以内的小查询用 LOCAL 模式（秒级）
- YARN 模式有约 30 秒启动开销，适合大计算
- 大表加 `LIMIT`，或只选需要的列

**Q6：YARN 模式提交失败**
```bash
yarn node -list               # 节点是否 RUNNING
yarn application -list        # 是否有资源被占用
```

## 9. 回滚

```bash
./spark-web.sh stop
# 解压上一版本覆盖，然后
./spark-web.sh start
```

建议每次升级前保留上一版目录：`cp -a /opt/spark-web /opt/spark-web-$(date +%Y%m%d)`。
