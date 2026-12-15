#!/bin/bash
# spark-web 管理脚本（不依赖 systemd）
# 用法: ./spark-web.sh {start|stop|restart|status}
set -u

BASE="$(cd "$(dirname "$0")" && pwd)"
PIDFILE="$BASE/spark-web.pid"
OUTLOG="$BASE/spark-web.out"
CONF="$BASE/spark-web.conf"

# 从 spark-web.conf 读取 [section] key，读不到时用第三个参数兜底
conf_get() {
  local section="$1" key="$2" default="$3" v
  [ -f "$CONF" ] || { printf '%s' "$default"; return; }
  v=$(awk -v sect="$section" -v key="$key" '
    BEGIN { cur = "" }
    /^[[:space:]]*\[/ {
      line = $0
      gsub(/^[[:space:]]*\[/, "", line)
      gsub(/\][[:space:]]*$/, "", line)
      cur = line
      next
    }
    {
      if (cur != sect) next
      line = $0
      sub(/[#;].*/, "", line)
      gsub(/^[[:space:]]+|[[:space:]]+$/, "", line)
      if (line == "" || index(line, "=") == 0) next
      k = line
      sub(/[[:space:]]*=.*/, "", k)
      if (k != key) next
      val = line
      sub(/^[^=]*=[[:space:]]*/, "", val)
      print val
      exit
    }' "$CONF")
  if [ -n "$v" ]; then printf '%s' "$v"; else printf '%s' "$default"; fi
}

# [Local] Web 常驻进程的启动路径；YARN 提交路径另由 config.py 的 [yarn] spark_home 决定。
SPARK_HOME_CONF="$(conf_get spark home "${SPARK_HOME:-/usr/lib/spark}")"
SPARK_SUBMIT="${SPARK_SUBMIT:-$SPARK_HOME_CONF/bin/spark-submit}"
# 端口与 config.py 一致：conf 优先，其次环境变量
PORT="$(conf_get web port "${SPARK_WEB_PORT:-10001}")"
# [Local] 启动身份；YARN 子进程使用 config.py 的 HADOOP_USER。
export HADOOP_USER_NAME="${HADOOP_USER_NAME:-hive}"

pid() {
  [ -f "$PIDFILE" ] || return 1
  local p
  p="$(cat "$PIDFILE" 2>/dev/null)"
  [ -n "$p" ] && kill -0 "$p" 2>/dev/null && { echo "$p"; return 0; }
  return 1
}

port_busy() {
  ss -lnt 2>/dev/null | awk -v p=":$PORT" '$4 ~ p"$"' | grep -q .
}

start() {
  if pid >/dev/null; then
    echo "已运行 (PID $(pid))，端口 $PORT"
    return 0
  fi
  if port_busy; then
    echo "端口 $PORT 已被占用，请先释放"
    return 1
  fi
  cd "$BASE" || exit 1
  # [Local] 并行度与 driver 内存从 conf 的 [local] 读取
  local master driver_mem
  master="$(conf_get local master 'local[2]')"
  driver_mem="$(conf_get local driver_memory '1g')"
  nohup "$SPARK_SUBMIT" --master "$master" --driver-memory "$driver_mem" src/server.py >> "$OUTLOG" 2>&1 &
  local p=$!
  echo "$p" > "$PIDFILE"
  echo "启动中 (PID $p)，输出日志: $OUTLOG"
  for i in $(seq 1 30); do
    sleep 1
    if port_busy; then
      echo "已就绪: http://0.0.0.0:$PORT (PID $p)"
      return 0
    fi
    if ! kill -0 "$p" 2>/dev/null; then
      echo "进程已退出，查看 $OUTLOG"
      rm -f "$PIDFILE"
      return 1
    fi
  done
  echo "30 秒内未监听 $PORT，查看 $OUTLOG"
  return 1
}

stop() {
  local p
  p="$(pid || true)"
  if [ -n "$p" ]; then
    echo "停止中 (PID $p)"
    local kids
    kids="$(pgrep -P "$p" 2>/dev/null || true)"
    kill "$p" 2>/dev/null
    [ -n "$kids" ] && kill $kids 2>/dev/null
    for i in $(seq 1 20); do
      kill -0 "$p" 2>/dev/null || break
      sleep 1
    done
    kill -9 "$p" 2>/dev/null
    [ -n "$kids" ] && kill -9 $kids 2>/dev/null
  fi
  # 兜底：spark-submit 的 python 子进程可能变孤儿继续占端口
  local portpid
  portpid="$(ss -lntp 2>/dev/null | awk -v p=":$PORT" '$4 ~ p"$" {print $6}' | grep -oE 'pid=[0-9]+' | cut -d= -f2 | head -1)"
  if [ -n "${portpid:-}" ]; then
    echo "释放端口 $PORT (PID $portpid)"
    kill -9 "$portpid" 2>/dev/null
    sleep 1
  fi
  rm -f "$PIDFILE"
  echo "已停止"
}

status() {
  local p
  p="$(pid || true)"
  if [ -z "$p" ]; then
    echo "未运行"
    return 1
  fi
  echo "运行中 (PID $p)"
  ss -lntp 2>/dev/null | awk -v p=":$PORT" '$4 ~ p"$"'
}

run() {
  # 前台运行（供 systemd 使用）：从 conf 读启动参数，exec 到 spark-submit，
  # 由 systemd 跟踪进程生命周期；Restart=always 崩溃自动拉起。
  cd "$BASE" || exit 1
  local master driver_mem
  master="$(conf_get local master 'local[2]')"
  driver_mem="$(conf_get local driver_memory '1g')"
  exec "$SPARK_SUBMIT" --master "$master" --driver-memory "$driver_mem" src/server.py
}

case "${1:-}" in
  start) start ;;
  stop) stop ;;
  restart) stop; start ;;
  status) status ;;
  run) run ;;
  *) echo "用法: $0 {start|stop|restart|status|run}"; exit 1 ;;
esac
