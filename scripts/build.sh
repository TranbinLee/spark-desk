#!/bin/bash
# 生成 spark-web 发布包
# 用法: ./scripts/build.sh [版本号]   默认版本号为当天日期 yyyyMMdd
set -euo pipefail

BASE="$(cd "$(dirname "$0")/.." && pwd)"
cd "$BASE"

python3 scripts/pack.py "${1:-}"
