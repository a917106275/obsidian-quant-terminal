#!/usr/bin/env bash
# 黑曜石量化终端 · 一键启动
# 用法：./start.sh        停止：Ctrl+C
set -euo pipefail

cd "$(dirname "$0")"

PY="${PYTHON:-python3}"

if ! command -v "$PY" >/dev/null 2>&1; then
  echo "✗ 找不到 Python 解释器：$PY"
  echo "  请安装 Python 3.10+，或用 PYTHON=/path/to/python ./start.sh 指定"
  exit 1
fi

if ! "$PY" -c "import fastapi, uvicorn, duckdb, pandas, numpy" >/dev/null 2>&1; then
  echo "✗ 依赖不完整"
  echo "  请先执行：$PY -m pip install -r backend/requirements.txt"
  exit 1
fi

mkdir -p data

BACK_PID=""
FRONT_PID=""
cleanup() {
  echo ""
  echo "正在停止 ..."
  [ -n "$BACK_PID" ] && kill "$BACK_PID" 2>/dev/null || true
  [ -n "$FRONT_PID" ] && kill "$FRONT_PID" 2>/dev/null || true
  wait 2>/dev/null || true
  echo "已停止。"
}
trap cleanup INT TERM EXIT

echo "启动后端（:8000）..."
env -u PYTHONHOME -u PYTHONPATH -u PYTHONSTARTUP \
  "$PY" backend/run.py --lan --no-reload &
BACK_PID=$!

echo "启动前端（:8001）..."
"$PY" -m http.server 8001 --directory frontend >/dev/null 2>&1 &
FRONT_PID=$!

sleep 2

IP="$(ipconfig getifaddr en0 2>/dev/null || true)"
if [ -z "$IP" ]; then
  IP="$(hostname -I 2>/dev/null | awk '{print $1}' || true)"
fi
[ -z "$IP" ] && IP="127.0.0.1"

echo ""
echo "=================================================="
echo "  黑曜石量化终端已启动"
echo "  本机访问   : http://127.0.0.1:8001"
echo "  局域网访问 : http://$IP:8001"
echo "  接口文档   : http://127.0.0.1:8000/docs"
echo "  按 Ctrl+C 停止"
echo "=================================================="
echo ""

wait "$BACK_PID" "$FRONT_PID"
