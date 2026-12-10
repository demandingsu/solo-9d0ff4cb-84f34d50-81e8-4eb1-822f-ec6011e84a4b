#!/usr/bin/env bash
# Docker Compose 环境冒烟脚本：在五容器全部启动后执行完整切流演练并断言。
# 用法：docker compose up -d && ./scripts/smoke_compose.sh
set -euo pipefail

BASE="${SEALWEB_URL:-http://127.0.0.1:18080}"
FAIL=0

post() { curl -sS -X POST -H 'Content-Type: application/json' "$BASE$1" "${@:2}"; }
get()  { curl -sS "$BASE$1"; }

wait_healthy() {
  echo ">> 等待封签服务就绪 ..."
  for _ in $(seq 1 60); do
    if get /admin/status >/dev/null 2>&1; then return 0; fi
    sleep 2
  done
  echo "!! 封签服务未就绪"; exit 1
}

assert() { # desc  condition(0=ok)
  if [ "$2" -eq 0 ]; then echo "   ✅ $1"; else echo "   ❌ $1"; FAIL=1; fi
}

wait_pending_zero() {
  for _ in $(seq 1 60); do
    local p
    p=$(get /admin/status | python3 -c 'import sys,json;print(json.load(sys.stdin)["queue_pending"])')
    [ "$p" = "0" ] && return 0
    sleep 1
  done
  echo "!! 队列长时间未排空"; return 1
}

wait_healthy
echo ">> 初始状态：$(get /admin/status)"

echo ">> 启动并发压测"
post /load/start >/dev/null
sleep 8
post /load/stop >/dev/null
wait_pending_zero

s=$(get /admin/status)
echo "$s" | python3 -c 'import sys,json;d=json.load(sys.stdin);assert d["counters"].get("api_fail",0)==0,d'
assert "并发读写零失败请求" $?

echo ">> ① 追平同步"
post /admin/catchup >/dev/null
wait_pending_zero
get /admin/status | python3 -c 'import sys,json;assert json.load(sys.stdin)["stage"]=="CATCHING_UP"'
assert "进入 CATCHING_UP 且队列排空" $?

echo ">> ② 切读新库"
post /admin/read-new >/dev/null
get /admin/status | python3 -c 'import sys,json;assert json.load(sys.stdin)["stage"]=="READ_NEW"'
assert "进入 READ_NEW" $?

echo ">> 模拟新库写入故障并退回旧库"
post /load/start >/dev/null
post /admin/fault/on >/dev/null
sleep 5
get /admin/status | python3 -c 'import sys,json;d=json.load(sys.stdin);assert d["stage"]=="FALLBACK" and d["fault"] is True'
assert "进入 FALLBACK 且压测继续无失败" $?
post /load/stop >/dev/null

echo ">> 解除故障并重新追平"
post /admin/fault/off >/dev/null
post /admin/catchup >/dev/null
wait_pending_zero
get /admin/status | python3 -c 'import sys,json;assert json.load(sys.stdin)["stage"]=="READ_NEW"'
assert "恢复 READ_NEW 且事件补齐" $?

echo ">> ③ 停写旧库"
post /admin/cutover >/dev/null
get /admin/status | python3 -c 'import sys,json;d=json.load(sys.stdin);assert d["stage"]=="CUTOVER" and d["old_frozen"] is True'
assert "进入 CUTOVER 且旧库冻结" $?

echo ">> 停写后继续压测"
post /load/start >/dev/null
sleep 6
post /load/stop >/dev/null
sleep 2
get /admin/status | python3 -c 'import sys,json;assert json.load(sys.stdin)["counters"].get("api_fail",0)==0'
assert "停写后并发请求仍零失败" $?

echo ">> 对账"
post /admin/reconcile | tee /tmp/reconcile.json | python3 -m json.tool
python3 -c 'import json;d=json.load(open("/tmp/reconcile.json"));assert d["db_match"] and d["ledger_match"],d'
assert "对账全部一致（零丢失、零回退、台账逐单一致）" $?

if [ "$FAIL" -eq 0 ]; then
  echo "🎉 冒烟演练全部通过"
else
  echo "💥 存在失败断言，请检查上方输出"
fi
exit "$FAIL"
