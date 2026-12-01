#!/usr/bin/env bash
# 快照恢复 / 旧 Watch 续订演练的命令行示例：与服务在 /docs 里点的是同一个接口。
#
# 用法：
#   ./scripts/drill.sh                # 用内置样例快照 + 默认前缀/last_revision
#   ./scripts/drill.sh snapshot.db /registry/ 8
#   BASE_URL=http://127.0.0.1:8000 ./scripts/drill.sh
#
# 前提：服务已启动（docker compose up --build），且安装了 jq。
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8000}"
DRILL="$BASE_URL/v1/drill/snapshot-restore"

echo '=== 0) 内置样例快照信息（/docs 里按此填写）' >&2
curl -sS "$BASE_URL/v1/drill/sample-snapshot/info" | jq '{file_name, revision, suggested_last_revision, key_prefix, etcd_version}' >&2

SNAPSHOT="${1:-}"
PREFIX="${2:-/registry/}"
LAST_REVISION="${3:-}"

args=(-sS -X POST "$DRILL" -F "key_prefix=$PREFIX")
if [ -n "$SNAPSHOT" ]; then
  if [ -z "$LAST_REVISION" ]; then
    echo "上传真实快照时必须给出旧 Watch 最后完整的 revision：$0 <snapshot> <prefix> <revision>" >&2
    exit 2
  fi
  args+=(-F "snapshot=@$SNAPSHOT;type=application/octet-stream" -F "last_revision=$LAST_REVISION")
elif [ -n "$LAST_REVISION" ]; then
  args+=(-F "last_revision=$LAST_REVISION")
fi

echo >&2
echo "=== 1) POST $DRILL （prefix=$PREFIX）" >&2
response=$(curl "${args[@]}")
echo "$response" | jq '{
  status, prefix, last_revision,
  snapshot: (.snapshot | {revision, total_key, app_version}),
  restore_revision, compacted_to,
  first_watch: (.first_watch | {status, start_revision, compact_revision}),
  reread: (.reread | {revision, pages, count}),
  probe: (.probe | {key, revision}),
  second_watch: (.second_watch | {status, start_revision, event_revisions}),
  cleanup
}'

status=$(echo "$response" | jq -r '.status')
if [ "$status" != "passed" ]; then
  echo >&2
  echo "=== 失败：阶段 $(echo "$response" | jq -r '.failed_phase')" >&2
  echo "$response" | jq '{error, cleanup, logs_tail}' >&2
  exit 1
fi
echo >&2
echo "=== 通过：旧 Watch 收到压缩错误 → 全量重读 → 探测写入 → 重新订阅收到该写入" >&2
