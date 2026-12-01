#!/usr/bin/env bash
# 端到端演示：走一遍“单机替换”的完整换机流程（规划 → 等追平 → 重排 → 完成）。
# 前提：服务已在 ${BASE_URL:-http://localhost:8000} 运行，且安装了 jq。
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8000}"
API="$BASE_URL/v1/precheck"

post() {
  curl -sS -X POST "$API" -H 'Content-Type: application/json' -d @"$1"
}

show() {
  tee /tmp/precheck-response.json | jq '{status, summary, executable_commands, blockers, steps: [.steps[] | {order, action, command, executable_now}]}'
}

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

echo '=== 1) 三节点集群，替换 a111 → 新机 etcd-1-new ==='
cat >"$tmp/step1.json" <<'JSON'
{
  "members": [
    {"id": "a111", "peer_url": "https://etcd-1:2380", "online": true, "is_learner": false},
    {"id": "b222", "peer_url": "https://etcd-2:2380", "online": true, "is_learner": false},
    {"id": "c333", "peer_url": "https://etcd-3:2380", "online": true, "is_learner": false}
  ],
  "replacements": [
    {"old_member_id": "a111", "new_name": "etcd-1-new", "new_peer_url": "https://etcd-1-new:2380"}
  ]
}
JSON
post "$tmp/step1.json" | show

echo
echo '=== 2) 已执行 member add：learner d999 加入但未追平 → 状态变为 waiting ==='
cat >"$tmp/step2.json" <<'JSON'
{
  "members": [
    {"id": "a111", "peer_url": "https://etcd-1:2380", "online": true, "is_learner": false},
    {"id": "b222", "peer_url": "https://etcd-2:2380", "online": true, "is_learner": false},
    {"id": "c333", "peer_url": "https://etcd-3:2380", "online": true, "is_learner": false},
    {"id": "d999", "peer_url": "https://etcd-1-new:2380", "online": true, "is_learner": true, "caught_up": false}
  ],
  "replacements": [
    {"old_member_id": "a111", "new_name": "etcd-1-new", "new_peer_url": "https://etcd-1-new:2380"}
  ]
}
JSON
post "$tmp/step2.json" | show

echo
echo '=== 3) learner 已追平：重排后给出 promote + remove ==='
cat >"$tmp/step3.json" <<'JSON'
{
  "members": [
    {"id": "a111", "peer_url": "https://etcd-1:2380", "online": true, "is_learner": false},
    {"id": "b222", "peer_url": "https://etcd-2:2380", "online": true, "is_learner": false},
    {"id": "c333", "peer_url": "https://etcd-3:2380", "online": true, "is_learner": false},
    {"id": "d999", "peer_url": "https://etcd-1-new:2380", "online": true, "is_learner": true, "caught_up": true}
  ],
  "replacements": [
    {"old_member_id": "a111", "new_name": "etcd-1-new", "new_peer_url": "https://etcd-1-new:2380"}
  ]
}
JSON
post "$tmp/step3.json" | show

echo
echo '=== 4) 全部完成：指认新机成员 ID，确认无需操作 ==='
cat >"$tmp/step4.json" <<'JSON'
{
  "members": [
    {"id": "b222", "peer_url": "https://etcd-2:2380", "online": true, "is_learner": false},
    {"id": "c333", "peer_url": "https://etcd-3:2380", "online": true, "is_learner": false},
    {"id": "d999", "peer_url": "https://etcd-1-new:2380", "online": true, "is_learner": false}
  ],
  "replacements": [
    {"old_member_id": "a111", "new_name": "etcd-1-new", "new_peer_url": "https://etcd-1-new:2380", "new_member_id": "d999"}
  ]
}
JSON
post "$tmp/step4.json" | show
