# etcd 换机预检 / 快照恢复演练（FastAPI）

给 Kubernetes 值班员用的 etcd 运维辅助服务，两类能力：

1. **换机预检**：提交**当前成员现状**和**最多两组换机目标**，返回满足安全约束的
   **操作顺序**和**眼下可执行的 etcdctl 命令**；需要等 learner 追平或找不到安全顺序时，
   给出明确的卡点说明。
2. **快照恢复演练**（`POST /v1/drill/snapshot-restore`）：提交 `etcdctl` 生成的快照、
   要重读的键前缀和旧 Watch 最后完整处理的 revision，在**本机隔离的单节点 etcd 3.6**
   上实跑：旧 Watch 续订须先收到压缩错误 → 全量重读前缀 → 重读后、重新订阅前写入一个
   探测键 → 从全量读 revision 的下一号续订须收到这次写入。

## 快速开始

```bash
docker compose up --build
# 打开 http://localhost:8000/docs
#  - POST /v1/precheck：选内置示例直接 Try it out
#  - POST /v1/drill/snapshot-restore：不传文件即使用内置样例快照，直接 Execute 即可跑通
```

镜像内已打包 etcd / etcdctl / etcdutl 3.6.17（从官方 `etcd:v3.6.17` 镜像拷贝，构建不额外联网）。

本地开发（无需 Docker）：

```bash
pip install -r requirements.txt
uvicorn app.main:app --reload
# 命令行演示完整换机流程（需 jq）：
./scripts/demo.sh
# 命令行演示快照恢复 / Watch 续订演练（需 jq；需本机有 etcd 3.6 二进制）：
./scripts/drill.sh
```

本地跑演练时用 `DRILL_ETCD_BIN` / `DRILL_ETCDCTL_BIN` / `DRILL_ETCDUTL_BIN` 指向本机
etcd 3.6 的二进制（默认 `/usr/local/bin`）。

内置示例覆盖：单机替换、复用旧机 peer URL、两组替换串行、等待追平、部分执行后重排、
成员掉线后重排、多数派受损、新机已加入后的指认。

## 快照恢复演练：`POST /v1/drill/snapshot-restore`

`multipart/form-data` 表单（在 `/docs` 里可直接上传文件 / 填写字段）：

| 字段 | 必填 | 说明 |
| --- | --- | --- |
| `snapshot` | 否* | `etcdctl snapshot save` 生成的 etcd 3.6 快照文件；**省略时用内置样例快照** |
| `key_prefix` | 否 | 要全量重读、旧 Watch 正在监视的键前缀，默认 `/registry/` |
| `last_revision` | 视情况 | 旧 Watch 最后完整处理的 revision；上传真实快照时必填，使用样例时可省略（按样例 revision-1） |
| `probe_key` | 否 | 探测键，必须位于 `key_prefix` 下且尚不存在，默认自动生成唯一键 |
| `probe_value` | 否 | 探测值，默认自动生成 |

\* 上传真实快照时必须同时给 `last_revision`，且它要**小于快照 revision**（旧 Watch 落后于
恢复点，续订才会与压缩水位冲突），否则 `prepare` 阶段直接返回 422。

### `/docs` 操作样例

1. 打开 `GET /v1/drill/sample-snapshot/info` → Execute，记下 `revision`（样例为 9）与
   `suggested_last_revision`（8）。
2. 打开 `POST /v1/drill/snapshot-restore` → Try it out：
   - **最快路径**：不传任何文件/字段，直接 Execute。服务用内置样例快照，
     `key_prefix=/registry/`、`last_revision=8`。
   - **模拟真实上传**：先 `GET /v1/drill/sample-snapshot` 下载 `sample-snapshot.db`，
     再在表单里 `snapshot` 选这个文件，`key_prefix=/registry/`、`last_revision=8`。
3. 预期响应 `status=passed`，关键字段：

```jsonc
{
  "status": "passed",
  "prefix": "/registry/", "last_revision": 8,
  "snapshot": {"revision": 9, "total_key": 8},
  "restore_revision": 10, "compacted_to": 10,
  "first_watch":  {"status": "compacted", "start_revision": 9, "compact_revision": 10},
  "reread":       {"revision": 10, "count": 8},
  "probe":        {"key": "/registry/__etcd-watch-drill-probe__…", "revision": 11},
  "second_watch": {"status": "event", "start_revision": 11, "event_revisions": [11]},
  "cleanup":      {"performed": true, "work_dir_removed": true}
}
```

判定规则：`first_watch.status` 必须是 `compacted`；`second_watch` 的 `event_revisions`
必须包含 `probe.revision`。两项都满足才算通过。

### 演练做了什么（各阶段）

| 阶段 `failed_phase` | 内容 |
| --- | --- |
| `prepare` | 校验快照（`etcdutl snapshot status`）、检查 `last_revision < 快照 revision`、把快照复制成本轮私有副本（原文件只读） |
| `restore` | `etcdutl snapshot restore` 到私有 data-dir，以独立集群 token 拉起单节点 etcd（只监听私有 unix socket），确认成员数为 1；随后读一遍前缀作为「键值保留」基线 |
| `compact` | 恢复时把恢复点抬到 `snapshot_revision+1` 并标记已压缩（`--bump-revision 1 --mark-compacted`），再用一次只读读确认压缩错误确实会出现 |
| `first_watch` | 旧 Watch 从 `last_revision+1` 续订，必须收到 `CompactRevision` 压缩错误 |
| `reread` | 从当前 revision 起分页全量重读前缀；结果必须与恢复基线一致（证明快照与已有键值原样保留） |
| `probe_write` | 重读完成、重新订阅之前，在前缀下写入一个**新的**探测键（已存在则拒绝） |
| `second_watch` | 从全量读 revision 的下一号续订，必须收到这次探测写入 |
| `cleanup` | 停 etcd 进程、删本轮临时目录（成功、失败、超时都执行） |

### 为什么压缩水位要抬到「快照 revision+1」

快照本身不带「已压缩到哪」的水位。etcd 的语义是：**watch 起始 revision `<` 压缩水位**
才报压缩错误，`==` 压缩水位仍被接受（实测 3.6.17）。如果只压缩到快照 revision，而旧 Watch
从「快照 revision」续订，就不会报错，演练目标落空。因此恢复时用
`etcdutl snapshot restore --bump-revision 1 --mark-compacted` 把恢复点抬到 `快照 revision + 1`：
已有键值原样保留，旧 Watch 的续订点严格落在压缩水位之下必被拒绝，而全量重读 revision
（= 压缩水位）本身从它续订不会被误伤。

### 失败 / 超时 / 清理

- 响应结构：成功 200 `status=passed`；快照或输入不可用 422；运行中失败 502；
  总时限用完 504；并发已达上限 429。失败体带 `failed_phase`（阶段）、`failed_phase_label`、
  `error`、`cleanup`，以及失败前已完成的阶段结果。
- **恢复与整个演练共用同一总时限**（`DRILL_TIMEOUT_SECONDS`，默认 45s），超时也按当前阶段
  标注。
- 每轮结束都停进程、删临时目录，响应里 `cleanup.work_dir_removed=true` 表示已删除。
  服务启动时也会顺手清掉工作目录下超过 10 分钟的陈旧 `etcd-drill-*` 目录。
- 隔离性：每轮独占临时目录、独立 unix socket、独立 `data-dir` 与集群 token，只照快照恢复出
  一个单节点实例，不连接、不写任何已有集群。

### 运行参数（环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `DRILL_ETCD_BIN` / `DRILL_ETCDCTL_BIN` / `DRILL_ETCDUTL_BIN` | `/usr/local/bin/...` | 3.6 二进制路径 |
| `DRILL_ETCD_VERSION_PREFIX` | `3.6.` | 启动前校验的 etcd 版本前缀 |
| `DRILL_TIMEOUT_SECONDS` | `45` | 单次演练总时限（恢复 + 演练共用） |
| `DRILL_PAGE_SIZE` | `200` | 全量重读分页大小 |
| `DRILL_STARTUP_TIMEOUT_SECONDS` | `15` | 等待单节点 etcd 就绪的上限 |
| `DRILL_FIRST_WATCH_SECONDS` / `DRILL_SECOND_WATCH_SECONDS` | `5` | 两次 Watch 的等待上限 |
| `DRILL_WORK_DIR` | 系统临时目录 | 临时实例目录的父目录（compose 里为 `/data/drill`） |

并发：单进程最多同时跑 2 个演练（`MAX_CONCURRENT_DRILLS`），超出返回 429。

## 接口

### `POST /v1/precheck`

请求体：

| 字段 | 说明 |
| --- | --- |
| `members[]` | 当前全部成员：`id`、`peer_url`、`online`、`is_learner`、`caught_up`（learner 是否追平） |
| `replacements[]` | 最多两组：`old_member_id`、`new_name`（已连通的新机）、`new_peer_url`、可选 `new_member_id` |

响应要点：

| 字段 | 说明 |
| --- | --- |
| `status` | `ready` 有当前可执行步骤；`waiting` 有计划但需等追平；`blocked` 找不到安全顺序 |
| `steps[]` | 安全操作顺序，每步含 `command`（etcdctl）、`executable_now`、`blockers` |
| `executable_commands` | 眼下可执行的 etcdctl 命令 |
| `blockers` / `warnings` | 卡点说明（等追平、地址被占、多数派不足等）/ 提醒 |
| `quorum` | 投票成员总数、在线数、多数派要求、当前是否满足 |

### 安全约束（判定规则）

1. **多数派**：初始状态及每一步执行后，在线投票成员数都须 `> 投票成员总数 / 2`，否则该步不允许。
2. **单 learner**：同一时刻最多一个 learner；两组替换会自动串行（前一组晋升后，后一组才加入）。
3. **追平才能晋升**：learner 未提交 `caught_up=true` 时，晋升步骤标记卡点并给出核对命令
   （`etcdctl endpoint status --cluster -w table`）。
4. **地址腾出**：新机的 `peer_url` 被占用时，先安排移除占用者再加入（复用旧机地址的常见场景）。

### 新机识别与 `new_member_id`

- 新机按 `new_peer_url` 在成员列表中识别；learner 持有者直接认作加入中的新机。
- 若持有者是**投票成员**，无状态快照无法区分“新机已直接加入”与“地址被无关成员占用”，
  一律按冲突处理（`blocked`），绝不误判“替换完成”。确认是新机时，在替换目标里提交
  `"new_member_id": "<该成员ID>"` 即可消除歧义。

### 重排（无状态设计）

服务不保存任何状态。执行了部分操作、或有成员掉线后，把 `etcdctl member list` /
`endpoint status` 看到的**最新现状**重新提交，即按现状重排余下步骤。典型流程见
`scripts/demo.sh` 或 `/docs` 中的 `replan-*` 示例。

## 测试

```bash
pip install -r requirements.txt pytest httpx
pytest            # 单元测试（含演练工具函数、表单校验、失败模型）
```

真实启动 etcd 3.6 的集成测试（演练端到端、恢复失败、续订压缩错误、探测写入）默认按
`DRILL_*` 或 `/usr/local/bin` 找二进制，找不到则整组跳过：

```bash
DRILL_ETCD_BIN=/path/etcd DRILL_ETCDCTL_BIN=/path/etcdctl DRILL_ETCDUTL_BIN=/path/etcdutl \
  pytest tests/test_drill_integration.py
```

## 项目结构

```
app/
  main.py            # FastAPI 入口、/docs 演示示例
  planner.py         # 换机纯逻辑：多数派判定、BFS 安全顺序搜索、卡点诊断
  service.py         # 把换机计划渲染成步骤 / etcdctl 命令 / 卡点说明
  schemas.py         # 换机请求 / 响应模型
  drill.py           # 快照恢复 / 旧 Watch 续订演练：隔离实例、恢复、压缩、两次 Watch、重读、清理
  drill_api.py       # 演练 API 路由、表单校验、样例快照端点
  sample_snapshot.py # 用本机 etcd 3.6 生成样例快照（app/data/sample-snapshot.db）
  schemas_drill.py   # 演练请求 / 响应模型
tests/               # 规划器单测 + API 测试 + 演练单元/集成测试
scripts/demo.sh      # 命令行换机流程演示
scripts/drill.sh     # 命令行快照恢复 / Watch 续订演练
```

## 演练的已知限制 / 待补项

- 压缩水位靠 `etcdutl snapshot restore --bump-revision --mark-compacted` 建立，会让演练实例的
  revision 比快照大 1（响应里 `restore_revision = snapshot.revision + 1`）。这是 etcd 语义
  决定的（`watch --rev=X` 在“已压缩到 X”时仍被接受），已在响应中显式回传，便于比对。
- `etcdutl snapshot status` 只读文件头，**不校验数据区完整性**；被改坏后部的快照会在
  `restore` 阶段以 sha256 校验失败暴露（`failed_phase=restore`），而不是 `prepare`。
- `key_prefix` 留空表示全库重读；响应里只回传前 50 个键的摘要与整体 SHA-256。
- 全量重读按 `key_prefix` 分页扫描；重读期间若实例被外部写入会因 revision 变化而失败
  （正常情况下演练实例不对外暴露，不会发生）。
- 并发上限为单进程 2 个演练；多副本部署时各自独立，不做全局限流。
- 未做鉴权；接口默认只应在内网或值班网段暴露（与预检服务一致）。

## 换机预检的已知限制 / 待补项

- `etcdctl` 命令未带 `--endpoints` / 证书参数，默认值班环境已配置好 `ETCDCTL_*` 环境变量。
- “追平”由提交方通过 `caught_up` 断言，服务不主动查询集群（保持无状态）；可后续接
  Prometheus / endpoint status 做自动核对。
- 集群里已存在与本次替换无关的 learner 时，只给出处置建议（晋升/移除），不代为编排进计划。
- 一次最多两组替换（与单 learner 约束匹配）；更大规模批量换机需分批提交。
- 成员离线/上线变化以提交的现状为准，规划不做跨步骤的故障注入推演。
