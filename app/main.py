"""etcd 换机预检服务（FastAPI）。

值班员提交当前成员现状 + 最多两组换机目标，接口返回：
  - 满足“每步前后在线投票成员过半”的安全操作顺序
  - 眼下可执行的 etcdctl 命令
  - 需要等待追平 / 找不到安全顺序时的卡点说明

服务无状态：执行了部分操作、或有成员掉线后，把最新现状重新提交即可重排余下步骤。
"""

from __future__ import annotations

from fastapi import Body, FastAPI, HTTPException
from fastapi.responses import RedirectResponse
from typing_extensions import Annotated

from .planner import Goal, MemberState
from .schemas import PrecheckRequest, PrecheckResponse
from .service import build_report

app = FastAPI(
    title="etcd 换机预检",
    description=(
        "为 Kubernetes 值班员规划 etcd 成员换机的安全操作顺序。\n\n"
        "**约束**：每步前后在线投票成员都须过半；同一时刻最多一个 learner，"
        "追平才能晋升；被占用的 peer URL 须先腾出再用。\n\n"
        "**用法**：提交当前成员现状与最多两组换机目标；执行部分操作或成员掉线后，"
        "把最新现状重新提交即可重排余下步骤。下方示例可直接 Try it out 演示。"
    ),
    version="1.0.0",
)

# ---------------------------------------------------------------------------
# /docs 演示示例
# ---------------------------------------------------------------------------

_BASE_MEMBERS = [
    {"id": "a111", "peer_url": "https://etcd-1:2380", "online": True, "is_learner": False},
    {"id": "b222", "peer_url": "https://etcd-2:2380", "online": True, "is_learner": False},
    {"id": "c333", "peer_url": "https://etcd-3:2380", "online": True, "is_learner": False},
]

EXAMPLES = {
    "single-replace": {
        "summary": "单机替换：先补 learner 再晋升，最后移除旧机",
        "value": {
            "members": _BASE_MEMBERS,
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                }
            ],
        },
    },
    "reuse-peer-url": {
        "summary": "复用旧机 peer URL：须先移除旧成员腾出地址",
        "value": {
            "members": _BASE_MEMBERS,
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1:2380",
                }
            ],
        },
    },
    "two-replacements": {
        "summary": "两组替换：同一时刻最多一个 learner，自动串行",
        "value": {
            "members": _BASE_MEMBERS,
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                },
                {
                    "old_member_id": "b222",
                    "new_name": "etcd-2-new",
                    "new_peer_url": "https://etcd-2-new:2380",
                },
            ],
        },
    },
    "waiting-catchup": {
        "summary": "等待追平：learner 已加入但未追平，说明卡点",
        "value": {
            "members": _BASE_MEMBERS
            + [
                {
                    "id": "d999",
                    "peer_url": "https://etcd-1-new:2380",
                    "online": True,
                    "is_learner": True,
                    "caught_up": False,
                }
            ],
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                }
            ],
        },
    },
    "replan-after-partial": {
        "summary": "部分执行后重排：learner 已追平，给出余下步骤",
        "value": {
            "members": _BASE_MEMBERS
            + [
                {
                    "id": "d999",
                    "peer_url": "https://etcd-1-new:2380",
                    "online": True,
                    "is_learner": True,
                    "caught_up": True,
                }
            ],
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                }
            ],
        },
    },
    "replan-member-down": {
        "summary": "成员掉线后重排：晋升新机补票，再移除旧机",
        "value": {
            "members": [
                {"id": "a111", "peer_url": "https://etcd-1:2380", "online": True, "is_learner": False},
                {"id": "b222", "peer_url": "https://etcd-2:2380", "online": True, "is_learner": False},
                {"id": "c333", "peer_url": "https://etcd-3:2380", "online": False, "is_learner": False},
                {
                    "id": "d999",
                    "peer_url": "https://etcd-1-new:2380",
                    "online": True,
                    "is_learner": True,
                    "caught_up": True,
                },
            ],
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                }
            ],
        },
    },
    "quorum-lost": {
        "summary": "多数派受损：找不到安全顺序并说明卡点",
        "value": {
            "members": [
                {"id": "a111", "peer_url": "https://etcd-1:2380", "online": True, "is_learner": False},
                {"id": "b222", "peer_url": "https://etcd-2:2380", "online": False, "is_learner": False},
                {"id": "c333", "peer_url": "https://etcd-3:2380", "online": False, "is_learner": False},
            ],
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                }
            ],
        },
    },
    "confirm-joined-voter": {
        "summary": "新机已直接加入：用 new_member_id 指认后重排",
        "value": {
            "members": _BASE_MEMBERS
            + [
                {
                    "id": "d999",
                    "peer_url": "https://etcd-1-new:2380",
                    "online": True,
                    "is_learner": False,
                }
            ],
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                    "new_member_id": "d999",
                }
            ],
        },
    },
}


# ---------------------------------------------------------------------------
# 路由
# ---------------------------------------------------------------------------


@app.get("/", include_in_schema=False)
def index() -> RedirectResponse:
    return RedirectResponse(url="/docs")


@app.get("/healthz", include_in_schema=False)
def healthz() -> dict:
    return {"status": "ok"}


@app.post("/v1/precheck", response_model=PrecheckResponse)
def precheck(
    payload: Annotated[
        PrecheckRequest,
        Body(openapi_examples=EXAMPLES),
    ],
) -> dict:
    """根据提交的现状，返回安全操作顺序与当前可执行的 etcdctl 命令。"""
    _validate(payload)

    members = [
        MemberState(
            id=m.id,
            peer_url=m.peer_url,
            online=m.online,
            is_learner=m.is_learner,
            caught_up=m.caught_up,
        )
        for m in payload.members
    ]
    goals = [
        Goal(
            old_member_id=r.old_member_id,
            new_name=r.new_name,
            new_peer_url=r.new_peer_url,
            new_member_id=r.new_member_id,
        )
        for r in payload.replacements
    ]
    return build_report(members, goals)


# ---------------------------------------------------------------------------
# 输入一致性校验（业务规则，返回 422）
# ---------------------------------------------------------------------------


def _validate(payload: PrecheckRequest) -> None:
    problems: list[str] = []

    member_ids = [m.id for m in payload.members]
    if len(member_ids) != len(set(member_ids)):
        problems.append("成员 ID 存在重复")

    peer_urls = [m.peer_url for m in payload.members]
    if len(peer_urls) != len(set(peer_urls)):
        problems.append("成员 peer URL 存在重复")

    old_ids = [r.old_member_id for r in payload.replacements]
    if len(old_ids) != len(set(old_ids)):
        problems.append("多组替换指向同一个旧成员 ID")

    new_urls = [r.new_peer_url for r in payload.replacements]
    if len(new_urls) != len(set(new_urls)):
        problems.append("多组替换使用了同一个新机 peer URL")

    new_names = [r.new_name for r in payload.replacements]
    if len(new_names) != len(set(new_names)):
        problems.append("多组替换使用了同一个新机名")

    id_set = set(member_ids)
    url_set = set(peer_urls)
    by_id = {m.id: m for m in payload.members}
    seen_new_ids: set[str] = set()
    for r in payload.replacements:
        # 旧成员已不在列表里时，新机必须已经加入（否则这组目标与现状对不上）。
        if (
            r.old_member_id not in id_set
            and r.new_peer_url not in url_set
            and (r.new_member_id is None or r.new_member_id not in id_set)
        ):
            problems.append(
                f"替换目标对不上现状：旧成员 {r.old_member_id} 不在成员列表中，"
                f"且新机 {r.new_name}（{r.new_peer_url}）也未加入；"
                "请核对旧成员 ID 或补上已移除旧成员、待加入新机的中间状态"
            )
        if r.new_member_id is not None:
            if r.new_member_id == r.old_member_id:
                problems.append(f"替换目标 {r.new_name}：new_member_id 不能与旧成员 ID 相同")
            elif r.new_member_id not in id_set:
                problems.append(
                    f"替换目标 {r.new_name}：new_member_id {r.new_member_id} 不在成员列表中"
                )
            elif by_id[r.new_member_id].peer_url != r.new_peer_url:
                problems.append(
                    f"替换目标 {r.new_name}：new_member_id {r.new_member_id} 的 peer URL "
                    f"（{by_id[r.new_member_id].peer_url}）与 new_peer_url 不一致"
                )
            if r.new_member_id in seen_new_ids:
                problems.append("多组替换指认了同一个 new_member_id")
            seen_new_ids.add(r.new_member_id)

    if problems:
        raise HTTPException(status_code=422, detail=problems)
