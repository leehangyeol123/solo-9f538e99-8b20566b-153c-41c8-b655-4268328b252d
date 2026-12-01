"""API 请求 / 响应模型（Pydantic v2）。"""

from __future__ import annotations

from typing import Literal, Optional

from pydantic import BaseModel, Field


class Member(BaseModel):
    """集群当前成员现状。"""

    id: str = Field(min_length=1, description="成员 ID（etcd 十六进制 ID 原样填写）")
    peer_url: str = Field(min_length=1, description="成员 peer URL，如 https://etcd-1:2380")
    online: bool = Field(default=True, description="当前是否在线")
    is_learner: bool = Field(default=False, description="是否为 learner")
    caught_up: Optional[bool] = Field(
        default=None,
        description="learner 是否已追平（raft index 与 leader 一致）；仅 learner 需要填写",
    )


class Replacement(BaseModel):
    """一组换机目标：旧成员 → 已连通的新机。"""

    old_member_id: str = Field(min_length=1, description="要替换下线的旧成员 ID")
    new_name: str = Field(min_length=1, description="新机成员名（已连通、待加入）")
    new_peer_url: str = Field(min_length=1, description="新机 peer URL；复用旧地址时填旧成员的 URL")
    new_member_id: Optional[str] = Field(
        default=None,
        description=(
            "新机已加入集群时的成员 ID（可选）。旧成员仍在、且新 peer URL 已被一个"
            "投票成员占用时，用于显式指认该成员就是新机，消除歧义"
        ),
    )


class PrecheckRequest(BaseModel):
    members: list[Member] = Field(min_length=1, description="当前全部成员现状")
    replacements: list[Replacement] = Field(
        min_length=1,
        max_length=2,
        description="换机目标，最多两组（受单 learner 限制，两组会串行加入）",
    )


class QuorumInfo(BaseModel):
    voters: int = Field(description="投票成员总数")
    online_voters: int = Field(description="在线投票成员数")
    required_online: int = Field(description="多数派要求的最少在线投票成员数")
    ok: bool = Field(description="当前是否满足多数派")


class Step(BaseModel):
    order: int
    action: Literal["member_remove", "member_add_learner", "member_promote"]
    description: str = Field(description="这一步做什么、为什么安全")
    command: str = Field(description="对应的 etcdctl 命令")
    executable_now: bool = Field(description="按提交的现状，此刻是否可执行")
    blockers: list[str] = Field(default_factory=list, description="该步骤的卡点说明")


class PrecheckResponse(BaseModel):
    status: Literal["ready", "waiting", "blocked"] = Field(
        description="ready=有当前可执行步骤；waiting=有计划但需等追平；blocked=找不到安全顺序"
    )
    summary: str
    quorum: QuorumInfo
    steps: list[Step]
    executable_commands: list[str] = Field(description="眼下可执行的 etcdctl 命令")
    blockers: list[str] = Field(description="卡点说明（等待追平 / 无法安全推进的原因）")
    warnings: list[str] = Field(description="需要留意但不阻塞的情况")
