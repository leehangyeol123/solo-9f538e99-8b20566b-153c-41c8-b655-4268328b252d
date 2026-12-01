"""etcd 换机安全顺序规划器（纯逻辑，不依赖 FastAPI）。

输入：当前成员现状 + 最多两组替换目标（旧成员 ID → 新机名 / 新 peer URL）。
输出：在“每步前后在线投票成员都过半”约束下的安全操作序列。

规划只关心三类操作：
  - member_remove        移除旧成员
  - member_add_learner   以 learner 身份加入新机（不影响多数派）
  - member_promote       learner 追平后晋升为投票成员

learner 是否追平属于运行时状态，规划器把它当作“可计划、但执行前需确认”的步骤，
在渲染阶段标注卡点，而不是在搜索阶段阻塞。
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from enum import Enum
from typing import Optional, Sequence

# 每个目标最多 3 步（remove / add / promote），两组即 6 步，留一点余量。
MAX_PLAN_DEPTH = 8


class Action(str, Enum):
    REMOVE = "member_remove"
    ADD_LEARNER = "member_add_learner"
    PROMOTE = "member_promote"


@dataclass(frozen=True)
class MemberState:
    """集群内某一成员的规划视图。"""

    id: str
    peer_url: str
    online: bool
    is_learner: bool
    caught_up: Optional[bool]  # 仅 learner 有意义；None 表示未提交
    name: Optional[str] = None  # 展示用名称（新机）
    synthetic: bool = False  # True 表示计划确认的新机（由计划加入或晋升）


@dataclass(frozen=True)
class Goal:
    """一组替换目标：旧成员 ID → 新机名 / 新 peer URL。

    new_member_id：新机已加入集群时的成员 ID（可选）。旧成员仍在、而占用
    新 peer URL 的是一个投票成员时，无法断定它是“新机”还是“地址被占”，
    默认按冲突处理；提交方可传 new_member_id 显式指认新机。
    """

    old_member_id: str
    new_name: str
    new_peer_url: str
    new_member_id: Optional[str] = None


@dataclass(frozen=True)
class Op:
    action: Action
    goal: Goal
    member_id: Optional[str] = None  # remove / promote 的目标成员 ID


# ---------------------------------------------------------------------------
# 多数派判定
# ---------------------------------------------------------------------------


def voter_stats(members: Sequence[MemberState]) -> tuple[int, int, int]:
    """返回 (投票成员总数, 在线投票成员数, 多数派要求的最少在线数)。"""
    voters = [m for m in members if not m.is_learner]
    online = [m for m in voters if m.online]
    required = len(voters) // 2 + 1
    return len(voters), len(online), required


def quorum_ok(members: Sequence[MemberState]) -> bool:
    """在线投票成员是否过半（严格多数）。空投票组视为不安全。"""
    total, online, required = voter_stats(members)
    return total > 0 and online >= required


# ---------------------------------------------------------------------------
# 目标进度推导
# ---------------------------------------------------------------------------


def _find_new_member(
    members: Sequence[MemberState], goal: Goal
) -> Optional[MemberState]:
    """识别“新机是否已加入”。

    - 提交 new_member_id 时按 ID 精确匹配；
    - 否则按 peer URL 匹配：learner 直接认作新机（无关 learner 会在诊断里
      单独提示）；投票成员不认——它可能是新机，也可能是无关成员占用了地址，
      无状态快照无法区分，宁可按冲突处理也不误判“替换完成”。
    """
    if goal.new_member_id is not None:
        return next((m for m in members if m.id == goal.new_member_id), None)
    for m in members:
        if m.peer_url == goal.new_peer_url and m.id != goal.old_member_id:
            # 计划自己加入的新机（synthetic）与 learner 都可确认是新机；
            # 其他投票成员持有者身份有歧义，不认。
            return m if (m.synthetic or m.is_learner) else None
    return None


def _find_old_member(
    members: Sequence[MemberState], goal: Goal
) -> Optional[MemberState]:
    for m in members:
        if m.id == goal.old_member_id:
            return m
    return None


def goal_done(members: Sequence[MemberState], goal: Goal) -> bool:
    """旧成员已移除，且新机已是投票成员。"""
    new = _find_new_member(members, goal)
    return _find_old_member(members, goal) is None and new is not None and not new.is_learner


def _applicable_ops(members: Sequence[MemberState], goal: Goal) -> list[Op]:
    """当前状态下该目标可执行的下一步操作（含前置约束，不含多数派检查）。

    顺序即偏好：优先补容量（add），其次晋升（promote），最后才移除（remove），
    让集群在换机过程中尽量保持更多投票成员。
    """
    ops: list[Op] = []
    old = _find_old_member(members, goal)
    new = _find_new_member(members, goal)

    if new is None:
        learner_count = sum(1 for m in members if m.is_learner)
        url_in_use = any(m.peer_url == goal.new_peer_url for m in members)
        # 同一时刻最多一个 learner；被占用的 peer URL 必须先腾出。
        if learner_count == 0 and not url_in_use:
            ops.append(Op(Action.ADD_LEARNER, goal))
    elif new.is_learner:
        ops.append(Op(Action.PROMOTE, goal, member_id=new.id))

    if old is not None:
        ops.append(Op(Action.REMOVE, goal, member_id=old.id))

    return ops


# ---------------------------------------------------------------------------
# 状态转移
# ---------------------------------------------------------------------------

_SYNTHETIC_PREFIX = "__new__"


def _synthetic_id(goal: Goal) -> str:
    return f"{_SYNTHETIC_PREFIX}{goal.new_name}"


def _apply(members: Sequence[MemberState], op: Op) -> tuple[MemberState, ...]:
    if op.action is Action.REMOVE:
        return tuple(m for m in members if m.id != op.member_id)
    if op.action is Action.ADD_LEARNER:
        learner = MemberState(
            id=_synthetic_id(op.goal),
            peer_url=op.goal.new_peer_url,
            online=True,  # 提交的新机“已连通”
            is_learner=True,
            caught_up=None,
            name=op.goal.new_name,
            synthetic=True,
        )
        return tuple(members) + (learner,)
    # PROMOTE：晋升后该成员变为投票成员，打上 synthetic 标记表示
    # “本计划确认的新机”，后续状态匹配不受投票成员歧义规则影响。
    return tuple(
        MemberState(
            id=m.id,
            peer_url=m.peer_url,
            online=m.online,
            is_learner=False if m.id == op.member_id else m.is_learner,
            caught_up=None if m.id == op.member_id else m.caught_up,
            name=m.name,
            synthetic=True if m.id == op.member_id else m.synthetic,
        )
        for m in members
    )


def _canon(members: Sequence[MemberState]) -> tuple:
    """搜索去重用的状态指纹（caught_up 不影响规划，不参与指纹）。"""
    return tuple(
        sorted((m.id, m.peer_url, m.online, m.is_learner, m.synthetic) for m in members)
    )


# ---------------------------------------------------------------------------
# 搜索安全顺序（BFS，最短优先；同长度偏好先补容量）
# ---------------------------------------------------------------------------


def find_plan(
    members: Sequence[MemberState], goals: Sequence[Goal]
) -> Optional[list[Op]]:
    """返回满足多数派约束的操作序列；找不到返回 None。"""
    start = tuple(members)
    if not quorum_ok(start):
        return None
    if all(goal_done(start, g) for g in goals):
        return []

    visited = {_canon(start)}
    queue: deque[tuple[tuple[MemberState, ...], list[Op]]] = deque([(start, [])])

    while queue:
        state, path = queue.popleft()
        if len(path) >= MAX_PLAN_DEPTH:
            continue
        for goal in goals:
            if goal_done(state, goal):
                continue
            for op in _applicable_ops(state, goal):
                nxt = _apply(state, op)
                if not quorum_ok(nxt):
                    continue  # 每步之后在线投票成员必须过半
                key = _canon(nxt)
                if key in visited:
                    continue
                npath = path + [op]
                if all(goal_done(nxt, g) for g in goals):
                    return npath
                visited.add(key)
                queue.append((nxt, npath))
    return None


# ---------------------------------------------------------------------------
# 找不到安全顺序时的卡点诊断
# ---------------------------------------------------------------------------


def diagnose(
    members: Sequence[MemberState], goals: Sequence[Goal]
) -> list[str]:
    """给出找不到安全顺序的具体原因（面向值班员的中文说明）。"""
    reasons: list[str] = []
    total, online, required = voter_stats(members)

    if online < required:
        reasons.append(
            f"当前在线投票成员 {online}/{total}，未达多数派（至少 {required} 个在线）；"
            "每步前后都必须过半，请先恢复离线成员再换机"
        )

    planned_removals = {g.old_member_id for g in goals}
    for g in goals:
        holder = next(
            (m for m in members if m.peer_url == g.new_peer_url), None
        )
        if (
            holder is not None
            and not holder.is_learner  # learner 持有者即加入中的新机，不算冲突
            and holder.id != g.old_member_id
            and holder.id not in planned_removals
            and holder.id != g.new_member_id
        ):
            reasons.append(
                f"新机 {g.new_name} 的 peer URL {g.new_peer_url} 被投票成员 "
                f"{holder.id} 占用，无法确认它就是已加入的新机（若是，请在替换目标中提交 "
                f'"new_member_id": "{holder.id}" 指认）；若该成员与新机无关，'
                "需先将其移出集群腾出地址"
            )

    goal_urls = {g.new_peer_url for g in goals}
    for m in members:
        if m.is_learner and m.peer_url not in goal_urls:
            advice = (
                f"已追平可先晋升：etcdctl member promote {m.id}"
                if m.caught_up
                else f"待其追平后晋升（etcdctl member promote {m.id}），或直接移除：etcdctl member remove {m.id}"
            )
            reasons.append(
                f"集群已存在 learner 成员 {m.id}（不在本次替换计划内），"
                f"同一时刻最多一个 learner；{advice}"
            )

    if not reasons:
        reasons.append(
            f"在保持每步前后在线投票成员过半（当前 {online}/{total}，需 ≥{required}）"
            "的前提下找不到安全顺序；可先恢复离线成员，或把两组替换拆成单次提交"
        )
    elif len(goals) > 1:
        for i, g in enumerate(goals):
            if find_plan(members, [g]) is not None:
                reasons.append(
                    f"提示：单独执行第 {i + 1} 组替换"
                    f"（{g.old_member_id} → {g.new_name}）存在安全顺序，可拆分提交"
                )
    return reasons
