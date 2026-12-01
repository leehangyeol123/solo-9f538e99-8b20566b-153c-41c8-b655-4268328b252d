"""把规划结果渲染成值班员可直接使用的步骤、命令与卡点说明。"""

from __future__ import annotations

from typing import Sequence

from .planner import (
    Action,
    Goal,
    MemberState,
    Op,
    diagnose,
    find_plan,
    quorum_ok,
    voter_stats,
)

# learner 追平核对的常用命令，统一放在卡点说明里。
CATCHUP_CHECK_CMD = "etcdctl endpoint status --cluster -w table"
NEW_ID_PLACEHOLDER = "<NEW_MEMBER_ID>"


def build_report(
    members: Sequence[MemberState], goals: Sequence[Goal]
) -> dict:
    """根据提交的现状生成完整预检报告（dict，由 API 层序列化）。"""
    total, online, required = voter_stats(members)
    quorum = {
        "voters": total,
        "online_voters": online,
        "required_online": required,
        "ok": online >= required and total > 0,
    }

    warnings = _collect_warnings(members)
    plan = find_plan(members, goals)

    if plan is None:
        blockers = diagnose(members, goals)
        return {
            "status": "blocked",
            "summary": "找不到满足多数派约束的安全顺序",
            "quorum": quorum,
            "steps": [],
            "executable_commands": [],
            "blockers": blockers,
            "warnings": warnings,
        }

    steps = _render_steps(plan, members)
    executable_commands = [s["command"] for s in steps if s["executable_now"] and s["command"]]
    blockers = [b for s in steps for b in s["blockers"]]

    if not steps:
        status, summary = "ready", "所有替换目标已达成，无需操作"
    elif executable_commands:
        status = "ready"
        summary = (
            f"找到安全顺序，共 {len(steps)} 步；当前可执行 {len(executable_commands)} 步"
            + ("；后续步骤存在卡点，详见 blockers" if blockers else "")
        )
    else:
        status = "waiting"
        summary = "已有安全顺序，但下一步需等待 learner 追平，见 blockers"

    return {
        "status": status,
        "summary": summary,
        "quorum": quorum,
        "steps": steps,
        "executable_commands": executable_commands,
        "blockers": blockers,
        "warnings": warnings,
    }


# ---------------------------------------------------------------------------
# 内部实现
# ---------------------------------------------------------------------------


def _collect_warnings(members: Sequence[MemberState]) -> list[str]:
    warnings: list[str] = []
    for m in members:
        if not m.online:
            warnings.append(f"成员 {m.id}（{m.peer_url}）当前离线")
    learners = [m for m in members if m.is_learner]
    if len(learners) > 1:
        warnings.append(
            "提交的状态中存在 "
            f"{len(learners)} 个 learner（{', '.join(m.id for m in learners)}），"
            "超出 etcd 同一时刻最多一个 learner 的限制，请核对现状"
        )
    return warnings


def _render_steps(plan: Sequence[Op], members: Sequence[MemberState]) -> list[dict]:
    steps: list[dict] = []
    prefix_ok = True  # 前面的步骤是否都可立即执行

    for idx, op in enumerate(plan, start=1):
        description, command = _describe(op, members)
        # “眼下可执行”按提交的现状逐步判定：只要前面任何一步现在不能执行，
        # 后续步骤就都不算眼下可执行（需先完成前置步骤后重新提交确认）。
        blockers = _runtime_blockers(op, members) if prefix_ok else []
        executable_now = prefix_ok and not blockers
        if blockers:
            prefix_ok = False
        steps.append(
            {
                "order": idx,
                "action": op.action.value,
                "description": description,
                "command": command,
                "executable_now": executable_now,
                "blockers": blockers,
            }
        )
    return steps


def _describe(op: Op, members: Sequence[MemberState]) -> tuple[str, str]:
    goal: Goal = op.goal
    by_id = {m.id: m for m in members}

    if op.action is Action.REMOVE:
        m = by_id.get(op.member_id or "")
        url = m.peer_url if m else "?"
        desc = f"移除旧成员 {op.member_id}（{url}）"
        if m and m.online:
            desc += "；该成员当前在线，移除后请停止旧机 etcd 进程并清理其数据目录"
        elif m and not m.online:
            desc += "；该成员当前离线"
        return desc, f"etcdctl member remove {op.member_id}"

    if op.action is Action.ADD_LEARNER:
        desc = (
            f"以 learner 身份加入新机 {goal.new_name}（{goal.new_peer_url}）；"
            "learner 不参与投票，此步不改变多数派。执行后从输出记录新成员 ID"
        )
        return desc, (
            f"etcdctl member add {goal.new_name} --peer-urls={goal.new_peer_url} --learner"
        )

    # PROMOTE
    target = op.member_id or ""
    if target in by_id:
        shown_id, note = target, ""
    else:
        shown_id = NEW_ID_PLACEHOLDER
        note = "；成员 ID 取 member add 输出中的 Member ID"
    desc = (
        f"确认 learner 已追平后，将新机 {goal.new_name} 晋升为投票成员{note}"
    )
    return desc, f"etcdctl member promote {shown_id}"


def _runtime_blockers(op: Op, members: Sequence[MemberState]) -> list[str]:
    """按提交的现状检查该步骤此刻是否可执行；返回卡点列表（空 = 可执行）。

    覆盖规划时的全部前置条件：多数派、单 learner、地址腾出、追平。
    """
    goal = op.goal
    by_id = {m.id: m for m in members}

    if op.action is Action.REMOVE:
        target = by_id.get(op.member_id or "")
        if target is None:
            return [f"成员 {op.member_id} 已不在成员列表中，请重新提交最新现状"]
        after = [m for m in members if m.id != op.member_id]
        if not quorum_ok(after):
            total, online, required = voter_stats(after)
            return [
                f"现在移除会使在线投票成员跌破多数派（移除后 {online}/{total}，"
                f"需 ≥{required}）；请先完成前面的步骤补足投票成员"
            ]
        return []

    if op.action is Action.ADD_LEARNER:
        blockers: list[str] = []
        holder = next((m for m in members if m.peer_url == goal.new_peer_url), None)
        if holder is not None:
            blockers.append(
                f"peer URL {goal.new_peer_url} 仍被成员 {holder.id} 占用，"
                "需先完成前面的移除步骤腾出地址"
            )
        learners = [m for m in members if m.is_learner]
        if learners:
            blockers.append(
                f"集群当前已有 learner（{', '.join(m.id for m in learners)}），"
                "同一时刻最多一个 learner，需先完成其晋升"
            )
        return blockers

    # PROMOTE
    m = by_id.get(op.member_id or "")
    if m is None:
        # 新机由本计划加入，追平情况只有执行后才知道。
        return [
            f"新机 {goal.new_name} 加入后需等待追平：用 `{CATCHUP_CHECK_CMD}` "
            "对比其 raft index 与 leader 一致后再晋升；"
            "追平后把最新成员现状重新提交本接口，获取后续可执行命令"
        ]
    if not m.is_learner:
        return [f"成员 {m.id} 已不是 learner，请重新提交最新现状"]
    if m.caught_up is True:
        return []
    if m.caught_up is False:
        return [
            f"learner {m.id}（{goal.new_name}）尚未追平；"
            f"用 `{CATCHUP_CHECK_CMD}` 确认 raft index 追平后再执行晋升"
        ]
    return [
        f"未提交 learner {m.id}（{goal.new_name}）的追平状态（caught_up）；"
        f"用 `{CATCHUP_CHECK_CMD}` 确认追平后，带 caught_up=true 重新提交"
    ]
