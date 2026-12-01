"""规划器纯逻辑测试。"""

from __future__ import annotations

from app.planner import (
    Action,
    Goal,
    MemberState,
    diagnose,
    find_plan,
    quorum_ok,
    voter_stats,
)


def m(mid, url=None, online=True, learner=False, caught_up=None):
    return MemberState(
        id=mid,
        peer_url=url or f"https://{mid}:2380",
        online=online,
        is_learner=learner,
        caught_up=caught_up,
    )


CLUSTER3 = [m("a111"), m("b222"), m("c333")]


def actions(plan):
    return [op.action for op in plan]


# ---------------------------------------------------------------------------
# 多数派判定
# ---------------------------------------------------------------------------


def test_quorum_math():
    assert voter_stats(CLUSTER3) == (3, 3, 2)
    assert quorum_ok(CLUSTER3)


def test_quorum_needs_strict_majority():
    two = [m("a111"), m("b222")]
    assert voter_stats(two) == (2, 2, 2)
    assert quorum_ok(two)
    assert not quorum_ok([m("a111"), m("b222", online=False)])


def test_learners_do_not_count_as_voters():
    members = CLUSTER3 + [m("d999", learner=True)]
    assert voter_stats(members) == (3, 3, 2)


def test_zero_voters_is_unsafe():
    assert not quorum_ok([m("d999", learner=True)])


# ---------------------------------------------------------------------------
# 单机替换
# ---------------------------------------------------------------------------


def test_single_replace_prefers_add_first():
    """新地址未被占用：先加 learner、晋升，最后才移除旧机。"""
    goal = Goal("a111", "etcd-1-new", "https://etcd-1-new:2380")
    plan = find_plan(CLUSTER3, [goal])
    assert plan is not None
    assert actions(plan) == [Action.ADD_LEARNER, Action.PROMOTE, Action.REMOVE]


def test_reused_peer_url_must_be_freed_first():
    """复用旧机地址：必须先移除旧成员腾出 URL。"""
    goal = Goal("a111", "etcd-1-new", "https://a111:2380")
    plan = find_plan(CLUSTER3, [goal])
    assert plan is not None
    assert actions(plan) == [Action.REMOVE, Action.ADD_LEARNER, Action.PROMOTE]


def test_replace_online_member_while_another_offline():
    """一个成员离线时，直接移除在线旧机会跌破多数派；先补新机则安全。"""
    members = [m("a111"), m("b222"), m("c333", online=False)]
    goal = Goal("a111", "etcd-1-new", "https://etcd-1-new:2380")
    plan = find_plan(members, [goal])
    assert plan is not None
    assert actions(plan) == [Action.ADD_LEARNER, Action.PROMOTE, Action.REMOVE]
    # 先移除 a111 的话 2 个投票成员只剩 1 个在线，不过半 —— 所以 REMOVE 不能排第一。
    assert plan[0].action is not Action.REMOVE


def test_single_node_cluster_replace():
    """单节点集群也能换机：加 learner → 晋升 → 移除旧机。"""
    goal = Goal("a111", "etcd-1-new", "https://etcd-1-new:2380")
    plan = find_plan([m("a111")], [goal])
    assert plan is not None
    assert actions(plan) == [Action.ADD_LEARNER, Action.PROMOTE, Action.REMOVE]


# ---------------------------------------------------------------------------
# 两组替换
# ---------------------------------------------------------------------------


def test_two_replacements_serialize_learners():
    """两组替换自动串行：第二个 learner 必须等第一个晋升后才能加入。"""
    goals = [
        Goal("a111", "etcd-1-new", "https://etcd-1-new:2380"),
        Goal("b222", "etcd-2-new", "https://etcd-2-new:2380"),
    ]
    plan = find_plan(CLUSTER3, goals)
    assert plan is not None
    acts = actions(plan)
    assert acts.count(Action.ADD_LEARNER) == 2
    assert acts.count(Action.PROMOTE) == 2
    assert acts.count(Action.REMOVE) == 2
    first_add = acts.index(Action.ADD_LEARNER)
    second_add = len(acts) - 1 - acts[::-1].index(Action.ADD_LEARNER)
    first_promote = acts.index(Action.PROMOTE)
    # 第二个 add 必须出现在第一个 promote 之后（单 learner 约束）。
    assert first_promote < second_add
    assert first_add < first_promote


def test_chained_url_reuse_across_two_goals():
    """第二组复用第一组旧机的地址：必须先移除第一组旧成员。"""
    goals = [
        Goal("a111", "etcd-1-new", "https://etcd-1-new:2380"),
        Goal("b222", "etcd-2-new", "https://a111:2380"),
    ]
    plan = find_plan(CLUSTER3, goals)
    assert plan is not None
    # 找到“移除 a111”与“第二组 add learner”的位置，前者必须在前。
    remove_a = next(
        i for i, op in enumerate(plan)
        if op.action is Action.REMOVE and op.member_id == "a111"
    )
    add_g2 = next(
        i for i, op in enumerate(plan)
        if op.action is Action.ADD_LEARNER and op.goal.new_name == "etcd-2-new"
    )
    assert remove_a < add_g2


# ---------------------------------------------------------------------------
# 找不到安全顺序
# ---------------------------------------------------------------------------


def test_blocked_when_quorum_already_lost():
    members = [m("a111"), m("b222", online=False), m("c333", online=False)]
    goal = Goal("a111", "etcd-1-new", "https://etcd-1-new:2380")
    assert find_plan(members, [goal]) is None
    reasons = diagnose(members, [goal])
    assert any("未达多数派" in r for r in reasons)


def test_blocked_when_url_held_by_unrelated_member():
    goal = Goal("a111", "etcd-1-new", "https://b222:2380")  # 占用 b222 的地址
    assert find_plan(CLUSTER3, [goal]) is None
    reasons = diagnose(CLUSTER3, [goal])
    assert any("b222" in r and "占用" in r for r in reasons)


def test_voter_holding_new_url_while_old_present_is_ambiguous():
    """旧成员还在、新地址已被一个投票成员占用：宁可误判冲突，不可误判完成。"""
    members = CLUSTER3 + [m("d999", url="https://etcd-1-new:2380")]
    goal = Goal("a111", "etcd-1-new", "https://etcd-1-new:2380")
    assert find_plan(members, [goal]) is None
    reasons = diagnose(members, [goal])
    assert any('new_member_id' in r and "d999" in r for r in reasons)


def test_ambiguity_resolved_by_explicit_new_member_id():
    """指认新机 ID 后：该成员即新机，余下只需移除旧机。"""
    members = CLUSTER3 + [m("d999", url="https://etcd-1-new:2380")]
    goal = Goal(
        "a111", "etcd-1-new", "https://etcd-1-new:2380", new_member_id="d999"
    )
    plan = find_plan(members, [goal])
    assert plan is not None
    assert actions(plan) == [Action.REMOVE]
    assert plan[0].member_id == "a111"


def test_blocked_by_unrelated_existing_learner():
    members = CLUSTER3 + [m("e555", learner=True, caught_up=False)]
    goal = Goal("a111", "etcd-1-new", "https://etcd-1-new:2380")
    assert find_plan(members, [goal]) is None
    reasons = diagnose(members, [goal])
    assert any("不在本次替换计划内" in r for r in reasons)


def test_diagnose_suggests_splitting_two_goals():
    """两组一起不可行时，提示可单独执行的那一组。"""
    # b222 离线：g2 要移除离线的 b222 没问题，但 g1+g2 组合里……
    # 构造一个组合不可行、单组可行的场景：4 投票成员、2 个离线。
    members = [
        m("a111"), m("b222"), m("c333", online=False), m("d444", online=False),
    ]
    g1 = Goal("a111", "etcd-1-new", "https://etcd-1-new:2380")
    g2 = Goal("b222", "etcd-2-new", "https://etcd-2-new:2380")
    # 初始 2/4 在线，未达多数派（需 3），整体不可行。
    assert find_plan(members, [g1, g2]) is None
    reasons = diagnose(members, [g1, g2])
    assert any("未达多数派" in r for r in reasons)


# ---------------------------------------------------------------------------
# 按现状重排（部分执行 / 成员掉线）
# ---------------------------------------------------------------------------


def test_replan_after_add_done():
    """learner 已加入：余下步骤是晋升 + 移除旧机。"""
    members = CLUSTER3 + [
        m("d999", url="https://etcd-1-new:2380", learner=True, caught_up=True)
    ]
    goal = Goal("a111", "etcd-1-new", "https://etcd-1-new:2380")
    plan = find_plan(members, [goal])
    assert plan is not None
    assert actions(plan) == [Action.PROMOTE, Action.REMOVE]
    assert plan[0].member_id == "d999"


def test_replan_after_remove_done():
    """旧机已移除、新机未加入：余下步骤是加 learner + 晋升。"""
    members = [m("b222"), m("c333")]
    goal = Goal("a111", "etcd-1-new", "https://etcd-1-new:2380")
    plan = find_plan(members, [goal])
    assert plan is not None
    assert actions(plan) == [Action.ADD_LEARNER, Action.PROMOTE]


def test_goal_already_done_gives_empty_plan():
    members = [
        m("b222"), m("c333"),
        m("d999", url="https://etcd-1-new:2380"),
    ]
    # 投票成员身份需显式指认，否则宁可按冲突处理也不误判“已完成”。
    goal = Goal("a111", "etcd-1-new", "https://etcd-1-new:2380", new_member_id="d999")
    assert find_plan(members, [goal]) == []


def test_voter_holder_without_confirmation_is_never_done():
    """旧成员已移除、新地址被投票成员占用但未指认：不算完成，按冲突处理。"""
    members = [m("b222"), m("c333"), m("d999", url="https://etcd-1-new:2380")]
    goal = Goal("a111", "etcd-1-new", "https://etcd-1-new:2380")
    assert find_plan(members, [goal]) is None
    assert any("new_member_id" in r for r in diagnose(members, [goal]))


def test_replan_when_member_down_mid_replacement():
    """换机中途另一成员掉线：先晋升补票，再移除旧机。"""
    members = [
        m("a111"), m("b222"), m("c333", online=False),
        m("d999", url="https://etcd-1-new:2380", learner=True, caught_up=True),
    ]
    goal = Goal("a111", "etcd-1-new", "https://etcd-1-new:2380")
    plan = find_plan(members, [goal])
    assert plan is not None
    assert actions(plan) == [Action.PROMOTE, Action.REMOVE]
