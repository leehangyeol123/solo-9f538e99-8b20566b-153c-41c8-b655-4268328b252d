"""API 层测试（FastAPI TestClient）。"""

from __future__ import annotations

from fastapi.testclient import TestClient

from app.main import EXAMPLES, app

client = TestClient(app)

BASE_MEMBERS = [
    {"id": "a111", "peer_url": "https://etcd-1:2380", "online": True, "is_learner": False},
    {"id": "b222", "peer_url": "https://etcd-2:2380", "online": True, "is_learner": False},
    {"id": "c333", "peer_url": "https://etcd-3:2380", "online": True, "is_learner": False},
]


def post(payload):
    resp = client.post("/v1/precheck", json=payload)
    assert resp.status_code == 200, resp.text
    return resp.json()


# ---------------------------------------------------------------------------
# 基础路由
# ---------------------------------------------------------------------------


def test_root_redirects_to_docs():
    resp = client.get("/", follow_redirects=False)
    assert resp.status_code in (302, 307)
    assert resp.headers["location"] == "/docs"


def test_healthz():
    assert client.get("/healthz").json() == {"status": "ok"}


def test_docs_page_served():
    resp = client.get("/docs")
    assert resp.status_code == 200
    assert "swagger" in resp.text.lower()


def test_openapi_examples_present():
    spec = client.get("/openapi.json").json()
    examples = spec["paths"]["/v1/precheck"]["post"]["requestBody"]["content"][
        "application/json"
    ]["examples"]
    assert set(examples) == set(EXAMPLES)


# ---------------------------------------------------------------------------
# 正常流程
# ---------------------------------------------------------------------------


def test_single_replace_flow():
    body = post(
        {
            "members": BASE_MEMBERS,
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                }
            ],
        }
    )
    assert body["status"] == "ready"
    assert body["quorum"] == {
        "voters": 3,
        "online_voters": 3,
        "required_online": 2,
        "ok": True,
    }
    actions = [s["action"] for s in body["steps"]]
    assert actions == ["member_add_learner", "member_promote", "member_remove"]
    # 第一步可执行；晋升需等追平；移除排在晋升之后。
    assert body["steps"][0]["executable_now"] is True
    assert body["steps"][1]["executable_now"] is False
    assert body["steps"][1]["blockers"]
    assert body["steps"][2]["executable_now"] is False
    assert body["executable_commands"] == [
        "etcdctl member add etcd-1-new --peer-urls=https://etcd-1-new:2380 --learner"
    ]
    # 晋升命令使用占位符，提示取 member add 的输出。
    assert "<NEW_MEMBER_ID>" in body["steps"][1]["command"]


def test_reuse_peer_url_frees_first():
    body = post(
        {
            "members": BASE_MEMBERS,
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1:2380",
                }
            ],
        }
    )
    actions = [s["action"] for s in body["steps"]]
    assert actions == ["member_remove", "member_add_learner", "member_promote"]
    assert body["steps"][0]["command"] == "etcdctl member remove a111"
    # 地址腾出前，加入步骤不算眼下可执行。
    assert body["executable_commands"] == ["etcdctl member remove a111"]
    assert body["steps"][1]["executable_now"] is False
    assert any("腾出地址" in b for b in body["steps"][1]["blockers"])


def test_replan_member_down_only_promote_is_safe_now():
    """换机中途有成员掉线：先晋升补票；此刻直接移除旧机会跌破多数派，不可执行。"""
    members = [dict(m) for m in BASE_MEMBERS] + [
        {
            "id": "d999",
            "peer_url": "https://etcd-1-new:2380",
            "online": True,
            "is_learner": True,
            "caught_up": True,
        }
    ]
    members[2]["online"] = False  # c333 掉线
    body = post(
        {
            "members": members,
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                }
            ],
        }
    )
    assert body["status"] == "ready"
    assert [s["action"] for s in body["steps"]] == ["member_promote", "member_remove"]
    assert body["executable_commands"] == ["etcdctl member promote d999"]
    remove_step = body["steps"][1]
    assert remove_step["executable_now"] is False
    assert any("跌破多数派" in b for b in remove_step["blockers"])


def test_two_replacements_serialized():
    body = post(
        {
            "members": BASE_MEMBERS,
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
        }
    )
    assert body["status"] == "ready"
    actions = [s["action"] for s in body["steps"]]
    assert len(actions) == 6
    # 只有第一步（第一个 learner 加入）当前可执行。
    assert [s["executable_now"] for s in body["steps"]] == [True, False, False, False, False, False]
    assert len(body["executable_commands"]) == 1


# ---------------------------------------------------------------------------
# 卡点：等待追平 / 找不到安全顺序
# ---------------------------------------------------------------------------


def test_waiting_for_catchup():
    members = BASE_MEMBERS + [
        {
            "id": "d999",
            "peer_url": "https://etcd-1-new:2380",
            "online": True,
            "is_learner": True,
            "caught_up": False,
        }
    ]
    body = post(
        {
            "members": members,
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                }
            ],
        }
    )
    assert body["status"] == "waiting"
    assert body["executable_commands"] == []
    assert any("尚未追平" in b for b in body["blockers"])
    assert body["steps"][0]["action"] == "member_promote"
    assert body["steps"][0]["command"] == "etcdctl member promote d999"


def test_replan_after_caught_up():
    members = BASE_MEMBERS + [
        {
            "id": "d999",
            "peer_url": "https://etcd-1-new:2380",
            "online": True,
            "is_learner": True,
            "caught_up": True,
        }
    ]
    body = post(
        {
            "members": members,
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                }
            ],
        }
    )
    assert body["status"] == "ready"
    assert body["executable_commands"] == [
        "etcdctl member promote d999",
        "etcdctl member remove a111",
    ]


def test_blocked_when_quorum_lost():
    members = [
        {"id": "a111", "peer_url": "https://etcd-1:2380", "online": True, "is_learner": False},
        {"id": "b222", "peer_url": "https://etcd-2:2380", "online": False, "is_learner": False},
        {"id": "c333", "peer_url": "https://etcd-3:2380", "online": False, "is_learner": False},
    ]
    body = post(
        {
            "members": members,
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                }
            ],
        }
    )
    assert body["status"] == "blocked"
    assert body["steps"] == []
    assert body["quorum"]["ok"] is False
    assert any("未达多数派" in b for b in body["blockers"])


def test_all_goals_done():
    members = [
        {"id": "b222", "peer_url": "https://etcd-2:2380", "online": True, "is_learner": False},
        {"id": "c333", "peer_url": "https://etcd-3:2380", "online": True, "is_learner": False},
        {"id": "d999", "peer_url": "https://etcd-1-new:2380", "online": True, "is_learner": False},
    ]
    body = post(
        {
            "members": members,
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "etcd-1-new",
                    "new_peer_url": "https://etcd-1-new:2380",
                    "new_member_id": "d999",
                }
            ],
        }
    )
    assert body["status"] == "ready"
    assert body["steps"] == []
    assert "无需操作" in body["summary"]


# ---------------------------------------------------------------------------
# 输入校验（422）
# ---------------------------------------------------------------------------


def _expect_422(payload):
    resp = client.post("/v1/precheck", json=payload)
    assert resp.status_code == 422, resp.text
    return resp.json()


def test_422_duplicate_member_ids():
    members = BASE_MEMBERS + [dict(BASE_MEMBERS[0])]
    _expect_422(
        {
            "members": members,
            "replacements": [
                {"old_member_id": "a111", "new_name": "n1", "new_peer_url": "https://n1:2380"}
            ],
        }
    )


def test_422_more_than_two_replacements():
    _expect_422(
        {
            "members": BASE_MEMBERS,
            "replacements": [
                {"old_member_id": "a111", "new_name": "n1", "new_peer_url": "https://n1:2380"},
                {"old_member_id": "b222", "new_name": "n2", "new_peer_url": "https://n2:2380"},
                {"old_member_id": "c333", "new_name": "n3", "new_peer_url": "https://n3:2380"},
            ],
        }
    )


def test_422_unknown_old_member_and_new_not_joined():
    detail = _expect_422(
        {
            "members": BASE_MEMBERS,
            "replacements": [
                {"old_member_id": "ffff", "new_name": "n1", "new_peer_url": "https://n1:2380"}
            ],
        }
    )
    assert any("对不上现状" in str(d) for d in detail["detail"])


def test_422_same_new_url_in_two_groups():
    _expect_422(
        {
            "members": BASE_MEMBERS,
            "replacements": [
                {"old_member_id": "a111", "new_name": "n1", "new_peer_url": "https://n:2380"},
                {"old_member_id": "b222", "new_name": "n2", "new_peer_url": "https://n:2380"},
            ],
        }
    )


def test_422_empty_replacements():
    _expect_422({"members": BASE_MEMBERS, "replacements": []})


# ---------------------------------------------------------------------------
# new_member_id 消歧
# ---------------------------------------------------------------------------


def test_ambiguous_voter_holder_blocked_then_disambiguated():
    members = BASE_MEMBERS + [
        {
            "id": "d999",
            "peer_url": "https://etcd-1-new:2380",
            "online": True,
            "is_learner": False,
        }
    ]
    replacement = {
        "old_member_id": "a111",
        "new_name": "etcd-1-new",
        "new_peer_url": "https://etcd-1-new:2380",
    }
    # 不指认：按冲突处理并给出指认提示。
    body = post({"members": members, "replacements": [replacement]})
    assert body["status"] == "blocked"
    assert any("new_member_id" in b and "d999" in b for b in body["blockers"])
    # 指认后：余下只需移除旧机。
    body = post(
        {"members": members, "replacements": [dict(replacement, new_member_id="d999")]}
    )
    assert body["status"] == "ready"
    assert body["executable_commands"] == ["etcdctl member remove a111"]


def test_422_new_member_id_unknown():
    _expect_422(
        {
            "members": BASE_MEMBERS,
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "n1",
                    "new_peer_url": "https://n1:2380",
                    "new_member_id": "ffff",
                }
            ],
        }
    )


def test_422_new_member_id_url_mismatch():
    _expect_422(
        {
            "members": BASE_MEMBERS,
            "replacements": [
                {
                    "old_member_id": "a111",
                    "new_name": "n1",
                    "new_peer_url": "https://n1:2380",
                    "new_member_id": "b222",
                }
            ],
        }
    )
