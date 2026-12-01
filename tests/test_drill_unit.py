"""快照恢复 / 旧 Watch 续订演练的单元测试（不需要 etcd 二进制）。"""

from __future__ import annotations

import base64

from fastapi.testclient import TestClient

from app.drill import (
    DrillError,
    closure_key,
    decode_key,
    parse_watch_output,
    prefix_range_end,
    cleanup_stale,
)
from app.main import app

client = TestClient(app)


# ---------------------------------------------------------------------------
# 前缀 / 分页工具
# ---------------------------------------------------------------------------


def test_prefix_range_end_basic():
    assert prefix_range_end(b"/registry/") == b"/registry0"
    assert prefix_range_end(b"/a") == b"/b"
    assert prefix_range_end(b"/a\xfe") == b"/a\xff"
    # 全 0xFF 表示“到无穷”，返回 None。
    assert prefix_range_end(b"\xff\xff") is None
    # 末尾 0xFF 去掉再进位。
    assert prefix_range_end(b"/a\xff") == b"/b"


def test_closure_key_is_strictly_greater_and_no_nul():
    for raw in [b"/registry/pods/default/nginx-1", b"/a\xfe", b"/a\xff", b"/k"]:
        nxt = closure_key(raw)
        assert nxt > raw
        assert b"\x00" not in nxt


def test_closure_key_no_nul_for_high_bytes():
    # 以 0xff 结尾时不能简单 +1 得到 \x00 之外的内嵌 NUL。
    nxt = closure_key(b"\xe4\xb8\xad\xff")
    assert b"\x00" not in nxt
    assert nxt > b"\xe4\xb8\xad\xff"


def test_decode_key_roundtrip_and_binary():
    text = "/registry/pods/default/nginx-1"
    assert decode_key(base64.b64encode(text.encode()).decode()) == text
    # 不可打印内容保留 base64。
    raw = base64.b64encode(b"\x00\x01\x02").decode()
    assert decode_key(raw) == raw
    assert decode_key(None) == ""


# ---------------------------------------------------------------------------
# watch 输出解析
# ---------------------------------------------------------------------------


def test_parse_watch_compacted():
    stdout = (
        '{"Header":{},"Events":[],"CompactRevision":10,"Canceled":true,"Created":false}\n'
    )
    parsed = parse_watch_output(stdout)
    assert parsed["Canceled"] is True
    assert parsed["CompactRevision"] == 10


def test_parse_watch_events_and_ignores_noise():
    stdout = (
        "some warning line\n"
        '{"Header":{},"Events":[{"kv":{"key":"L2svYQ==","mod_revision":4}}],'
        '"CompactRevision":0,"Canceled":false}\n'
    )
    parsed = parse_watch_output(stdout)
    assert parsed["Events"][0]["kv"]["mod_revision"] == 4


# ---------------------------------------------------------------------------
# 表单校验（不启动实例）
# ---------------------------------------------------------------------------


def test_probe_key_outside_prefix_rejected():
    resp = client.post(
        "/v1/drill/snapshot-restore",
        data={"key_prefix": "/registry/", "probe_key": "/other/x", "last_revision": "8"},
    )
    assert resp.status_code == 422
    assert "key_prefix" in resp.text


def test_probe_key_equal_prefix_rejected():
    resp = client.post(
        "/v1/drill/snapshot-restore",
        data={"key_prefix": "/registry/", "probe_key": "/registry/", "last_revision": "8"},
    )
    assert resp.status_code == 422


def test_negative_last_revision_rejected():
    resp = client.post(
        "/v1/drill/snapshot-restore",
        data={"key_prefix": "/registry/", "last_revision": "-1"},
    )
    assert resp.status_code == 422


def test_uploaded_snapshot_without_last_revision_rejected():
    resp = client.post(
        "/v1/drill/snapshot-restore",
        files={"snapshot": ("x.db", b"whatever", "application/octet-stream")},
        data={"key_prefix": "/registry/"},
    )
    assert resp.status_code == 422
    assert "last_revision" in resp.text


def test_empty_snapshot_rejected():
    resp = client.post(
        "/v1/drill/snapshot-restore",
        files={"snapshot": ("empty.db", b"", "application/octet-stream")},
        data={"key_prefix": "/registry/", "last_revision": "1"},
    )
    assert resp.status_code == 422


# ---------------------------------------------------------------------------
# 样例端点
# ---------------------------------------------------------------------------


def test_sample_snapshot_info_and_download():
    info = client.get("/v1/drill/sample-snapshot/info")
    assert info.status_code == 200
    body = info.json()
    assert body["file_name"] == "sample-snapshot.db"
    assert body["revision"] and body["suggested_last_revision"] == body["revision"] - 1

    download = client.get("/v1/drill/sample-snapshot")
    assert download.status_code == 200
    assert download.headers["content-type"] == "application/octet-stream"
    assert len(download.content) == body["file_bytes"]


# ---------------------------------------------------------------------------
# 响应模型 / 失败模型
# ---------------------------------------------------------------------------


def test_drill_error_carries_phase():
    err = DrillError("restore", "boom", logs="log")
    assert err.phase == "restore"
    assert err.detail == "boom"
    assert err.logs == "log"
    assert err.timed_out is False


def test_drill_routes_registered():
    paths = set(app.openapi()["paths"])
    assert "/v1/drill/snapshot-restore" in paths
    assert "/v1/drill/sample-snapshot" in paths


def test_cleanup_stale_only_removes_old_drill_dirs(tmp_path):
    import os
    import time

    stale = tmp_path / "etcd-drill-dead-1"
    fresh = tmp_path / "etcd-drill-live-2"
    other = tmp_path / "unrelated"
    for d in (stale, fresh, other):
        d.mkdir()
    old = time.time() - 3600
    os.utime(stale, (old, old))
    removed = cleanup_stale(str(tmp_path), older_than_seconds=600)
    assert str(stale) in removed
    assert not stale.exists()
    assert fresh.exists()
    assert other.exists()
