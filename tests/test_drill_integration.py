"""演练端到端集成测试：真实启动 etcd 3.6，需要本机有 etcd / etcdctl / etcdutl。

默认按 DRILL_* 环境变量或 /usr/local/bin 查找二进制；任一缺失则整组跳过。
可显式指定（例如开发机解包目录）：

    DRILL_ETCD_BIN=$PWD/etcd-v3.6.17-linux-amd64/etcd \
    DRILL_ETCDCTL_BIN=.../etcdctl DRILL_ETCDUTL_BIN=.../etcdutl pytest tests/test_drill_integration.py
"""

from __future__ import annotations

import os
import shutil

import pytest
from fastapi.testclient import TestClient

from app.drill import DrillConfig, DrillRunner, config_from_env
from app.drill_api import SAMPLE_SNAPSHOT_PATH
from app.main import app


def _binaries_available() -> bool:
    cfg = config_from_env()
    return all(
        os.path.isfile(p) and os.access(p, os.X_OK)
        for p in (cfg.etcd_bin, cfg.etcdctl_bin, cfg.etcdutl_bin)
    )


pytestmark = pytest.mark.skipif(
    not _binaries_available(), reason="本机没有 etcd 3.6 的 etcd/etcdctl/etcdutl 二进制"
)


@pytest.fixture()
def sample_bytes() -> bytes:
    return SAMPLE_SNAPSHOT_PATH.read_bytes()


@pytest.fixture()
def fast_config(tmp_path) -> DrillConfig:
    # unix socket 路径受系统上限约束，pytest 的 tmp_path 默认很长，这里压短。
    import tempfile

    work = tempfile.mkdtemp(prefix="d-")
    cfg = config_from_env()
    cfg.work_dir = work
    cfg.timeout_seconds = 40
    cfg.page_size = 3  # 强制分页，覆盖续读逻辑
    yield cfg
    shutil.rmtree(work, ignore_errors=True)


def _clone(cfg: DrillConfig) -> DrillConfig:
    import dataclasses

    return dataclasses.replace(cfg)


def test_runner_full_pass(sample_bytes, fast_config):
    runner = DrillRunner(
        fast_config,
        snapshot_bytes=sample_bytes,
        file_name="sample-snapshot.db",
        key_prefix="/registry/",
        last_revision=8,
    )
    out = runner.run()
    assert out.etcd_version.startswith("3.6.")
    # 快照 revision 9，旧 Watch 到 8：压缩水位抬到 10，续订点 9 落在其下必被拒绝。
    assert out.snapshot.revision == 9
    assert out.restore_revision == 10
    assert out.compacted_to == 10
    assert out.first.status == "compacted"
    assert out.first.start_revision == 9
    assert out.first.compact_revision == 10
    assert out.first.passed is True
    assert out.reread.revision == 10
    assert out.reread.count == 8
    assert out.reread.pages >= 3  # page_size=3，8 个键至少 3 页
    assert out.probe.revision == 11
    assert out.second.status == "event"
    assert out.second.start_revision == 11
    assert 11 in out.second.event_revisions
    assert out.second.passed is True
    # 每轮结束清理：临时目录必须已被删除。
    assert out.cleanup.performed is True
    assert out.cleanup.work_dir_removed is True
    assert list(os.scandir(fast_config.work_dir)) == []


def test_runner_rejects_watch_not_behind_snapshot(sample_bytes, fast_config):
    runner = DrillRunner(
        fast_config,
        snapshot_bytes=sample_bytes,
        file_name="sample-snapshot.db",
        key_prefix="/registry/",
        last_revision=9,  # 不小于快照 revision 9
    )
    with pytest.raises(Exception) as exc:
        runner.run()
    assert getattr(exc.value, "phase", None) == "prepare"
    # 失败也要清理。
    assert list(os.scandir(fast_config.work_dir)) == []


def test_runner_fails_on_corrupt_snapshot(fast_config, sample_bytes):
    corrupt = bytearray(sample_bytes)
    # 改坏文件尾部，restore 的 sha256 校验会失败（snapshot status 只读头部，拦不住）。
    corrupt[-1000] ^= 0xFF
    runner = DrillRunner(
        fast_config,
        snapshot_bytes=bytes(corrupt),
        file_name="corrupt.db",
        key_prefix="/registry/",
        last_revision=8,
    )
    with pytest.raises(Exception) as exc:
        runner.run()
    assert getattr(exc.value, "phase", None) == "restore"
    assert list(os.scandir(fast_config.work_dir)) == []


def test_api_pass_and_failure(sample_bytes, fast_config):
    from app import drill_api

    original = drill_api.config_from_env
    drill_api.config_from_env = lambda: _clone(fast_config)
    try:
        client = TestClient(app)
        # 成功：使用内置样例，只给 last_revision。
        resp = client.post(
            "/v1/drill/snapshot-restore",
            data={"key_prefix": "/registry/", "last_revision": "8"},
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["status"] == "passed"
        assert body["first_watch"]["status"] == "compacted"
        assert body["second_watch"]["status"] == "event"
        assert body["reread"]["revision"] == body["first_watch"]["compact_revision"]
        assert body["cleanup"]["work_dir_removed"] is True

        # 失败：last_revision 不落后快照，应 422 且指出 prepare 阶段。
        resp = client.post(
            "/v1/drill/snapshot-restore",
            data={"key_prefix": "/registry/", "last_revision": "9"},
        )
        assert resp.status_code == 422
        body = resp.json()
        assert body["status"] == "failed"
        assert body["failed_phase"] == "prepare"
        assert body["cleanup"]["work_dir_removed"] is True

        # 失败：篡改快照，应 502 且指出 restore 阶段。
        corrupt = bytes(bytearray(sample_bytes[:])[:-1000])
        resp = client.post(
            "/v1/drill/snapshot-restore",
            files={"snapshot": ("bad.db", corrupt, "application/octet-stream")},
            data={"key_prefix": "/registry/", "last_revision": "8"},
        )
        assert resp.status_code == 502, resp.text
        body = resp.json()
        assert body["status"] == "failed"
        assert body["failed_phase"] == "restore"
        assert body["cleanup"]["work_dir_removed"] is True
    finally:
        drill_api.config_from_env = original
