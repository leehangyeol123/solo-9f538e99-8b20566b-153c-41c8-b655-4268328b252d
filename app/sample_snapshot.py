"""演练样例快照生成器。

`/docs` 里的表单要上传真实的 etcdctl 快照，仓库没法直接放二进制。这个脚本用
本机 etcd 3.6 的 etcd + etcdctl 起一个一次性单节点集群、写入一组 Kubernetes
风格的键、导出快照到标准输出——生成的快照正好处在“旧 Watch 落后于快照”的状态，
可直接用于 POST /v1/drill/snapshot-restore 的重连通过演示。

    python -m app.sample_snapshot > snapshot.db
    # 或
    python -m app.sample_snapshot --out snapshot.db

退出时删除临时数据目录（--keep 可保留用于排查）。
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import uuid


def _sample_keys() -> list[tuple[str, str]]:
    """一组 Kubernetes 风格稳定键（去掉 /registry/events 之类易变的键）。"""
    keys: list[tuple[str, str]] = []
    for i in range(1, 7):
        keys.append(
            (
                f"/registry/pods/default/nginx-{i}",
                json.dumps(
                    {
                        "apiVersion": "v1",
                        "kind": "Pod",
                        "metadata": {"name": f"nginx-{i}", "namespace": "default"},
                        "spec": {"containers": [{"name": "nginx", "image": "nginx:1.27"}]},
                    },
                    separators=(",", ":"),
                ),
            )
        )
    keys.append(
        (
            "/registry/services/default/kubernetes",
            json.dumps({"kind": "Service", "metadata": {"name": "kubernetes"}}),
        )
    )
    keys.append(
        (
            "/registry/namespaces/default",
            json.dumps({"kind": "Namespace", "metadata": {"name": "default"}}),
        )
    )
    return keys


def _wait_ready(etcdctl: str, endpoint: str, *, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    last = ""
    while time.monotonic() < deadline:
        res = subprocess.run(
            [etcdctl, "--endpoints", endpoint, "endpoint", "health"],
            capture_output=True,
            text=True,
            timeout=5,
        )
        if res.returncode == 0:
            return
        last = (res.stderr or res.stdout).strip()
        time.sleep(0.1)
    raise RuntimeError(f"样例 etcd 启动超时：{last}")


def generate(etcd_bin: str, etcdctl_bin: str, *, keep: bool = False) -> bytes:
    work = tempfile.mkdtemp(prefix="etcd-sample-")
    token = uuid.uuid4().hex[:8]
    client = os.path.join(work, "client.sock")
    peer = os.path.join(work, "peer.sock")
    log_path = os.path.join(work, "etcd.log")
    snapshot_path = os.path.join(work, "snapshot.db")
    log = open(log_path, "ab", buffering=0)
    proc = subprocess.Popen(
        [
            etcd_bin,
            "--name", f"sample-{token}",
            "--data-dir", os.path.join(work, "data"),
            "--listen-client-urls", f"unix://{client}",
            "--advertise-client-urls", f"http://127.0.0.1:{31000 + int(token, 16) % 20000}",
            "--listen-peer-urls", f"unix://{peer}",
            "--initial-advertise-peer-urls", f"http://127.0.0.1:{32000 + int(token, 16) % 20000}",
            "--initial-cluster", f"sample-{token}=http://127.0.0.1:{32000 + int(token, 16) % 20000}",
            "--initial-cluster-token", f"sample-{token}",
            "--logger", "zap",
            "--log-outputs", log_path,
        ],
        stdin=subprocess.DEVNULL,
        stdout=log,
        stderr=log,
        start_new_session=True,
    )
    env = dict(os.environ)
    env.pop("ETCDCTL_API", None)
    endpoint = f"unix://{client}"
    try:
        _wait_ready(etcdctl_bin, endpoint)
        for key, value in _sample_keys():
            res = subprocess.run(
                [etcdctl_bin, "--endpoints", endpoint, "put", key, value],
                capture_output=True,
                text=True,
                timeout=10,
                env=env,
            )
            if res.returncode != 0:
                raise RuntimeError(f"写入 {key} 失败：{(res.stderr or res.stdout).strip()}")
        res = subprocess.run(
            [etcdctl_bin, "--endpoints", endpoint, "snapshot", "save", snapshot_path],
            capture_output=True,
            text=True,
            timeout=30,
            env=env,
        )
        if res.returncode != 0:
            raise RuntimeError(f"快照导出失败：{(res.stderr or res.stdout).strip()}")
        with open(snapshot_path, "rb") as fh:
            return fh.read()
    finally:
        try:
            os.killpg(os.getpgid(proc.pid), 15)
        except ProcessLookupError:
            pass
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(os.getpgid(proc.pid), 9)
            except ProcessLookupError:
                pass
        log.close()
        if keep:
            print(f"临时目录保留：{work}", file=sys.stderr)
        else:
            shutil.rmtree(work, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--etcd", default=os.environ.get("DRILL_ETCD_BIN", "/usr/local/bin/etcd"))
    parser.add_argument(
        "--etcdctl", default=os.environ.get("DRILL_ETCDCTL_BIN", "/usr/local/bin/etcdctl")
    )
    parser.add_argument("--out", default="-", help="输出文件（默认写入标准输出）")
    parser.add_argument("--keep", action="store_true", help="保留临时数据目录")
    args = parser.parse_args(argv)

    data = generate(args.etcd, args.etcdctl, keep=args.keep)
    if args.out == "-":
        sys.stdout.buffer.write(data)
        sys.stdout.buffer.flush()
    else:
        with open(args.out, "wb") as fh:
            fh.write(data)
        print(f"已写出 {args.out}（{len(data)} 字节）", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
