"""etcd 快照恢复后旧 Watch 续订演练。

每次调用都会准备并运行一个**本机隔离的单节点 etcd 3.6**：

  1. prepare     校验提交的快照（etcdutl snapshot status），复制到本轮私有目录；
  2. restore     etcdutl snapshot restore 到本轮 data-dir（用
                 `--bump-revision 1 --mark-compacted` 把恢复点抬到快照 revision+1 并
                 标记为已压缩），以独立集群 token 拉起单节点 etcd（只监听私有 unix
                 socket），校验成员数为 1，并先读一遍前缀作为“键值保留”基线；
  3. compact     核对压缩水位确实高于旧 Watch 续订点并已生效；
  4. first_watch 从 last_revision + 1 续订，必须收到压缩错误；
  5. reread      从当前 revision 起分页全量重读前缀，结果须与基线一致；
  6. probe       重读完成、重新订阅之前，在前缀下写入一个新的探测键；
  7. second_watch 从全量读 revision + 1 续订，必须收到这次写入；
  8. cleanup     停止 etcd、删除本轮临时目录（无论成功、失败、超时都执行）。

为什么压缩水位要抬到“快照 revision+1”：快照本身不带压缩水位，而 etcd 只在
watch 起始 revision **严格小于**压缩水位时才会报压缩错误（等于水位仍被接受）。
旧 Watch 从上一次处理到的 revision+1 续订，若只压缩到快照 revision，续订点正好
等于水位就不会报错。抬高一号后既有键值原样保留，续订点必落在水位之下；而全量
重读 revision 等于水位，从它续订不会被误伤。

原快照只读（复制后使用），所有键值都来自快照恢复出来的副本，不会接触原集群。
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import shutil
import signal
import subprocess
import tempfile
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Optional, Sequence

from .schemas_drill import (
    CleanupInfo,
    DrillSnapshotInfo,
    DrillWatchResult,
    ProbeInfo,
    RereadInfo,
)

PHASES = (
    "prepare",
    "restore",
    "compact",
    "first_watch",
    "reread",
    "probe_write",
    "second_watch",
    "cleanup",
)

PHASE_LABELS = {
    "prepare": "准备并校验快照",
    "restore": "恢复快照并启动隔离实例",
    "compact": "压缩到恢复点",
    "first_watch": "旧 Watch 续订（应收到压缩错误）",
    "reread": "全量重读前缀",
    "probe_write": "写入探测键",
    "second_watch": "重新订阅并核对探测写入",
    "cleanup": "清理临时实例与数据",
    "done": "演练完成",
}

# 演练失败时最多回传多少条重读键（完整摘要仍在 digest 里）。
MAX_RETURNED_ENTRIES = 50
# 失败诊断里回传的日志长度上限。
MAX_LOG_TAIL = 2000


class DrillError(Exception):
    """演练失败 / 超时：phase 指出卡住的阶段。"""

    def __init__(
        self, phase: str, detail: str, *, logs: str = "", context: Optional[dict] = None,
        timed_out: bool = False,
    ) -> None:
        super().__init__(detail)
        self.phase = phase
        self.detail = detail
        self.logs = logs
        self.context: dict = context or {}
        self.timed_out = timed_out

    @property
    def label(self) -> str:
        return PHASE_LABELS.get(self.phase, self.phase)


# ---------------------------------------------------------------------------
# 运行参数
# ---------------------------------------------------------------------------


@dataclass
class DrillConfig:
    etcd_bin: str = "/usr/local/bin/etcd"
    etcdctl_bin: str = "/usr/local/bin/etcdctl"
    etcdutl_bin: str = "/usr/local/bin/etcdutl"
    etcd_version_prefix: str = "3.6."
    work_dir: str = ""
    timeout_seconds: float = 45.0
    page_size: int = 200
    startup_timeout_seconds: float = 15.0
    settle_seconds: float = 0.25
    first_watch_seconds: float = 5.0
    second_watch_seconds: float = 5.0

    def describe(self) -> dict:
        return {
            "binaries": {
                "etcd": self.etcd_bin,
                "etcdctl": self.etcdctl_bin,
                "etcdutl": self.etcdutl_bin,
            },
            "required_etcd_version_prefix": self.etcd_version_prefix,
            "timeout_seconds": self.timeout_seconds,
            "page_size": self.page_size,
        }


def config_from_env() -> DrillConfig:
    env = os.environ

    def number(name: str, default: float) -> float:
        try:
            return float(env[name])
        except (KeyError, TypeError, ValueError):
            return default

    def integer(name: str, default: int) -> int:
        try:
            return int(env[name])
        except (KeyError, TypeError, ValueError):
            return default

    return DrillConfig(
        etcd_bin=env.get("DRILL_ETCD_BIN", "/usr/local/bin/etcd"),
        etcdctl_bin=env.get("DRILL_ETCDCTL_BIN", "/usr/local/bin/etcdctl"),
        etcdutl_bin=env.get("DRILL_ETCDUTL_BIN", "/usr/local/bin/etcdutl"),
        etcd_version_prefix=env.get("DRILL_ETCD_VERSION_PREFIX", "3.6."),
        work_dir=env.get("DRILL_WORK_DIR", ""),
        timeout_seconds=number("DRILL_TIMEOUT_SECONDS", 45.0),
        page_size=max(1, integer("DRILL_PAGE_SIZE", 200)),
        startup_timeout_seconds=number("DRILL_STARTUP_TIMEOUT_SECONDS", 15.0),
        settle_seconds=number("DRILL_SETTLE_SECONDS", 0.25),
        first_watch_seconds=number("DRILL_FIRST_WATCH_SECONDS", 5.0),
        second_watch_seconds=number("DRILL_SECOND_WATCH_SECONDS", 5.0),
    )


# ---------------------------------------------------------------------------
# 子进程
# ---------------------------------------------------------------------------


@dataclass
class RunResult:
    args: Sequence[str]
    returncode: int
    stdout: str
    stderr: str
    timed_out: bool = False

    @property
    def ok(self) -> bool:
        return self.returncode == 0 and not self.timed_out

    def tail(self, limit: int = 1200) -> str:
        parts = [p.strip() for p in (self.stderr, self.stdout) if p and p.strip()]
        return "\n".join(parts)[-limit:]


def _base_env() -> dict[str, str]:
    env = dict(os.environ)
    env.pop("ETCDCTL_API", None)  # etcdctl 3.6 不认，只会在 stderr 刷警告
    env["ETCDCTL_DIAL_TIMEOUT"] = "1s"
    env["ETCDCTL_COMMAND_TIMEOUT"] = "4s"
    return env


def _decode(raw: object) -> str:
    if isinstance(raw, bytes):
        return raw.decode("utf-8", "replace")
    return raw or ""


def _run(args: Sequence[str | bytes], *, timeout: float) -> RunResult:
    try:
        proc = subprocess.run(
            list(args),
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout,
            env=_base_env(),
        )
        return RunResult(args, proc.returncode, proc.stdout, proc.stderr)
    except subprocess.TimeoutExpired as exc:
        return RunResult(
            args, -signal.SIGKILL, _decode(exc.stdout), _decode(exc.stderr), timed_out=True
        )
    except (FileNotFoundError, PermissionError) as exc:
        return RunResult(args, 127, "", f"{type(exc).__name__}: {exc}")


def _json_from(result: RunResult) -> object:
    """stdout 里最后一行可解析的 JSON（etcdctl 的数据在 stdout）。"""
    for line in reversed([ln for ln in result.stdout.splitlines() if ln.strip()]):
        try:
            return json.loads(line)
        except json.JSONDecodeError:
            continue
    raise ValueError("命令没有输出可解析的 JSON")


# ---------------------------------------------------------------------------
# 键 / 前缀工具
# ---------------------------------------------------------------------------


def prefix_range_end(prefix: bytes) -> Optional[bytes]:
    """etcd 前缀区间 [prefix, end)：最后一字节 +1；全 0xFF 表示到无穷（None）。"""
    data = bytearray(prefix)
    while data and data[-1] == 0xFF:
        data.pop()
    if not data:
        return None
    data[-1] += 1
    return bytes(data)


def closure_key(key: bytes) -> bytes:
    """分页续读的起始键：取“严格大于 key 的最小键”。

    值里可能出现的 NUL 不能放进命令行（argv 不允许内嵌 NUL），所以不用
    `key + b"\\x00"`；改为把最后一字节 +1、必要时去掉尾部 0xFF 再进位。
    这样得到的新起点严格大于上一页最后键，既不重复也不会跳过同前缀键。
    """
    data = bytearray(key)
    while data and data[-1] == 0xFF:
        data.pop()
    if not data:
        return b"\x00"
    data[-1] += 1
    return bytes(data)


def decode_key(raw: Optional[str]) -> str:
    """etcd 返回 base64 键；尽量还原为可读文本，不可打印时保留 base64。"""
    if not raw:
        return ""
    try:
        text = base64.b64decode(raw, validate=True).decode("utf-8")
    except (ValueError, UnicodeDecodeError):
        return raw
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in text):
        return raw
    return text


# ---------------------------------------------------------------------------
# 隔离单节点实例
# ---------------------------------------------------------------------------


class DrillInstance:
    """一次演练独占的目录、unix socket 与 etcd 进程。"""

    def __init__(self, config: DrillConfig) -> None:
        self.config = config
        self.token = uuid.uuid4().hex
        base = config.work_dir or tempfile.gettempdir()
        os.makedirs(base, exist_ok=True)
        self.dir = tempfile.mkdtemp(prefix=f"etcd-drill-{self.token[:8]}-", dir=base)
        self.client_sock = os.path.join(self.dir, "client.sock")
        self.peer_sock = os.path.join(self.dir, "peer.sock")
        self.log_path = os.path.join(self.dir, "etcd.log")
        self.name = f"drill-{self.token[:8]}"
        # 客户端/peer 只监听私有 unix socket——不占端口，且与任何现有集群隔离。
        # advertise 地址只写进成员元数据，用实例专属高位端口，永不被拨号。
        self.advertise_peer = f"http://127.0.0.1:{self._advertise_base()}"
        self._proc: Optional[subprocess.Popen] = None
        self._log = None
        self.cleanup_done = False
        self.cleanup_removed = False

    def _advertise_base(self) -> int:
        return 30000 + int(self.token[:6], 16) % 20000

    @property
    def advertise_client(self) -> str:
        return f"http://127.0.0.1:{self._advertise_base() + 1}"

    def socket_paths_ok(self) -> bool:
        # unix socket 路径受 sun_path（Linux 108 字节）限制，提前给出清晰错误。
        return max(len(self.client_sock), len(self.peer_sock)) < 100

    def start(self, data_dir: str) -> None:
        args = [
            self.config.etcd_bin,
            "--name", self.name,
            "--data-dir", data_dir,
            "--listen-client-urls", f"unix://{self.client_sock}",
            "--advertise-client-urls", self.advertise_client,
            "--listen-peer-urls", f"unix://{self.peer_sock}",
            "--initial-advertise-peer-urls", self.advertise_peer,
            "--initial-cluster", f"{self.name}={self.advertise_peer}",
            "--initial-cluster-state", "new",
            "--initial-cluster-token", f"drill-{self.token}",
            "--logger", "zap",
            "--log-outputs", self.log_path,
        ]
        self._log = open(self.log_path, "ab", buffering=0)  # noqa: SIM115
        self._proc = subprocess.Popen(
            args,
            stdin=subprocess.DEVNULL,
            stdout=self._log,
            stderr=self._log,
            start_new_session=True,
        )

    def stop(self) -> None:
        proc, self._proc = self._proc, None
        if proc is not None and proc.poll() is None:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
                except ProcessLookupError:
                    pass
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    pass
        if self._log is not None:
            try:
                self._log.close()
            except OSError:
                pass
            self._log = None

    def cleanup(self) -> None:
        if self.cleanup_done:
            return
        self.stop()
        shutil.rmtree(self.dir, ignore_errors=True)
        self.cleanup_done = True
        self.cleanup_removed = not os.path.exists(self.dir)

    def log_tail(self, limit: int = MAX_LOG_TAIL) -> str:
        try:
            with open(self.log_path, "r", encoding="utf-8", errors="replace") as fh:
                return fh.read()[-limit:]
        except OSError:
            return ""

    def ctl(self, *args: str, timeout: float) -> RunResult:
        return _run(
            [self.config.etcdctl_bin, "--endpoints", f"unix://{self.client_sock}", *args],
            timeout=timeout,
        )

    def wait_ready(self, phase: str, deadline: float) -> None:
        limit = min(deadline, time.monotonic() + self.config.startup_timeout_seconds)
        last = ""
        while time.monotonic() < limit:
            if self._proc is not None and self._proc.poll() is not None:
                raise DrillError(
                    phase,
                    f"etcd 进程在就绪前退出（code {self._proc.returncode}）",
                    logs=self.log_tail(),
                )
            res = self.ctl("endpoint", "health", timeout=2.0)
            if res.ok:
                if self.config.settle_seconds:
                    time.sleep(self.config.settle_seconds)
                return
            last = res.tail(400)
            time.sleep(0.1)
        raise DrillError(phase, f"等待 etcd 就绪超时：{last or '无输出'}", logs=self.log_tail())


# ---------------------------------------------------------------------------
# 演练主体
# ---------------------------------------------------------------------------


@dataclass
class DrillOutcome:
    snapshot: DrillSnapshotInfo
    etcd_version: str
    restore_revision: int
    compacted_to: int
    first: DrillWatchResult
    reread: RereadInfo
    probe: ProbeInfo
    second: DrillWatchResult
    cleanup: CleanupInfo
    timings: dict = field(default_factory=dict)


class DrillRunner:
    def __init__(
        self,
        config: DrillConfig,
        *,
        snapshot_bytes: bytes,
        file_name: str,
        key_prefix: str,
        last_revision: int,
        probe_key: Optional[str] = None,
        probe_value: Optional[str] = None,
        compact_now: bool = True,
    ) -> None:
        self.config = config
        self.snapshot_bytes = snapshot_bytes
        self.file_name = file_name
        self.prefix = key_prefix
        self.prefix_bytes = key_prefix.encode("utf-8")
        self.last_revision = last_revision
        self.probe_key = probe_key or self._auto_probe_key()
        self.probe_value = probe_value or f"etcd-watch-drill-{uuid.uuid4().hex[:12]}"
        self.compact_now = compact_now
        self.deadline = 0.0
        self.instance: Optional[DrillInstance] = None
        self.etcd_version = ""
        self.phase = "prepare"
        # 失败 / 超时时回传已经完成的阶段结果，便于定位到哪一步开始不对。
        self.partial: dict = {}

    # -- 入口 -------------------------------------------------------------

    def run(self) -> DrillOutcome:
        self.deadline = time.monotonic() + self.config.timeout_seconds
        started = time.monotonic()
        timings: dict = {}
        self.instance = DrillInstance(self.config)
        try:
            if not self.instance.socket_paths_ok():
                raise DrillError(
                    "prepare",
                    "临时目录路径过长，unix socket 超过系统上限；请缩小 DRILL_WORK_DIR",
                )
            self.etcd_version = self._check_etcd_version()
            self.partial["etcd_version"] = self.etcd_version
            self.snapshot_path = self._save_snapshot()

            self.phase = "restore"
            t0 = time.monotonic()
            restore_revision, info = self._restore()
            # 恢复后先读一遍前缀作基线：之后压缩 + 全量重读的内容必须与它一致，
            # 以此证明“恢复保留原快照与已有键值”。
            baseline = self._reread("restore")
            timings["restore_seconds"] = round(time.monotonic() - t0, 3)
            self.partial.update(snapshot=info.model_dump(), restore_revision=restore_revision)
            self.partial["restore_baseline"] = {
                "revision": baseline.revision,
                "count": baseline.count,
                "digest_sha256": baseline.digest_sha256,
            }

            self.phase = "compact"
            compacted_to = self._compact(restore_revision)
            timings["compact_to"] = compacted_to
            self.partial["compacted_to"] = compacted_to

            self.phase = "first_watch"
            t0 = time.monotonic()
            first = self._first_watch()
            timings["first_watch_seconds"] = round(time.monotonic() - t0, 3)
            self.partial["first_watch"] = first.model_dump()

            self.phase = "reread"
            t0 = time.monotonic()
            reread = self._reread("reread")
            timings["reread_seconds"] = round(time.monotonic() - t0, 3)
            if (
                reread.digest_sha256 != baseline.digest_sha256
                or reread.count != baseline.count
            ):
                raise DrillError(
                    "reread",
                    "压缩后的全量重读与恢复基线不一致（"
                    f"基线 {baseline.count} 键 / {baseline.digest_sha256[:12]}…，"
                    f"重读 {reread.count} 键 / {reread.digest_sha256[:12]}…），"
                    "已有键值未被完整保留",
                )
            self.partial["reread"] = reread.model_dump()

            self.phase = "probe_write"
            probe = self._write_probe(reread.revision)
            self.partial["probe"] = probe.model_dump()

            self.phase = "second_watch"
            t0 = time.monotonic()
            second = self._second_watch(reread.revision, probe)
            timings["second_watch_seconds"] = round(time.monotonic() - t0, 3)

            timings["total_seconds"] = round(time.monotonic() - started, 3)
            self.instance.cleanup()
            self.phase = "done"
            return DrillOutcome(
                snapshot=info,
                etcd_version=self.etcd_version,
                restore_revision=restore_revision,
                compacted_to=compacted_to,
                first=first,
                reread=reread,
                probe=probe,
                second=second,
                cleanup=self._cleanup_info(),
                timings=timings,
            )
        except DrillError as exc:
            if not exc.logs and self.instance is not None:
                exc.logs = self.instance.log_tail()
            raise
        except Exception as exc:  # 兜底：任何意外都归到当前阶段
            raise DrillError(
                self.phase, f"{type(exc).__name__}: {exc}", logs=self._logs()
            ) from exc
        finally:
            if self.instance is not None:
                self.instance.cleanup()
            self.partial["cleanup"] = self._cleanup_info().model_dump()

    def _cleanup_info(self) -> CleanupInfo:
        inst = self.instance
        if inst is None:
            return CleanupInfo(performed=True, work_dir_removed=True, detail="未创建临时实例")
        return CleanupInfo(
            performed=inst.cleanup_done,
            work_dir_removed=inst.cleanup_removed,
            detail=(
                "已停止本机 etcd 进程并删除本轮临时目录"
                if inst.cleanup_removed
                else "已停止 etcd，但临时目录删除失败，请检查权限"
            ),
        )

    def _logs(self) -> str:
        return self.instance.log_tail() if self.instance is not None else ""

    def _remaining(self, phase: str) -> float:
        left = self.deadline - time.monotonic()
        if left <= 0:
            raise DrillError(
                phase,
                f"演练总时限 {self.config.timeout_seconds:g}s 已用完（恢复与演练共用同一时限）",
                logs=self._logs(),
                timed_out=True,
            )
        return left

    # -- prepare ----------------------------------------------------------

    def _check_etcd_version(self) -> str:
        res = _run([self.config.etcd_bin, "--version"], timeout=min(5.0, self._remaining("prepare")))
        if not res.ok:
            raise DrillError("prepare", f"无法执行 etcd 二进制：{res.tail()}")
        version = ""
        for line in res.stdout.splitlines():
            if line.strip().startswith("etcd Version:"):
                version = line.split(":", 1)[1].strip()
        if not version:
            raise DrillError("prepare", f"无法识别 etcd 版本：{res.tail()}")
        if not version.startswith(self.config.etcd_version_prefix):
            raise DrillError(
                "prepare",
                f"本机 etcd 版本 {version} 不在要求范围 {self.config.etcd_version_prefix}*",
            )
        for binary in (self.config.etcdctl_bin, self.config.etcdutl_bin):
            probe = _run([binary, "version"], timeout=min(5.0, self._remaining("prepare")))
            if not probe.ok:
                raise DrillError("prepare", f"无法执行 {binary}：{probe.tail()}")
        return version

    def _save_snapshot(self) -> str:
        if not self.snapshot_bytes:
            raise DrillError("prepare", "提交的快照为空文件")
        assert self.instance is not None
        path = os.path.join(self.instance.dir, "snapshot.db")
        with open(path, "wb") as fh:  # 原快照只读，这里写的是本轮私有副本
            fh.write(self.snapshot_bytes)
        return path

    def _snapshot_status(self) -> dict:
        res = _run(
            [self.config.etcdutl_bin, "snapshot", "status", self.snapshot_path, "-w", "json"],
            timeout=min(10.0, self._remaining("prepare")),
        )
        if not res.ok:
            raise DrillError(
                "prepare",
                f"无法识别提交的快照（需 etcdctl snapshot save 生成的 etcd 3.6 快照）：{res.tail()}",
            )
        try:
            return _json_from(res)  # type: ignore[return-value]
        except (ValueError, TypeError) as exc:
            raise DrillError("prepare", f"快照状态输出无法解析：{exc}") from exc

    # -- restore ----------------------------------------------------------

    def _restore(self) -> tuple[int, DrillSnapshotInfo]:
        status = self._snapshot_status()
        try:
            snapshot_revision = int(status["revision"])
            total_key = int(status["totalKey"])
            total_size = int(status["totalSize"])
            app_version = str(status["version"])
        except (KeyError, TypeError, ValueError) as exc:
            raise DrillError("prepare", f"快照状态缺少字段：{exc}") from exc
        if self.last_revision >= snapshot_revision:
            # 旧 Watch 已处理到快照 revision 之后，就没有“落后于恢复点”的续订冲突，
            # 压缩错误也无从谈起；提前说明比实跑到 first_watch 更清楚。
            raise DrillError(
                "prepare",
                f"旧 Watch 最后完整处理的 revision {self.last_revision} 必须小于快照 revision "
                f"{snapshot_revision}，否则续订不会收到压缩错误",
            )

        # 快照本身不带压缩水位。要让“从 last_revision+1 续订”收到压缩错误，
        # 恢复点之后必须真实发生过一次压缩，且压缩水位 >= last_revision+1。
        # 做法：restore 时 bump revision 到 snapshot_revision+1 并 mark-compacted。
        # 这样既有键值原样保留，压缩水位落在“旧 Watch 续订点之上、新快照 revision 处”，
        # 而 watch 从 revision R 起在“已压缩到 R”时仍被接受，不会误伤后续续订。
        target_revision = max(snapshot_revision + 1, self.last_revision + 1)
        info = DrillSnapshotInfo(
            file_name=self.file_name,
            file_bytes=len(self.snapshot_bytes),
            sha256=hashlib.sha256(self.snapshot_bytes).hexdigest(),
            revision=snapshot_revision,
            total_key=total_key,
            total_size=total_size,
            app_version=app_version,
        )
        assert self.instance is not None
        inst = self.instance
        data_dir = os.path.join(inst.dir, "restored")
        restore_args = [
            self.config.etcdutl_bin, "snapshot", "restore", self.snapshot_path,
            "--data-dir", data_dir,
            "--name", inst.name,
            "--initial-cluster", f"{inst.name}={inst.advertise_peer}",
            "--initial-advertise-peer-urls", inst.advertise_peer,
            "--initial-cluster-token", f"drill-{inst.token}",
        ]
        bump = target_revision - snapshot_revision
        if bump > 0:
            if not self.compact_now:
                # 不压缩的对照模式：不 bump，也不 mark-compacted，恢复点保持原 revision。
                bump = 0
            else:
                restore_args += ["--bump-revision", str(bump), "--mark-compacted"]
        res = _run(restore_args, timeout=min(20.0, self._remaining("restore")))
        if not res.ok:
            # restore 会校验快照 sha256，篡改/截断会在这里暴露。
            raise DrillError(
                "restore", f"快照恢复失败：{res.tail()}", logs=inst.log_tail()
            )

        inst.start(data_dir)
        inst.wait_ready("restore", self.deadline)
        members = self._member_count()
        if members != 1:
            raise DrillError(
                "restore",
                f"恢复出的成员表有 {members} 个成员（应为 1 个隔离单节点），已中止以免接触原集群",
                logs=inst.log_tail(),
            )
        revision = self._status_revision("restore")
        return revision, info

    def _status_revision(self, phase: str) -> int:
        assert self.instance is not None
        res = self.instance.ctl(
            "endpoint", "status", "-w", "json", timeout=min(10.0, self._remaining(phase))
        )
        if not res.ok:
            raise DrillError(phase, f"读取 endpoint status 失败：{res.tail()}", logs=self._logs())
        try:
            data = _json_from(res)
            if isinstance(data, list):
                data = data[0]
            return int(data["Status"]["header"]["revision"])  # type: ignore[index]
        except (ValueError, KeyError, IndexError, TypeError) as exc:
            raise DrillError(phase, f"endpoint status 输出无法解析：{exc}") from exc

    def _member_count(self) -> int:
        assert self.instance is not None
        res = self.instance.ctl(
            "member", "list", "-w", "json", timeout=min(10.0, self._remaining("restore"))
        )
        if not res.ok:
            raise DrillError("restore", f"读取成员表失败：{res.tail()}", logs=self._logs())
        try:
            data = _json_from(res)
        except ValueError as exc:
            raise DrillError("restore", f"成员表输出无法解析：{exc}") from exc
        members = data.get("members", []) if isinstance(data, dict) else []
        return len(members)

    # -- compact ----------------------------------------------------------

    def _compact(self, revision: int) -> int:
        """确认恢复实例的压缩水位压在“旧 Watch 续订点”之上。

        压缩在 restore 阶段用 `--bump-revision ... --mark-compacted` 一次完成：
        恢复点被抬到“快照 revision 之下、旧 Watch 之后”的下一号，并把该点标为
        已压缩。这样既有键值原样保留，旧 Watch 从 last_revision+1 续订必被拒绝；
        而全量读 revision 本身是压缩水位，从它续订不会被误伤。
        """
        assert self.instance is not None
        if not self.compact_now:
            return -1
        start = self.last_revision + 1
        if start >= revision:
            raise DrillError(
                "compact",
                f"压缩水位 {revision} 未高于旧 Watch 续订点 {start}，"
                "旧 Watch 续订不会收到压缩错误",
            )
        # 非破坏性核对：读一个已确认被压缩的 revision 必须报 compacted。
        res = self.instance.ctl(
            "get", " ", "--from-key", f"--rev={start}", "--limit=1", "-w", "json",
            timeout=min(10.0, self._remaining("compact")),
        )
        text = (res.stdout + "\n" + res.stderr).lower()
        if res.ok or "has been compacted" not in text:
            raise DrillError(
                "compact",
                f"从 revision {start} 读取未返回压缩错误（退出码 {res.returncode}），"
                f"压缩水位未生效：{res.tail()}",
                logs=self._logs(),
            )
        current = self._status_revision("compact")
        if current < revision:
            raise DrillError(
                "compact", f"压缩后 revision 回退（{current} < {revision}）", logs=self._logs()
            )
        return revision

    # -- watch ------------------------------------------------------------

    def _watch_from(
        self,
        revision: int,
        *,
        seconds: float,
        phase: str,
        stop_on_event: bool = False,
    ) -> RunResult:
        """从 revision 起 watch 前缀。

        逐行读取 etcdctl 的 JSON 输出：一到“压缩错误”或（可选）首个事件就停，
        不必等满超时；超时仍未停则视为没收到期望消息。
        """
        assert self.instance is not None
        timeout = min(seconds, self._remaining(phase))
        args: list[str] = [
            self.config.etcdctl_bin, "--endpoints", f"unix://{self.instance.client_sock}",
            "watch", f"--rev={revision}", self.prefix, "--prefix", "-w", "json",
        ]
        try:
            proc = subprocess.Popen(
                args,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                bufsize=1,
                env=_base_env(),
                start_new_session=True,
            )
        except (FileNotFoundError, PermissionError) as exc:
            return RunResult(args, 127, "", f"{type(exc).__name__}: {exc}")

        out_lines: list[str] = []
        err_lines: list[str] = []

        def _drain(stream, sink: list[str]) -> None:
            try:
                for line in stream:
                    sink.append(line)
            except (ValueError, OSError):
                pass

        readers = [
            threading.Thread(target=_drain, args=(proc.stdout, out_lines), daemon=True),
            threading.Thread(target=_drain, args=(proc.stderr, err_lines), daemon=True),
        ]
        for reader in readers:
            reader.start()

        deadline = time.monotonic() + timeout
        stopped_on = ""
        while True:
            if proc.poll() is not None:
                stopped_on = "exit"
                break
            if time.monotonic() >= deadline:
                stopped_on = "timeout"
                break
            parsed = parse_watch_output("".join(out_lines))
            if parsed.get("Canceled"):
                stopped_on = "canceled"
                break
            if stop_on_event and parsed.get("Events"):
                stopped_on = "event"
                break
            time.sleep(0.02)

        if proc.poll() is None:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
                except ProcessLookupError:
                    pass
        for reader in readers:
            reader.join(timeout=1)

        return RunResult(
            args,
            proc.returncode if proc.returncode is not None else -signal.SIGTERM,
            "".join(out_lines),
            "".join(err_lines),
            timed_out=stopped_on == "timeout",
        )

    def _first_watch(self) -> DrillWatchResult:
        start = self.last_revision + 1
        res = self._watch_from(start, seconds=self.config.first_watch_seconds, phase="first_watch")
        parsed = parse_watch_output(res.stdout)
        compact_revision = int(parsed.get("CompactRevision") or 0)
        if bool(parsed.get("Canceled")) and compact_revision > 0:
            return DrillWatchResult(
                phase="first_watch",
                status="compacted",
                start_revision=start,
                compact_revision=compact_revision,
                canceled_reason=compaction_reason(parsed, res),
                events=0,
                event_revisions=[],
                passed=True,
                detail=(
                    f"旧 Watch 从 revision {start} 续订，收到压缩错误"
                    f"（CompactRevision={compact_revision}），符合预期"
                ),
            )
        raise DrillError(
            "first_watch",
            f"旧 Watch 从 revision {start} 续订没有收到压缩错误"
            f"（Canceled={bool(parsed.get('Canceled'))}，CompactRevision={compact_revision}，"
            f"超时={res.timed_out}）",
            logs=(res.tail() + "\n" + self._logs())[-MAX_LOG_TAIL:],
        )

    def _second_watch(self, reread_revision: int, probe: ProbeInfo) -> DrillWatchResult:
        start = reread_revision + 1
        res = self._watch_from(
            start, seconds=self.config.second_watch_seconds, phase="second_watch",
            stop_on_event=True,
        )
        parsed = parse_watch_output(res.stdout)
        compact_revision = int(parsed.get("CompactRevision") or 0)
        if bool(parsed.get("Canceled")) and compact_revision > 0:
            raise DrillError(
                "second_watch",
                f"从 revision {start} 重新订阅竟收到压缩错误"
                f"（CompactRevision={compact_revision}）；全量读基线不应已过期",
                logs=res.tail(),
            )
        events = parsed.get("Events") or []
        event_revisions = [
            int((ev.get("kv") or {}).get("mod_revision", 0)) for ev in events
        ]
        event_keys = [decode_key((ev.get("kv") or {}).get("key")) for ev in events]
        received = probe.key in event_keys and probe.revision in event_revisions
        if not received:
            raise DrillError(
                "second_watch",
                f"从 revision {start} 重新订阅后没有收到探测写入"
                f"（探测键 {probe.key}，revision {probe.revision}；"
                f"实际收到 {len(events)} 个事件）",
                logs=res.tail(),
            )
        return DrillWatchResult(
            phase="second_watch",
            status="event",
            start_revision=start,
            compact_revision=0,
            canceled_reason="",
            events=len(events),
            event_revisions=event_revisions,
            passed=True,
            detail=(
                f"从 revision {start} 重新订阅，收到探测写入"
                f"（{probe.key} @ revision {probe.revision}），符合预期"
            ),
        )

    # -- reread -----------------------------------------------------------

    def _reread(self, phase: str) -> RereadInfo:
        assert self.instance is not None
        end = prefix_range_end(self.prefix_bytes)
        start = self.prefix_bytes
        revision: Optional[int] = None
        pages = 0
        count = 0
        digest = hashlib.sha256()
        returned: list[dict] = []
        while True:
            self._remaining(phase)
            args: list[str | bytes] = [
                self.config.etcdctl_bin, "--endpoints", f"unix://{self.instance.client_sock}",
                "get", start,
            ]
            if end is not None:
                args.append(end)
            else:
                args.append("--from-key")
            args += ["--limit", str(self.config.page_size), "-w", "json"]
            res = _run(args, timeout=min(10.0, self._remaining(phase)))
            if not res.ok:
                raise DrillError(phase, f"全量重读前缀失败：{res.tail()}", logs=self._logs())
            try:
                data = _json_from(res)
            except ValueError as exc:
                raise DrillError(phase, f"全量重读输出无法解析：{exc}") from exc
            if not isinstance(data, dict):
                raise DrillError(phase, "全量重读输出格式异常")
            page_revision = int(data["header"]["revision"])
            if revision is None:
                revision = page_revision
            elif page_revision != revision:
                raise DrillError(
                    phase,
                    f"全量重读期间 revision 发生变化（{revision} → {page_revision}），"
                    "无法确定续订基线",
                )
            kvs = data.get("kvs") or []
            pages += 1
            for kv in kvs:
                key_b64 = kv.get("key", "")
                record = {
                    "key": decode_key(key_b64),
                    "create_revision": int(kv.get("create_revision", 0)),
                    "mod_revision": int(kv.get("mod_revision", 0)),
                    "version": int(kv.get("version", 0)),
                }
                # 摘要覆盖键、revision 与值；响应里只回传前若干条键信息。
                digest.update(
                    json.dumps(
                        [key_b64, record["create_revision"], record["mod_revision"],
                         record["version"], kv.get("value", "")],
                        separators=(",", ":"),
                    ).encode()
                )
                count += 1
                if len(returned) < MAX_RETURNED_ENTRIES:
                    returned.append(record)
            if not kvs or not data.get("more"):
                break
            last_key = base64.b64decode(kvs[-1]["key"])
            start = closure_key(last_key)
            if end is not None and start >= end:
                break
        assert revision is not None
        return RereadInfo(
            revision=revision,
            pages=pages,
            count=count,
            entries=returned,
            entries_truncated=count > len(returned),
            digest_sha256=digest.hexdigest(),
        )

    # -- probe ------------------------------------------------------------

    def _write_probe(self, reread_revision: int) -> ProbeInfo:
        assert self.instance is not None
        if not self.probe_key.startswith(self.prefix):
            raise DrillError(
                "probe_write",
                f"探测键 {self.probe_key} 不在前缀 {self.prefix} 下，前缀 Watch 无法观察到",
            )
        if not self.probe_value:
            raise DrillError("probe_write", "探测值为空")
        if self._key_exists(self.probe_key):
            raise DrillError(
                "probe_write",
                f"探测键 {self.probe_key} 已存在，无法确认观察到的是本次写入；请换一个探测键",
            )
        res = self.instance.ctl(
            "put", self.probe_key, self.probe_value, "-w", "json",
            timeout=min(10.0, self._remaining("probe_write")),
        )
        if not res.ok:
            raise DrillError("probe_write", f"写入探测键失败：{res.tail()}", logs=self._logs())
        try:
            revision = int(_json_from(res)["header"]["revision"])  # type: ignore[index]
        except (ValueError, KeyError, TypeError) as exc:
            raise DrillError("probe_write", f"探测写入结果无法解析：{exc}") from exc
        if revision <= reread_revision:
            raise DrillError(
                "probe_write",
                f"探测写入 revision {revision} 没有大于全量读 revision {reread_revision}",
            )
        return ProbeInfo(
            key=self.probe_key,
            value=self.probe_value,
            revision=revision,
            in_prefix=True,
        )

    def _key_exists(self, key: str) -> bool:
        assert self.instance is not None
        res = self.instance.ctl(
            "get", key, "-w", "json", timeout=min(10.0, self._remaining("probe_write"))
        )
        if not res.ok:
            raise DrillError("probe_write", f"检查探测键是否已存在失败：{res.tail()}")
        try:
            data = _json_from(res)
            return bool(data.get("count", 0)) or bool(data.get("kvs"))  # type: ignore[union-attr]
        except (ValueError, AttributeError) as exc:
            raise DrillError("probe_write", f"检查探测键输出无法解析：{exc}") from exc

    # -- 小工具 -----------------------------------------------------------

    def _auto_probe_key(self) -> str:
        base = self.prefix
        if base and not base.endswith("/"):
            base += "/"
        # 空前缀（全库）时用根下键，保证探测键落在前缀范围内。
        if not base:
            base = "/"
        return f"{base}__etcd-watch-drill-probe__{uuid.uuid4().hex[:8]}"


# ---------------------------------------------------------------------------
# 解析工具
# ---------------------------------------------------------------------------


def parse_watch_output(stdout: str) -> dict:
    """etcdctl watch -w json 逐行输出 JSON；取最后一条含 Events/Canceled 的消息。"""
    parsed: dict = {}
    for line in stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            data = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(data, dict) and ("Events" in data or "Canceled" in data):
            parsed = data
    return parsed


def compaction_reason(parsed: dict, res: RunResult) -> str:
    for line in reversed(res.stderr.splitlines()):
        if "compact" in line.lower():
            return line.strip()
    if parsed.get("Canceled"):
        return "watch is canceled by the server"
    return ""


# ---------------------------------------------------------------------------
# 启动时清理历史残留（进程崩溃时 finally 可能没跑到）
# ---------------------------------------------------------------------------


def cleanup_stale(work_dir: str, *, older_than_seconds: float = 600.0) -> list[str]:
    """删除工作目录下陈旧的 etcd-drill-* 目录（只删本服务自己命名的目录）。"""
    base = work_dir or tempfile.gettempdir()
    removed: list[str] = []
    try:
        names = os.listdir(base)
    except OSError:
        return removed
    now = time.time()
    for name in names:
        if not name.startswith("etcd-drill-"):
            continue
        path = os.path.join(base, name)
        try:
            age = now - os.path.getmtime(path)
        except OSError:
            continue
        if age >= older_than_seconds:
            shutil.rmtree(path, ignore_errors=True)
            if not os.path.exists(path):
                removed.append(path)
    return removed
