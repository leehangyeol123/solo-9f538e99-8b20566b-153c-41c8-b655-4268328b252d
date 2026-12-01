"""快照恢复 / 旧 Watch 续订演练的请求、响应模型（Pydantic v2）。"""

from __future__ import annotations

from typing import Literal, Optional

from pydantic import BaseModel, Field, field_validator

Phase = Literal[
    "prepare",
    "restore",
    "compact",
    "first_watch",
    "reread",
    "probe_write",
    "second_watch",
    "cleanup",
]


# ---------------------------------------------------------------------------
# 响应
# ---------------------------------------------------------------------------


class DrillSnapshotInfo(BaseModel):
    """快照与恢复实例的静态信息。"""

    file_name: str = Field(description="提交的快照文件名")
    file_bytes: int = Field(description="快照文件字节数")
    sha256: str = Field(description="快照文件 SHA-256（用于核对未被改动）")
    revision: int = Field(description="快照内的最新 revision（etcdutl snapshot status）")
    total_key: int = Field(description="快照内键总数")
    total_size: int = Field(description="快照内数据大小（字节）")
    app_version: str = Field(description="生成快照的 etcd 版本（快照内记录）")


class DrillWatchResult(BaseModel):
    """一次 Watch 续订的结果。"""

    phase: Literal["first_watch", "second_watch"]
    status: Literal["compacted", "event"] = Field(
        description="compacted=收到压缩错误；event=收到普通事件"
    )
    start_revision: int = Field(description="续订时使用的起始 revision")
    compact_revision: int = Field(description="压缩错误中的 CompactRevision（未压缩为 0）")
    canceled_reason: str = Field(default="", description="服务端取消 Watch 的原因")
    events: int = Field(description="收到的普通事件数（不含压缩错误）")
    event_revisions: list[int] = Field(description="收到事件的 mod_revision 列表")
    passed: bool = Field(description="是否符合演练预期")
    detail: str = Field(description="面向值班员的结果说明")


class RereadInfo(BaseModel):
    """压缩后对前缀的全量重读结果。"""

    revision: int = Field(description="全量读时的集群 revision（作为重新订阅的基线）")
    pages: int = Field(description="分页读取的页数")
    count: int = Field(description="前缀下读到的键数")
    entries: list[dict] = Field(description="前若干个键的摘要（键、create/mod revision、version）")
    entries_truncated: bool = Field(description="entries 是否被截断（键数超过回传上限）")
    digest_sha256: str = Field(description="全部键值内容的 SHA-256 摘要（核对重读结果用）")


class ProbeInfo(BaseModel):
    """重读完成、重新订阅之前写入的探测键。"""

    key: str
    value: str
    revision: int = Field(description="探测写入产生的 revision")
    in_prefix: bool = Field(description="探测键是否位于提交的前缀下")


class CleanupInfo(BaseModel):
    performed: bool = Field(description="本轮实例是否已停止并清理")
    work_dir_removed: bool = Field(description="本轮临时数据目录是否已删除")
    detail: str


class DrillResponse(BaseModel):
    status: Literal["passed", "failed"]
    prefix: str = Field(description="本次重读/续订使用的键前缀")
    last_revision: int = Field(description="旧 Watch 最后完整处理的 revision（请求参数）")
    snapshot: Optional[DrillSnapshotInfo] = None
    etcd_version: Optional[str] = Field(default=None, description="本次实测的 etcd 版本")
    restore_revision: Optional[int] = Field(default=None, description="快照恢复后的 revision")
    compacted_to: Optional[int] = Field(default=None, description="恢复实例被压缩到的 revision")
    first_watch: Optional[DrillWatchResult] = None
    reread: Optional[RereadInfo] = None
    probe: Optional[ProbeInfo] = None
    second_watch: Optional[DrillWatchResult] = None
    cleanup: CleanupInfo
    timings: dict = Field(default_factory=dict, description="各阶段耗时（秒）")
    failed_phase: Optional[Phase] = Field(default=None, description="失败或超时卡在的阶段")
    error: Optional[str] = Field(default=None, description="失败 / 超时的可读原因")
    logs_tail: Optional[str] = Field(default=None, description="失败时本轮 etcd 日志尾部")


# ---------------------------------------------------------------------------
# 失败响应
# ---------------------------------------------------------------------------


class DrillFailure(BaseModel):
    status: Literal["failed"] = "failed"
    prefix: str
    last_revision: int
    failed_phase: Phase
    failed_phase_label: str
    error: str
    cleanup: CleanupInfo
    logs_tail: Optional[str] = None


class CleanupReport(BaseModel):
    removed: list[str]
    detail: str


# ---------------------------------------------------------------------------
# 校验辅助
# ---------------------------------------------------------------------------


class DrillRequestValidation(BaseModel):
    """表单字段（multipart）的校验规则，供 API 层复用。"""

    prefix: str = Field(min_length=1, max_length=512)
    last_revision: int = Field(ge=0)
    probe_key: Optional[str] = Field(default=None, max_length=1024)
    probe_value: Optional[str] = Field(default=None, max_length=4096)

    @field_validator("prefix")
    @classmethod
    def _check_prefix(cls, value: str) -> str:
        if "\x00" in value:
            raise ValueError("前缀不能包含 NUL 字符")
        return value

    @field_validator("probe_key")
    @classmethod
    def _check_probe(cls, value: Optional[str]) -> Optional[str]:
        if value is not None and "\x00" in value:
            raise ValueError("探测键不能包含 NUL 字符")
        return value
