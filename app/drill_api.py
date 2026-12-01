"""演练 API：/v1/drill/snapshot-restore 与样例快照下载。"""

from __future__ import annotations

import json
import os
import threading
from pathlib import Path
from typing import Optional

from fastapi import APIRouter, File, Form, HTTPException, UploadFile
from fastapi.responses import FileResponse, JSONResponse

from .drill import PHASE_LABELS, DrillConfig, DrillError, DrillRunner, config_from_env
from .schemas_drill import CleanupInfo, DrillFailure, DrillResponse

router = APIRouter(prefix="/v1/drill", tags=["快照恢复演练"])

# 内置样例快照（由 app.sample_snapshot 用 etcd 3.6 生成）。
SAMPLE_SNAPSHOT_PATH = Path(__file__).resolve().parent / "data" / "sample-snapshot.db"
SAMPLE_SNAPSHOT_PREFIX = "/registry/"
SAMPLE_SNAPSHOT_FILE_NAME = "sample-snapshot.db"

# 一次上传的快照上限；超出直接 413，避免占满内存/磁盘。
MAX_SNAPSHOT_BYTES = 64 * 1024 * 1024
# 并发演练上限：每次都会起一个 etcd 进程，超出的请求快速失败。
MAX_CONCURRENT_DRILLS = 2
_drill_slots = threading.BoundedSemaphore(MAX_CONCURRENT_DRILLS)



def config() -> DrillConfig:
    return config_from_env()


def _failure_response(
    exc: DrillError,
    *,
    prefix: str,
    last_revision: int,
    partial: Optional[dict] = None,
) -> JSONResponse:
    body = DrillFailure(
        status="failed",
        prefix=prefix,
        last_revision=last_revision,
        failed_phase=exc.phase,  # type: ignore[arg-type]
        failed_phase_label=PHASE_LABELS.get(exc.phase, exc.phase),
        error=exc.detail,
        cleanup=(partial or {}).get("cleanup")
        or CleanupInfo(performed=False, work_dir_removed=False, detail="未执行清理"),
        logs_tail=exc.logs or None,
    )
    payload = body.model_dump()
    # 失败前已完成的阶段结果也回传，便于判断是哪一步开始不对。
    for key, value in (partial or {}).items():
        if key != "cleanup":
            payload[key] = value
    if exc.timed_out or exc.phase == "cleanup":
        status_code = 504 if exc.timed_out else 500
    elif exc.phase == "prepare":
        status_code = 422
    else:
        status_code = 502
    return JSONResponse(status_code=status_code, content=payload)


@router.get(
    "/sample-snapshot",
    summary="下载内置样例快照（etcd 3.6 / etcdctl 生成）",
    response_class=FileResponse,
)
def download_sample_snapshot() -> FileResponse:
    """下载一个可直接上传给 POST /v1/drill/snapshot-restore 的 etcd 3.6 快照。

    样例快照包含 `/registry/` 下若干个 Kubernetes 风格键；旧 Watch 的
    last_revision 取 `revision - 1` 即可复现“续订收到压缩错误 → 全量重读 →
    探测写入 → 重新订阅收到该写入”的完整流程。
    """
    if not SAMPLE_SNAPSHOT_PATH.is_file():
        raise HTTPException(status_code=404, detail="样例快照未随镜像打包")
    return FileResponse(
        SAMPLE_SNAPSHOT_PATH,
        media_type="application/octet-stream",
        filename=SAMPLE_SNAPSHOT_FILE_NAME,
    )


@router.get(
    "/sample-snapshot/info",
    summary="内置样例快照的元数据（revision、键数、建议 last_revision）",
)
def sample_snapshot_info() -> dict:
    """返回样例快照的 revision、键数与建议的 last_revision，供 /docs 填表。"""
    if not SAMPLE_SNAPSHOT_PATH.is_file():
        raise HTTPException(status_code=404, detail="样例快照未随镜像打包")
    meta = _sample_metadata()
    return {
        "file_name": SAMPLE_SNAPSHOT_FILE_NAME,
        "file_bytes": SAMPLE_SNAPSHOT_PATH.stat().st_size,
        "download_url": "/v1/drill/sample-snapshot",
        "key_prefix": SAMPLE_SNAPSHOT_PREFIX,
        "revision": meta.get("revision"),
        "suggested_last_revision": meta.get("suggested_last_revision"),
        "etcd_version": meta.get("etcd_version"),
    }


@router.post(
    "/snapshot-restore",
    summary="提交快照、键前缀和旧 Watch revision，实跑恢复与续订演练",
    response_model=DrillResponse,
    responses={
        422: {"model": DrillFailure, "description": "输入或快照不可用（prepare 阶段）"},
        502: {"model": DrillFailure, "description": "演练在某个阶段失败"},
        504: {"model": DrillFailure, "description": "总时限用完（超时）"},
        429: {"description": "并发演练已达上限，请稍后重试"},
    },
    openapi_extra={
        "requestBody": {
            "content": {
                "multipart/form-data": {
                    "schema": {
                        "type": "object",
                        "properties": {
                            "snapshot": {
                                "type": "string",
                                "format": "binary",
                                "description": (
                                    "etcdctl snapshot save 生成的快照（etcd 3.6）。"
                                    "省略时使用内置样例快照，便于在 /docs 直接试跑"
                                ),
                            },
                            "key_prefix": {
                                "type": "string",
                                "default": SAMPLE_SNAPSHOT_PREFIX,
                                "description": "要全量重读、旧 Watch 正在监视的键前缀",
                            },
                            "last_revision": {
                                "type": "integer",
                                "minimum": 0,
                                "description": (
                                    "旧 Watch 最后完整处理的 revision。"
                                    "上传真实快照时必填；使用内置样例时可省略（取快照 revision-1）"
                                ),
                            },
                            "probe_key": {
                                "type": "string",
                                "description": "可选：探测键（须位于前缀下），默认自动生成",
                            },
                            "probe_value": {
                                "type": "string",
                                "description": "可选：探测值，默认自动生成",
                            },
                        },
                        "required": [],
                    }
                }
            }
        }
    },
)
def snapshot_restore_drill(
    snapshot: Optional[UploadFile] = File(
        default=None,
        description=(
            "etcdctl snapshot save 生成的 etcd 3.6 快照；省略时使用内置样例快照"
            f"（{SAMPLE_SNAPSHOT_FILE_NAME}），便于在 /docs 直接 Try it out"
        ),
    ),
    key_prefix: str = Form(
        default=SAMPLE_SNAPSHOT_PREFIX,
        description="要全量重读、旧 Watch 正在监视的键前缀（真实快照务必填写实际前缀）",
    ),
    last_revision: Optional[int] = Form(
        default=None,
        ge=0,
        description=(
            "旧 Watch 最后完整处理的 revision；须小于快照 revision。"
            "上传真实快照时必填；使用内置样例时可省略，按快照 revision-1 复现压缩冲突"
        ),
    ),
    probe_key: Optional[str] = Form(
        default=None,
        description="可选：探测键（必须位于 key_prefix 下且尚不存在），默认自动生成唯一键",
    ),
    probe_value: Optional[str] = Form(
        default=None, description="可选：探测值，默认自动生成"
    ),
):
    """用一份 etcd 快照实跑“恢复 → 旧 Watch 续订 → 全量重读 → 探测写入 → 重新订阅”。

    每次调用都会起一个**本机隔离**的单节点 etcd 3.6（私有 unix socket、独立 data-dir、
    独立集群 token），不接触任何现有集群；原快照与其中已有的键值保持不变。
    恢复与整个演练共用同一个总时限；失败或超时会在 `failed_phase` 指出阶段。
    结束时（成功或失败）都会停止实例并删除本轮临时数据。
    """
    if not _drill_slots.acquire(blocking=False):
        raise HTTPException(
            status_code=429,
            detail=f"并发演练已达上限 {MAX_CONCURRENT_DRILLS}，请稍后重试",
        )
    try:
        _validate_form(key_prefix, last_revision, probe_key)
        cfg = config()

        file_name = SAMPLE_SNAPSHOT_FILE_NAME
        data: bytes = b""
        if snapshot is not None and snapshot.filename:
            file_name = os.path.basename(snapshot.filename) or "snapshot.db"
            data = _read_upload(snapshot)
            if not data:
                raise HTTPException(status_code=422, detail="提交的快照是空文件")
            if last_revision is None:
                raise HTTPException(
                    status_code=422,
                    detail=(
                        "上传真实快照时必须提交 last_revision（旧 Watch 最后完整处理的 revision）"
                    ),
                )
        else:
            if not SAMPLE_SNAPSHOT_PATH.is_file():
                raise HTTPException(status_code=500, detail="内置样例快照未打包，无法省略 snapshot")
            data = SAMPLE_SNAPSHOT_PATH.read_bytes()
            if last_revision is None:
                # 样例模式默认落后快照一个 revision，足以触发压缩错误。
                last_revision = max(0, _sample_revision(data) - 1)

        runner = DrillRunner(
            cfg,
            snapshot_bytes=data,
            file_name=file_name,
            key_prefix=key_prefix,
            last_revision=last_revision,
            probe_key=probe_key,
            probe_value=probe_value,
        )
        try:
            outcome = runner.run()
        except DrillError as exc:
            return _failure_response(
                exc,
                prefix=key_prefix,
                last_revision=last_revision,
                partial=getattr(runner, "partial", {}),
            )

        response = DrillResponse(
            status="passed",
            prefix=key_prefix,
            last_revision=last_revision,
            snapshot=outcome.snapshot,
            etcd_version=outcome.etcd_version,
            restore_revision=outcome.restore_revision,
            compacted_to=outcome.compacted_to,
            first_watch=outcome.first,
            reread=outcome.reread,
            probe=outcome.probe,
            second_watch=outcome.second,
            cleanup=outcome.cleanup,
            timings=outcome.timings,
        )
        return JSONResponse(status_code=200, content=response.model_dump())
    finally:
        _drill_slots.release()


# ---------------------------------------------------------------------------
# 表单校验 / 上传读取
# ---------------------------------------------------------------------------


def _validate_form(prefix: str, last_revision: Optional[int], probe_key: Optional[str]) -> None:
    problems: list[str] = []
    if not prefix:
        problems.append("key_prefix 不能为空")
    if len(prefix.encode("utf-8")) > 512:
        problems.append("key_prefix 过长（上限 512 字节）")
    if "\x00" in prefix:
        problems.append("key_prefix 不能包含 NUL 字符")
    if last_revision is not None and last_revision < 0:
        problems.append("last_revision 不能为负数")
    if probe_key is not None:
        if "\x00" in probe_key:
            problems.append("probe_key 不能包含 NUL 字符")
        if len(probe_key.encode("utf-8")) > 1024:
            problems.append("probe_key 过长（上限 1024 字节）")
        if not probe_key.startswith(prefix):
            problems.append(f"probe_key 必须位于 key_prefix（{prefix}）下")
        elif probe_key == prefix:
            problems.append("probe_key 不能等于 key_prefix 本身")
    if problems:
        raise HTTPException(status_code=422, detail=problems)


def _read_upload(upload: UploadFile) -> bytes:
    # 先读一条上限多一点，判断是否超限，避免把超大文件整个吞进内存。
    data = upload.file.read(MAX_SNAPSHOT_BYTES + 1)
    if len(data) > MAX_SNAPSHOT_BYTES:
        raise HTTPException(
            status_code=413,
            detail=f"快照超过上限 {MAX_SNAPSHOT_BYTES // (1024 * 1024)} MiB",
        )
    return data


def _sample_metadata() -> dict:
    meta = SAMPLE_SNAPSHOT_PATH.with_suffix(".json")
    try:
        return json.loads(meta.read_text())
    except (OSError, ValueError):
        return {}


def _sample_revision(data: bytes) -> int:
    """内置样例快照的 revision（读取同目录元数据；无法读取时返回 0）。"""
    _ = data
    try:
        return int(_sample_metadata()["revision"])
    except (KeyError, TypeError, ValueError):
        return 0
