# 演练要真跑 etcd 3.6，镜像里必须带 etcd / etcdctl / etcdutl。
# 官方镜像的二进制是静态链接的，直接拷进 python-slim 即可，避免在构建时联网下载。
FROM gcr.io/etcd-development/etcd:v3.6.17@sha256:f84fa13db51b1458a5a51d7eb3fa303c179dd28f5d337935418a5bae4a305e5f AS etcd

FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DRILL_ETCD_BIN=/usr/local/bin/etcd \
    DRILL_ETCDCTL_BIN=/usr/local/bin/etcdctl \
    DRILL_ETCDUTL_BIN=/usr/local/bin/etcdutl \
    DRILL_WORK_DIR=/data/drill

COPY --from=etcd /usr/local/bin/etcd /usr/local/bin/etcd
COPY --from=etcd /usr/local/bin/etcdctl /usr/local/bin/etcdctl
COPY --from=etcd /usr/local/bin/etcdutl /usr/local/bin/etcdutl

WORKDIR /srv

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && mkdir -p /data/drill \
    && etcd --version && etcdctl version && etcdutl version

COPY app ./app

EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
