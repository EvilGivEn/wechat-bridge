ARG BASE_IMAGE=python:3.11-slim
FROM ${BASE_IMAGE}

ARG APT_MIRROR=""
ARG PIP_INDEX_URL=""

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=Asia/Shanghai \
    WECHAT_BRIDGE_TIMEZONE=Asia/Shanghai \
    WECHAT_BRIDGE_HOST=0.0.0.0 \
    WECHAT_BRIDGE_PORT=8765 \
    WECHAT_BRIDGE_DATA_DIR=/data

WORKDIR /app

RUN if [ -n "${APT_MIRROR}" ]; then \
        sed -i "s|http://deb.debian.org/debian|https://${APT_MIRROR}/debian|g" /etc/apt/sources.list.d/debian.sources; \
    fi \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        tzdata \
        curl \
    && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml README.md /app/
COPY src/ /app/src/

RUN pip install --no-cache-dir ${PIP_INDEX_URL:+-i "${PIP_INDEX_URL}"} . \
    && useradd --create-home --uid 10001 bridge \
    && mkdir -p /data/sdk-state /data/media /data/tmp_outbound \
    && chown -R bridge:bridge /app /data

VOLUME ["/data"]
EXPOSE 8765

USER bridge

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8765/v1/health || exit 1

CMD ["wechat-bridge", "serve"]
