# syntax=docker/dockerfile:1

FROM ghcr.io/astral-sh/uv:0.12.15 AS uv

FROM python:3.13-slim AS build
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/app/.venv
WORKDIR /src
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project
COPY src ./src
RUN uv sync --frozen --no-dev --no-editable
COPY LICENSE ./
COPY licenses ./licenses
COPY scripts/gen_third_party_licenses.py ./scripts/
RUN /app/.venv/bin/python scripts/gen_third_party_licenses.py \
        --output /licenses/THIRD_PARTY_LICENSES \
        --license-dir /licenses/packages \
        --fallback-texts licenses/fallback \
 && cp LICENSE /licenses/LICENSE \
 && cp licenses/GPL-3.0.txt /licenses/GPL-3.0.txt

# Exports the generated list for the repository copy:
#   docker build --target third-party-licenses --output type=local,dest=. .
FROM scratch AS third-party-licenses
COPY --from=build /licenses/THIRD_PARTY_LICENSES /

FROM python:3.13-slim
ARG VERSION=0.0.0
LABEL org.opencontainers.image.title="mesh-node-mcp" \
      org.opencontainers.image.description="MCP server for managing Meshtastic nodes over TCP and USB/Serial" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.licenses="MIT AND GPL-3.0-only"

# The service account joins dialout so it can open USB serial devices passed in with --device.
RUN groupadd --system --gid 10001 meshnode \
 && useradd --system --uid 10001 --gid meshnode --groups dialout --no-create-home --shell /usr/sbin/nologin meshnode \
 && mkdir -p /config /data \
 && chown meshnode:meshnode /data

COPY --from=build /app/.venv /app/.venv
COPY --from=build /licenses /licenses
ENV PATH=/app/.venv/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    MESH_NODE_MCP_CONFIG=/config/config.yaml

USER meshnode
VOLUME ["/data"]
EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD ["mesh-node-mcp", "healthcheck"]

ENTRYPOINT ["mesh-node-mcp"]
CMD ["serve"]
