# oh-my-hindsight Unified Multi-Stage Dockerfile
#
# Non-invasively builds from the pinned upstream/hindsight submodule, installs
# hindsight-ext-composite + all extensions/* packages, assembles Control Plane
# patches/overlay/extension UIs via scripts/apply-overlay.sh, and launches the
# API via omh-bootstrap using OMH_ENABLED_EXTENSIONS.
#
# Targets:
#   standalone (default) - Unified API + extensions + patched Control Plane
#   api-only             - Backend API + extensions + omh-bootstrap
#   cp-only              - Patched Control Plane only (Alpine)
#
# Build args:
#   INCLUDE_LOCAL_MODELS=true/false  (default: true)
#   PRELOAD_ML_MODELS=true/false     (default: true, requires INCLUDE_LOCAL_MODELS=true)
#   NEXT_PUBLIC_BASE_PATH=""         (optional reverse-proxy sub-path)

ARG PRELOAD_ML_MODELS=true
ARG INCLUDE_LOCAL_MODELS=true

# =============================================================================
# Stage 1: API + Extensions Builder
# =============================================================================
FROM python:3.11-slim AS api-builder

ARG INCLUDE_LOCAL_MODELS

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    g++ \
    curl \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir uv

COPY upstream/hindsight/pyproject.toml upstream/hindsight/uv.lock ./
COPY upstream/hindsight/hindsight-all/pyproject.toml ./hindsight-all/
COPY upstream/hindsight/hindsight-api/pyproject.toml ./hindsight-api/
COPY upstream/hindsight/hindsight-api-slim/pyproject.toml ./api/
COPY upstream/hindsight/hindsight-api-slim/README.md ./api/
COPY upstream/hindsight/hindsight-all-slim/pyproject.toml ./hindsight-all-slim/
COPY upstream/hindsight/hindsight-dev/pyproject.toml ./hindsight-dev/
COPY upstream/hindsight/hindsight-clients/python/pyproject.toml ./hindsight-clients/python/
COPY upstream/hindsight/hindsight-embed/pyproject.toml ./hindsight-embed/
RUN ln -s api hindsight-api-slim

ENV UV_PROJECT_ENVIRONMENT=/app/api/.venv
RUN if [ "$INCLUDE_LOCAL_MODELS" = "true" ]; then \
        uv sync --locked --package hindsight-api-slim --no-install-package hindsight-api-slim --extra local-ml --extra embedded-db; \
    else \
        uv sync --locked --package hindsight-api-slim --no-install-package hindsight-api-slim --extra embedded-db; \
    fi

WORKDIR /app/api
COPY upstream/hindsight/hindsight-api-slim/hindsight_api ./hindsight_api

WORKDIR /app
RUN if [ "$INCLUDE_LOCAL_MODELS" = "true" ]; then \
        uv sync --locked --package hindsight-api-slim --extra local-ml --extra embedded-db; \
    else \
        uv sync --locked --package hindsight-api-slim --extra embedded-db; \
    fi

# Install hindsight-ext-composite (omh-bootstrap) and all standalone extension packages together,
# constrained against upstream's locked venv packages and ignoring dev-only uv.sources paths.
COPY extensions/ /app/extensions/
RUN uv pip freeze --python /app/api/.venv/bin/python \
      | grep -vE '^(#|-e |hindsight-api-slim([= @]|$))' > /tmp/upstream-constraints.txt && \
    set -- "/app/extensions/hindsight-ext-composite" && \
    for ext_dir in /app/extensions/*/; do \
      [ -f "${ext_dir}pyproject.toml" ] || continue; \
      [ "$(basename "${ext_dir}")" = "hindsight-ext-composite" ] && continue; \
      set -- "$@" "${ext_dir}"; \
    done && \
    uv pip install --python /app/api/.venv/bin/python --no-sources -c /tmp/upstream-constraints.txt "$@" && \
    rm -f /tmp/upstream-constraints.txt && \
    uv pip check --python /app/api/.venv/bin/python && \
    test -x /app/api/.venv/bin/omh-bootstrap && \
    test -x /app/api/.venv/bin/omh-worker

# =============================================================================
# Stage 2: Control Plane Source Assembler (reuses scripts/apply-overlay.sh)
# =============================================================================
FROM node:24-slim AS cp-assembler

RUN apt-get update && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY scripts/apply-overlay.sh ./scripts/apply-overlay.sh
COPY control-plane/ ./control-plane/
COPY extensions/ ./extensions/
COPY upstream/hindsight/package.json upstream/hindsight/package-lock.json ./upstream/hindsight/
COPY upstream/hindsight/hindsight-clients/typescript ./upstream/hindsight/hindsight-clients/typescript/
COPY upstream/hindsight/hindsight-control-plane ./upstream/hindsight/hindsight-control-plane/

RUN bash scripts/apply-overlay.sh --source-only --target /assembled

# =============================================================================
# Stage 3: TypeScript SDK Builder
# =============================================================================
FROM node:24-slim AS sdk-builder

WORKDIR /app
COPY --from=cp-assembler /assembled/package.json /assembled/package-lock.json ./
COPY --from=cp-assembler /assembled/hindsight-clients/typescript ./hindsight-clients/typescript/

RUN npm ci --ignore-scripts -w @vectorize-io/hindsight-client \
    && npm run build -w @vectorize-io/hindsight-client

# =============================================================================
# Stage 4: Control Plane Builder
# =============================================================================
FROM node:24-slim AS cp-builder

WORKDIR /app/memory-poc
COPY --from=cp-assembler /assembled/package.json /assembled/package-lock.json ./
COPY --from=cp-assembler /assembled/hindsight-control-plane/package.json ./hindsight-control-plane/
COPY --from=cp-assembler /assembled/hindsight-clients/typescript/package.json ./hindsight-clients/typescript/

RUN for attempt in 1 2 3; do \
      npm ci --ignore-scripts -w @vectorize-io/hindsight-control-plane \
      && node -e 'for (const m of ["lightningcss", "@tailwindcss/oxide"]) require(m); require(require.resolve("@swc/core", { paths: ["node_modules/next-intl"] }))' \
      && break; \
      [ "$attempt" -lt 3 ] || exit 1; \
      echo "native bindings missing after npm ci, retrying ($attempt)"; \
    done

COPY --from=sdk-builder /app/hindsight-clients/typescript ./hindsight-clients/typescript/
COPY --from=cp-assembler /assembled/hindsight-control-plane ./hindsight-control-plane/

WORKDIR /app/memory-poc/hindsight-control-plane
ARG NEXT_PUBLIC_BASE_PATH=""
ENV NEXT_PUBLIC_BASE_PATH="${NEXT_PUBLIC_BASE_PATH}"

RUN npm exec -- next build
RUN STANDALONE_ROOT=$(dirname "$(find .next/standalone -path '*/node_modules' -prune -o -name 'server.js' -print -quit)") && \
    mkdir -p standalone && \
    cp -r "$STANDALONE_ROOT"/* standalone/ && \
    cp -r "$STANDALONE_ROOT"/.next standalone/.next && \
    if [ -d ".next/standalone/node_modules" ] && [ "$STANDALONE_ROOT" != ".next/standalone" ]; then \
      cp -r .next/standalone/node_modules standalone/node_modules; \
    fi && \
    cp -r .next/static standalone/.next/static && \
    mkdir -p standalone/public && \
    cp -r public/* standalone/public/ 2>/dev/null || true && \
    test -f standalone/server.js || (echo "ERROR: server.js missing!" && exit 1) && \
    test -f standalone/.next/BUILD_ID || (echo "ERROR: BUILD_ID missing!" && exit 1)

# =============================================================================
# Stage 5: Final Image - API Only
# =============================================================================
FROM python:3.11-slim AS api-only

WORKDIR /app

RUN apt-get update && apt-get upgrade -y \
    && apt-get install -y --no-install-recommends \
    procps \
    libssl3 \
    libgssapi-krb5-2 \
    libossp-uuid16 \
    && (apt-get install -y --no-install-recommends libicu72 2>/dev/null || apt-get install -y --no-install-recommends libicu74 2>/dev/null || apt-get install -y --no-install-recommends libicu76 2>/dev/null || true) \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir uv \
    && pip uninstall --yes setuptools wheel

RUN useradd -m -s /bin/bash hindsight

COPY --chown=hindsight:hindsight --from=api-builder /app/api /app/api
COPY --chown=hindsight:hindsight upstream/hindsight/docker/standalone/start-all.sh /app/start-all.sh
COPY --chown=hindsight:hindsight docker/entrypoint.sh /app/entrypoint.sh
COPY --chown=hindsight:hindsight docker/omh-bin/ /app/omh-bin/
RUN chmod +x /app/start-all.sh /app/entrypoint.sh /app/omh-bin/*

USER hindsight
RUN mkdir -p /home/hindsight/.pg0 && chmod 755 /home/hindsight

ENV PATH="/app/omh-bin:/app/api/.venv/bin:${PATH}"

ARG PRELOAD_ML_MODELS
ARG INCLUDE_LOCAL_MODELS
RUN if [ "$PRELOAD_ML_MODELS" = "true" ] && [ "$INCLUDE_LOCAL_MODELS" = "true" ]; then \
    /app/api/.venv/bin/python -c "\
import os; os.environ['HF_HUB_DOWNLOAD_TIMEOUT'] = '600'; \
from sentence_transformers import SentenceTransformer, CrossEncoder; \
from huggingface_hub import snapshot_download; \
SentenceTransformer('BAAI/bge-small-en-v1.5'); \
CrossEncoder('hindsight-ai/hs-rerank-1'); \
snapshot_download('google/embeddinggemma-2')"; \
    fi

EXPOSE 8888

ENV HINDSIGHT_API_HOST=0.0.0.0
ENV HINDSIGHT_API_PORT=8888
ENV HINDSIGHT_API_LOG_LEVEL=info
ENV HINDSIGHT_ENABLE_API=true
ENV HINDSIGHT_ENABLE_CP=false
ENV PYTHONUNBUFFERED=1
ENV TRANSFORMERS_VERBOSITY=error
ENV HF_HUB_VERBOSITY=error
ENV TOKENIZERS_PARALLELISM=false

CMD ["/app/entrypoint.sh"]

# =============================================================================
# Stage 6: Final Image - Control Plane Only
# =============================================================================
FROM node:24-alpine AS cp-only

WORKDIR /app
COPY --from=sdk-builder /app/hindsight-clients/typescript /app/sdk
WORKDIR /app/control-plane
COPY --from=cp-builder /app/memory-poc/hindsight-control-plane/standalone ./
COPY --from=cp-builder /app/memory-poc/hindsight-control-plane/.next/static ./.next/static
COPY --from=cp-builder /app/memory-poc/hindsight-control-plane/public ./public
RUN node -e "require('/app/control-plane/node_modules/sharp')"

WORKDIR /app
COPY upstream/hindsight/docker/standalone/start-all.sh /app/start-all.sh
RUN chmod +x /app/start-all.sh \
    && apk upgrade --no-cache && apk add --no-cache bash \
    && [ -e /usr/local/lib/node_modules/npm ] \
    && rm -rf /usr/local/lib/node_modules/npm /usr/local/bin/npm /usr/local/bin/npx \
    && ! command -v npm

EXPOSE 9999

ENV NODE_ENV=production
ENV HINDSIGHT_CP_DATAPLANE_API_URL=http://localhost:8888
ENV HINDSIGHT_ENABLE_API=false
ENV HINDSIGHT_ENABLE_CP=true

CMD ["/app/start-all.sh"]

# =============================================================================
# Stage 7: Final Image - Unified Standalone (API + Extensions + Control Plane)
# =============================================================================
FROM python:3.11-slim AS standalone

WORKDIR /app

RUN apt-get update && apt-get upgrade -y \
    && apt-get install -y --no-install-recommends \
    procps \
    libssl3 \
    libgssapi-krb5-2 \
    libossp-uuid16 \
    && (apt-get install -y --no-install-recommends libicu72 2>/dev/null || apt-get install -y --no-install-recommends libicu74 2>/dev/null || apt-get install -y --no-install-recommends libicu76 2>/dev/null || true) \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir uv \
    && pip uninstall --yes setuptools wheel

COPY --from=cp-builder /usr/local/bin/node /usr/local/bin/node
COPY --from=cp-builder /usr/local/LICENSE /usr/local/LICENSE
RUN node --version && ! command -v npm \
    && useradd -m -s /bin/bash hindsight

COPY --chown=hindsight:hindsight --from=api-builder /app/api /app/api
COPY --chown=hindsight:hindsight --from=sdk-builder /app/hindsight-clients/typescript /app/sdk

WORKDIR /app/control-plane
COPY --chown=hindsight:hindsight --from=cp-builder /app/memory-poc/hindsight-control-plane/standalone ./
COPY --chown=hindsight:hindsight --from=cp-builder /app/memory-poc/hindsight-control-plane/.next/static ./.next/static
COPY --chown=hindsight:hindsight --from=cp-builder /app/memory-poc/hindsight-control-plane/public ./public

WORKDIR /app
COPY --chown=hindsight:hindsight upstream/hindsight/docker/standalone/start-all.sh /app/start-all.sh
COPY --chown=hindsight:hindsight docker/entrypoint.sh /app/entrypoint.sh
COPY --chown=hindsight:hindsight docker/omh-bin/ /app/omh-bin/
RUN chmod +x /app/start-all.sh /app/entrypoint.sh /app/omh-bin/*

USER hindsight
RUN mkdir -p /home/hindsight/.pg0 && chmod 755 /home/hindsight

ENV PATH="/app/omh-bin:/app/api/.venv/bin:${PATH}"

ARG PRELOAD_ML_MODELS
ARG INCLUDE_LOCAL_MODELS
RUN if [ "$PRELOAD_ML_MODELS" = "true" ] && [ "$INCLUDE_LOCAL_MODELS" = "true" ]; then \
    /app/api/.venv/bin/python -c "\
import os; os.environ['HF_HUB_DOWNLOAD_TIMEOUT'] = '600'; \
from sentence_transformers import SentenceTransformer, CrossEncoder; \
from huggingface_hub import snapshot_download; \
SentenceTransformer('BAAI/bge-small-en-v1.5'); \
CrossEncoder('hindsight-ai/hs-rerank-1'); \
snapshot_download('google/embeddinggemma-2')"; \
    fi

EXPOSE 8888 9999

ENV HINDSIGHT_API_HOST=0.0.0.0
ENV HINDSIGHT_API_PORT=8888
ENV HINDSIGHT_API_LOG_LEVEL=info
ENV NODE_ENV=production
ENV HINDSIGHT_CP_DATAPLANE_API_URL=http://localhost:8888
ENV HINDSIGHT_ENABLE_API=true
ENV HINDSIGHT_ENABLE_CP=true
ENV PYTHONUNBUFFERED=1
ENV TRANSFORMERS_VERBOSITY=error
ENV HF_HUB_VERBOSITY=error
ENV TOKENIZERS_PARALLELISM=false

CMD ["/app/entrypoint.sh"]
