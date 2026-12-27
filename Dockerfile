# syntax=docker/dockerfile:1.7
# One image for every place govingest runs: CI gates, tests, Airflow tasks (KubernetesPodOperator) and the
# P3 webhook receivers, on a laptop (kind) or in GKE, EKS or AKS. Multi-architecture: linux/amd64, linux/arm64.
ARG PYTHON_IMAGE=python:3.13-slim-bookworm@sha256:e7eb637a371cde6969075753238611dfda78dc9eeea4b5790708ebf4f1addee7

# OPA v1.23.3: download the official Linux binary for TARGETARCH. Check the binary against the
# published SHA-256 checksum. The official binaries use Go 1.27.5.
FROM --platform=$BUILDPLATFORM ${PYTHON_IMAGE} AS opa
ARG TARGETARCH
ARG OPA_VERSION=1.23.3
ARG OPA_SHA256_amd64=c6baaefd4d426a92ec01dad00aa0602c5c7feada316d6d0939b1222adfeda022
ARG OPA_SHA256_arm64=8b9501c680ffe9dc083fc396a530ae7e6992e57c99b09ef50b52a14ce95dffec
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates \
 && rm -rf /var/lib/apt/lists/*
RUN set -eu; \
    mkdir -p /out; \
    case "$TARGETARCH" in \
      amd64) asset=opa_linux_amd64; sha="$OPA_SHA256_amd64" ;; \
      arm64) asset=opa_linux_arm64; sha="$OPA_SHA256_arm64" ;; \
      *) echo "unsupported TARGETARCH: $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    curl -sSfL -o /out/opa "https://github.com/open-policy-agent/opa/releases/download/v${OPA_VERSION}/${asset}"; \
    echo "${sha}  /out/opa" | sha256sum -c -; \
    chmod 0755 /out/opa

FROM ${PYTHON_IMAGE} AS build
ARG LOCK=requirements.lock
COPY requirements.lock requirements-dev.lock /tmp/
RUN python -m venv /venv && /venv/bin/pip install --no-cache-dir --require-hashes --no-deps -r /tmp/${LOCK}
COPY pyproject.toml LICENSE NOTICE /app/
COPY src /app/src
RUN /venv/bin/pip install --no-cache-dir --no-deps /app

FROM ${PYTHON_IMAGE} AS runtime
LABEL org.opencontainers.image.source="https://github.com/mmccalla/Governed_Data_Ingestion_Patterns" \
      org.opencontainers.image.description="govingest: governed data ingestion patterns P1 to P5" \
      org.opencontainers.image.licenses="Apache-2.0"
RUN groupadd --gid 10001 govingest && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin govingest
COPY --from=build /venv /venv
COPY --from=opa /out/opa /usr/local/bin/opa
RUN rm -rf /venv/lib/python3.13/site-packages/pip /venv/lib/python3.13/site-packages/pip-*.dist-info /venv/bin/pip* \
           /usr/local/lib/python3.13/site-packages/pip /usr/local/lib/python3.13/site-packages/pip-*.dist-info /usr/local/bin/pip* \
           /usr/local/lib/python3.13/ensurepip
COPY LICENSE NOTICE THIRD_PARTY_NOTICES.md /app/
COPY policies /app/policies
COPY schemas /app/schemas
COPY products /app/products
ENV PATH=/venv/bin:$PATH GOVINGEST_REPO=/app PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
USER 10001:10001
ENTRYPOINT ["govingest"]
CMD ["--help"]

# Test image: the runtime plus test tools, tests and source simulators. Built with --target test --build-arg LOCK=requirements-dev.lock
FROM runtime AS test
COPY tests /app/tests
COPY sim /app/sim
COPY deploy /app/deploy
ENTRYPOINT []
CMD ["python", "-m", "pytest", "-q"]
