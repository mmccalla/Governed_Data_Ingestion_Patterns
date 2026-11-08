# syntax=docker/dockerfile:1.7
# One image for every place govingest runs: CI gates, tests, Airflow tasks (KubernetesPodOperator) and the
# P3 webhook receivers, on a laptop (kind) or in GKE, EKS or AKS. Multi-architecture: linux/amd64, linux/arm64.
ARG PYTHON_IMAGE=python:3.13-slim-bookworm

FROM ${PYTHON_IMAGE} AS build
ARG TARGETARCH
ARG OPA_VERSION=1.4.2
ARG OPA_SHA256_amd64=2c0ccdbbe0b8e2a5d12d9c42d92f1f34f494ffb32d1f3c4ddc36101be637d66f
ARG OPA_SHA256_arm64=facd6a9ea375c6299701f86b90b470e52305c5726c4f136e2980fa6123ae9613
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates && rm -rf /var/lib/apt/lists/*
RUN set -eu; \
    sha="$( [ "$TARGETARCH" = arm64 ] && echo "$OPA_SHA256_arm64" || echo "$OPA_SHA256_amd64" )"; \
    curl -sSfL -o /usr/local/bin/opa "https://github.com/open-policy-agent/opa/releases/download/v${OPA_VERSION}/opa_linux_${TARGETARCH}_static"; \
    echo "${sha}  /usr/local/bin/opa" | sha256sum -c -; chmod 0755 /usr/local/bin/opa
ARG LOCK=requirements.lock
COPY requirements.lock requirements-dev.lock /tmp/
RUN python -m venv /venv && /venv/bin/pip install --no-cache-dir --require-hashes --no-deps -r /tmp/${LOCK}
COPY pyproject.toml /app/
COPY src /app/src
RUN /venv/bin/pip install --no-cache-dir --no-deps /app

FROM ${PYTHON_IMAGE} AS runtime
LABEL org.opencontainers.image.source="https://github.com/mmccalla/Governed_Data_Ingestion_Patterns" \
      org.opencontainers.image.description="govingest: governed data ingestion patterns P1 to P5" \
      org.opencontainers.image.licenses="Apache-2.0"
RUN groupadd --gid 10001 govingest && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin govingest
COPY --from=build /venv /venv
COPY --from=build /usr/local/bin/opa /usr/local/bin/opa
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
ENTRYPOINT []
CMD ["python", "-m", "pytest", "-q"]
