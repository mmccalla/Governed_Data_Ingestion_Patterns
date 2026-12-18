# syntax=docker/dockerfile:1.7
# One image for every place govingest runs: CI gates, tests, Airflow tasks (KubernetesPodOperator) and the
# P3 webhook receivers, on a laptop (kind) or in GKE, EKS or AKS. Multi-architecture: linux/amd64, linux/arm64.
ARG PYTHON_IMAGE=python:3.13-slim-bookworm

# OPA from source: the v1.22.2 release with golang.org/x/net v0.62.0, which fixes CVE-2026-78661. No OPA release
# had the fix on 8 November 2026. Go module checksums (go.sum, sum.golang.org) verify every dependency.
FROM --platform=$BUILDPLATFORM golang:1.27.3-bookworm AS opa
ARG TARGETOS=linux
ARG TARGETARCH
ARG OPA_COMMIT=482d9e368c2ddfed67ced59259fa6a247bb5f1e5
ARG XNET_VERSION=v0.62.0
RUN git clone --filter=blob:none https://github.com/open-policy-agent/opa /src \
 && git -C /src checkout --quiet "$OPA_COMMIT" \
 && test "$(git -C /src rev-parse HEAD)" = "$OPA_COMMIT" \
 && test "$(git -C /src describe --tags --exact-match)" = v1.22.2
WORKDIR /src
RUN go get "golang.org/x/net@${XNET_VERSION}" && go mod tidy && go mod verify
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/opa . \
 && go version -m /out/opa | grep -q "golang.org/x/net[[:space:]]*${XNET_VERSION}"

FROM ${PYTHON_IMAGE} AS build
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
COPY --from=opa /out/opa /usr/local/bin/opa
RUN rm -rf /venv/lib/python3.13/site-packages/pip /venv/lib/python3.13/site-packages/pip-*.dist-info /venv/bin/pip* \
           /usr/local/lib/python3.13/site-packages/pip /usr/local/lib/python3.13/site-packages/pip-*.dist-info /usr/local/bin/pip* \
           /usr/local/lib/python3.13/ensurepip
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
