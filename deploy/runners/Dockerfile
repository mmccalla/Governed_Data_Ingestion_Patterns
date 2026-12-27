# Self-hosted GitHub Actions runner for the deploy jobs. It runs inside each cluster (Actions Runner Controller),
# so the deploy job reaches the Kubernetes API from inside the cloud network with an in-cluster service account.
#
# helm and kubectl are built from source at pinned release commits, with the Go libraries that have fixes for
# known vulnerabilities (the same method as OPA in the main Dockerfile). The deploy jobs do not use Docker or npm,
# so the image removes the Docker engine, its plugins and the npm modules of the runner Node.js externals.

FROM golang:1.27.5-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS tools
ARG HELM_VERSION=v3.22.1
ARG HELM_COMMIT=d6c1a0e4027caa6abc7892e7ea9f0cda7447baa3
ARG KUBE_VERSION=v1.37.2
ARG KUBECTL_MODULE_VERSION=v0.37.2
ARG XNET_VERSION=v0.64.0
ARG XTEXT_VERSION=v0.44.0
ARG GOJOSE_VERSION=v4.1.6
ENV CGO_ENABLED=0 GOFLAGS=-trimpath
# helm: the release commit, checked against the tag, with the fixed libraries
RUN git clone --filter=blob:none https://github.com/helm/helm /src/helm \
 && git -C /src/helm checkout --quiet "$HELM_COMMIT" \
 && test "$(git -C /src/helm describe --tags --exact-match)" = "$HELM_VERSION"
WORKDIR /src/helm
RUN go get "golang.org/x/net@${XNET_VERSION}" "golang.org/x/text@${XTEXT_VERSION}" "github.com/go-jose/go-jose/v4@${GOJOSE_VERSION}" \
 && go mod tidy && go mod verify \
 && go build -ldflags="-s -w -X helm.sh/helm/v3/internal/version.version=${HELM_VERSION} -X helm.sh/helm/v3/internal/version.gitCommit=${HELM_COMMIT}" \
      -o /out/helm ./cmd/helm \
 && /out/helm version --short | grep -q "^${HELM_VERSION}"
# kubectl: the main package of the Kubernetes release tag, built against the published k8s.io/kubectl module of
# the same release, with the fixed libraries
RUN git clone --filter=blob:none --no-checkout --depth 1 --branch "$KUBE_VERSION" https://github.com/kubernetes/kubernetes /src/k8s \
 && mkdir -p /src/kubectl && git -C /src/k8s show HEAD:cmd/kubectl/kubectl.go > /src/kubectl/main.go
WORKDIR /src/kubectl
RUN go mod init kubectl \
 && go get "k8s.io/kubectl@${KUBECTL_MODULE_VERSION}" "k8s.io/component-base@${KUBECTL_MODULE_VERSION}" \
      "k8s.io/client-go@${KUBECTL_MODULE_VERSION}" "golang.org/x/net@${XNET_VERSION}" "golang.org/x/text@${XTEXT_VERSION}" \
 && go mod tidy && go mod verify \
 && minor="$(echo "$KUBE_VERSION" | cut -d. -f2)" \
 && go build -ldflags="-s -w -X k8s.io/component-base/version.gitVersion=${KUBE_VERSION} -X k8s.io/component-base/version.gitMajor=1 -X k8s.io/component-base/version.gitMinor=${minor}" \
      -o /out/kubectl . \
 && /out/kubectl version --client | grep -q "${KUBE_VERSION}" \
 && go version -m /out/kubectl | grep -q "golang.org/x/net[[:space:]]*${XNET_VERSION}"

FROM ghcr.io/actions/actions-runner:2.339.1@sha256:c42d2486c3e48af611257202bf1616cceaa916d5b56d5a1c84a5a138d206e84f
USER root
RUN apt-get update && apt-get -y upgrade \
 && apt-get install -y --no-install-recommends ca-certificates curl gettext-base git \
 && rm -rf /var/lib/apt/lists/* \
 && rm -f /usr/bin/docker /usr/bin/dockerd /usr/bin/docker-proxy /usr/bin/docker-init /usr/bin/containerd \
      /usr/bin/containerd-shim-runc-v2 /usr/bin/ctr /usr/bin/runc \
 && rm -rf /usr/local/lib/docker /usr/libexec/docker /home/runner/externals/node*/lib/node_modules
COPY --from=tools /out/helm /out/kubectl /usr/local/bin/
# Helm and kubectl have the same licence (Apache-2.0)
COPY --from=tools /src/helm/LICENSE /usr/share/doc/helm-kubectl/LICENSE
USER runner
