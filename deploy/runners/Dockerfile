# Self-hosted GitHub Actions runner for the deploy jobs. It runs inside each cluster (Actions Runner Controller),
# so the deploy job reaches the Kubernetes API from inside the cloud network with an in-cluster service account.
# helm and kubectl are checked against the checksum files that their publishers release with each version.
FROM ghcr.io/actions/actions-runner:2.338.2
ARG HELM_VERSION=v3.22.1
ARG KUBECTL_VERSION=v1.37.2
USER root
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl gettext-base git \
 && rm -rf /var/lib/apt/lists/*
RUN set -eu; cd /tmp; \
    curl -sSfLO "https://get.helm.sh/helm-${HELM_VERSION}-linux-amd64.tar.gz"; \
    curl -sSfLO "https://get.helm.sh/helm-${HELM_VERSION}-linux-amd64.tar.gz.sha256sum"; \
    sha256sum -c "helm-${HELM_VERSION}-linux-amd64.tar.gz.sha256sum"; \
    tar -xzf "helm-${HELM_VERSION}-linux-amd64.tar.gz" linux-amd64/helm; install -m 0755 linux-amd64/helm /usr/local/bin/helm; \
    curl -sSfLO "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/amd64/kubectl"; \
    echo "$(curl -sSfL "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/amd64/kubectl.sha256")  kubectl" | sha256sum -c -; \
    install -m 0755 kubectl /usr/local/bin/kubectl; rm -rf /tmp/*
USER runner
