#!/usr/bin/env bash
# Functions for the check scripts in this directory. The caller sets NS and IMAGE.
# Run one govingest command in a pod with the identity and the settings of a pipeline task.
task() {
  local name="$1" args="$2" phase=""
  kubectl -n "$NS" delete pod "$name" --ignore-not-found --wait=true >/dev/null
  kubectl -n "$NS" apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata: {name: $name, labels: {app.kubernetes.io/name: govingest-runner}}
spec:
  serviceAccountName: govingest-runner
  restartPolicy: Never
  securityContext: {runAsNonRoot: true, runAsUser: 10001}
  containers:
    - name: task
      image: $IMAGE
      args: $args
      envFrom: [{configMapRef: {name: govingest-platform}}, {secretRef: {name: govingest-platform-credentials}}]
      env: [{name: GOVINGEST_LAKEKEEPER_TOKEN_FILE, value: /var/run/secrets/lakekeeper/token}]
      volumeMounts:
        - {name: secrets, mountPath: /var/run/secrets/govingest, readOnly: true}
        - {name: tmp, mountPath: /tmp}
        - {name: locations, mountPath: /var/run/govingest/locations, readOnly: true}
        - {name: token, mountPath: /var/run/secrets/lakekeeper, readOnly: true}
  volumes:
    - {name: secrets, secret: {secretName: govingest-secrets}}
    - {name: tmp, emptyDir: {}}
    - {name: locations, configMap: {name: govingest-locations, optional: true}}
    - name: token
      projected:
        sources:
          - serviceAccountToken: {path: token, expirationSeconds: 3600, audience: "https://kubernetes.default.svc"}
EOF
  for _ in $(seq 1 180); do
    phase="$(kubectl -n "$NS" get pod "$name" -o jsonpath='{.status.phase}')"
    case "$phase" in Succeeded|Failed) break ;; esac
    sleep 1
  done
  kubectl -n "$NS" logs "$name"
  [ "$phase" = Succeeded ]
}
expect() { grep -Eq "$2" "$1" || { echo "FAIL: $1 does not contain: $2" >&2; exit 1; }; }
