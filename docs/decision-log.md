# Decision log

This page records engineering decisions for Governed Data Ingestion Patterns. Each entry uses the same five parts:

1. **Observation**
2. **Decision required**
3. **Impact**
4. **Choice taken**
5. **What was implemented**

The entries use only facts from merged pull requests, commits and pages in this repository. T7 and the approved regions stay unchanged: `local`, `europe-west2`, `uksouth`, `eu-west-2`.

Related pages: [live GCP end-to-end test](live-gcp-e2e-test.md), [FinOps](finops.md).

## PR #3 — Live GCP `us-central1` test fixes

Pull request [#3](https://github.com/mmccalla/Governed_Data_Ingestion_Patterns/pull/3) merged as commit `c639db6` on 19 December 2026. The live test ran at commit `a354842`. The full record is in [docs/live-gcp-e2e-test.md](live-gcp-e2e-test.md).

### T7 data-residency gate in `us-central1`

**Observation.** In `us-central1`, the latest run of each of the five pipelines stopped with `RunBlocked: publish denied: T7 failed`. T1 to T6 and T8 passed. Only T7 failed. `GOVINGEST_REGION` was `us-central1`. The platform data and the five pipeline specifications approve only `local`, `europe-west2`, `uksouth` and `eu-west-2`.

**Decision required.** The team had to decide if `us-central1` becomes an approved region, or if T7 stays as the data-residency gate.

**Impact.** If the approved list changes, publication can occur in a region that the product contracts do not allow. If T7 stays, a live test in `us-central1` cannot publish. That denial is the expected result of the gate in this region.

**Choice taken.** Keep T7 and the approved regions unchanged. Do not add `us-central1` to the approved regions. A later test in `europe-west2` is the planned publication test.

**What was implemented.** Pull request #3 records the T7 result. It does not change the T7 policy or the approved regions. A live retest in `us-central1` is still necessary. In that retest, the five pipelines must still stop at T7.

### Workload Identity binding before the cluster existed

**Observation.** The first Terraform deployment failed with `Error 400: Identity Pool does not exist (governed-data-ingest-patterns.svc.id.goog)`. The resource `google_service_account_iam_member.wi` had no dependency on `google_container_cluster.this`. The cluster creates the identity pool.

**Decision required.** The team had to decide if the Workload Identity binding waits for the GKE cluster.

**Impact.** Terraform can create the binding before the identity pool exists. The first apply then fails. The binding covers `govingest-runner`, `govingest-receiver`, `lakekeeper` and `govingest-secrets-reader`.

**Choice taken.** Make the Workload Identity binding depend on the GKE cluster.

**What was implemented.** `deploy/terraform/gcp/main.tf` sets `depends_on = [google_container_cluster.this]` on `google_service_account_iam_member.wi`. `tests/test_deploy.py` checks that dependency. A live retest is still necessary.

### Node disks exceeded the SSD quota

**Observation.** Cluster creation failed with `Quota 'SSD_TOTAL_GB' exceeded. Limit: 250.0 in region us-central1.` The node pool used `e2-standard-4` and did not set `disk_type` or `disk_size_gb`. GKE 1.24 and later uses `pd-balanced` boot disks of 100 GB by default. A regional cluster places the node pool in three zones. The default request is 300 GB.

**Decision required.** The team had to decide the boot disk type and size for the GKE nodes.

**Impact.** Default balanced boot disks use `SSD_TOTAL_GB`. The project quota in `us-central1` was 250 GB. PersistentVolumeClaims for Kafka and Postgres still use balanced disks by default and still need SSD quota.

**Choice taken.** Use `pd-standard` boot disks of 100 GB. Keep the data volumes on PersistentVolumeClaims. 100 GB is the GKE default size.

**What was implemented.** The cluster resource and the node pool in `deploy/terraform/gcp/main.tf` set `disk_type = "pd-standard"` and `disk_size_gb = 100`. `tests/test_deploy.py` checks these values. A live retest is still necessary.

### Node pool exceeded the CPU quota

**Observation.** Node-pool creation failed with `Insufficient project quota to satisfy request: resource "CPUS_ALL_REGIONS": request requires '12.0' and is short '1.0'. project has a quota of '12.0' with '11.0' available.` A regional cluster with `node_count = 1` places one `e2-standard-4` node in each of three zones. Those nodes use 12 vCPUs. The bastion uses more vCPUs.

**Decision required.** The team had to decide if the repository changes zone placement, or if the project quota must cover the regional design.

**Impact.** The default three-zone placement needs 12 vCPUs for the node pool, plus every other virtual machine in the project. A two-zone test workaround is not the repository design.

**Choice taken.** Keep the regional three-zone design. Do not set `node_locations` in the repository. Document the CPU quota that the deployment needs.

**What was implemented.** Pull request #3 adds documentation only for this failure. `deploy/README.md` states that `CPUS_ALL_REGIONS` must be higher than 12 vCPUs plus the other virtual machines. A live retest with the default three-zone placement is still necessary.

### Cloud Build and BuildKit

**Observation.** The first Cloud Build run, `720a4706-14f7-44e9-851a-6f506d6d05c9`, failed at `FROM --platform=$BUILDPLATFORM` with `failed to parse platform : "" is an invalid component of ""`. The log showed the legacy Docker builder. `.github/workflows/deploy.yml` uses Buildx.

**Decision required.** The team had to decide if the `Dockerfile` or the deploy workflow must change, or if the image build must use BuildKit.

**Impact.** `BUILDPLATFORM` comes from BuildKit. The legacy builder does not supply that value. The repository workflow already uses Buildx.

**Choice taken.** Treat this as a test-environment build setting. Do not change the `Dockerfile` or the deploy workflow for this failure.

**What was implemented.** Pull request #3 makes no repository code change for this failure. The documentation states that an image build needs BuildKit: use Buildx, or set `DOCKER_BUILDKIT=1`. The second build, `f2888ce5-0142-4051-b9c2-cf359e659de4`, succeeded in the test environment after `DOCKER_BUILDKIT=1`.

### Airflow 3.2.2 ConfigMap AtomicWriter loop

**Observation.** The first Airflow Helm installation failed with `Error: context deadline exceeded`. The DAG processor log showed `RuntimeError: Detected recursive loop when walking DAG directory /opt/airflow/dags`. Kubernetes mounts a ConfigMap with the AtomicWriter layout. Airflow 3.2.2 walks that layout with links followed. Chart 1.22.0 still defaults to Airflow 3.2.2. Airflow 3.4.1 includes the fix.

**Decision required.** The team had to decide the Airflow version and the wait order after the DAG ConfigMap exists.

**Impact.** The DAG processor crash loop stops Helm from becoming ready. Airflow cannot load the DAGs. The generated `.airflowignore` file is not sufficient on Airflow 3.2.2.

**Choice taken.** Keep chart 1.22.0. Set Airflow to 3.4.1. Wait until ConfigMap `govingest-dags` exists, then upgrade Airflow, then wait for `airflow-dag-processor`.

**What was implemented.** `deploy/helm/airflow-values.yaml` sets `defaultAirflowTag` and `airflowVersion` to `3.4.1`. `deploy/app/deploy.sh` waits for the ConfigMap and for `airflow-dag-processor`. `tests/test_deploy.py` checks the Airflow version fields. A clean live installation is still necessary.

### Report pod `serviceAccountName`

**Observation.** The report job failed with `403 Forbidden: Permission 'storage.objects.list' denied` on the evidence bucket. The end-to-end log recorded `report_ok=0`. `deploy/e2e.sh` started the report pod with `kubectl run` and did not set `serviceAccountName`. The `default` Kubernetes service account has no Workload Identity annotation. The evidence bucket grants `roles/storage.objectViewer` to `govingest-runner`.

**Decision required.** The team had to decide the identity of the report pod.

**Impact.** The report step cannot list the evidence bucket. The pipeline pods already use `govingest-runner`. Granting bucket permissions to `default` would widen access.

**Choice taken.** Run the report pod as `govingest-runner`. Do not grant bucket permissions to the `default` service account.

**What was implemented.** The report pod in `deploy/e2e.sh` sets `serviceAccountName` to `govingest-runner`. `tests/test_deploy.py` checks that setting. A live retest of the report step is still necessary.

### Missing `partner.json` and early P5 run

**Observation.** The first `partner-sales-p5` run failed with `RESTError: NoSuchWarehouseException: A warehouse 'partner' does not exist`. The GCP, AWS and Azure overlays contained only `govingest.json`. The local overlay contained `govingest.json` and `partner.json`. `AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION` was `False`. A scheduled P5 run started at 18:46:55 London time. The partner seed job completed at 18:48:05 London time.

**Decision required.** The team had to decide how each cloud overlay creates warehouse `partner`, and when Airflow may start a DAG.

**Impact.** P5 cannot read partner data if Lakekeeper has no warehouse `partner`. A scheduled DAG can start before the seed jobs complete.

**Choice taken.** Create warehouse `partner` in each cloud overlay. Create DAGs in the paused state. Seed the sources, check that warehouse `partner` exists, then unpause the DAGs.

**What was implemented.** Each cloud overlay contains `partner.json`. Airflow creates DAGs in the paused state. `deploy/e2e.sh` seeds the sources, checks `GET /management/v1/warehouse` for `"name":"partner"`, then unpauses and triggers the DAGs. Pull request #4 later stops `deploy/app/deploy.sh` from unpausing a DAG. A live retest is still necessary.

## PR #4 — DAG unpause order and FinOps controls

Pull request [#4](https://github.com/mmccalla/Governed_Data_Ingestion_Patterns/pull/4) merged as commit `5e1cba9` on 19 December 2026. The cost controls are in [docs/finops.md](finops.md).

### Keep cloud DAGs paused until sources and warehouse `partner` are ready

**Observation.** The live test showed that a scheduled `partner-sales-p5` run started before the partner seed job completed. Pull request #3 created DAGs in the paused state. A cloud deployment still needed a rule that keeps the DAGs paused until the sources and warehouse `partner` are ready.

**Decision required.** The team had to decide if `deploy/app/deploy.sh` unpauses DAGs after the application is ready, or if the DAGs stay paused until an operator confirms that the sources are ready.

**Impact.** An early DAG run can fail, or it can process incomplete source data. The seed job needs ConfigMap `govingest-platform`, which the application deployment creates. The seed job therefore cannot run before the application deployment.

**Choice taken.** Keep the five DAGs paused by default. Do not unpause a DAG in `deploy/app/deploy.sh`. Unpause each DAG only after the source warehouses and the source data are ready, and after `GET /management/v1/warehouse` shows `"name":"partner"`.

**What was implemented.** Commit `ba81f40` keeps DAGs paused until sources and the partner warehouse are ready. `deploy/helm/airflow-values.yaml` sets `AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION` to `True`. `deploy/app/deploy.sh` does not unpause a DAG. `deploy/e2e.sh` seeds the sources, checks for warehouse `partner`, then unpauses. `tests/test_deploy.py` checks the pause order. The pipeline schedules stay unchanged.

### Live teardown findings, teardown script and orphan check

**Observation.** The live teardown on 19 December 2026 found three blocks. `terraform destroy` stopped with `retentionPolicyNotMet` on `landing` and on `evidence`. Both policies were unlocked. Before teardown, the project had nine `pvc-*` disks. GKE keeps PersistentVolume disks if cluster deletion starts first. The bucket `<project>_cloudbuild` was not in the Terraform state.

**Decision required.** The team had to decide how an operator removes leftover test resources, and if teardown starts from an automatic exit trap.

**Impact.** Unlocked retention policies block `terraform destroy`. Leftover `pvc-*` disks continue to bill. An out-of-state Cloud Build bucket stays after destroy. An automatic deletion can delete the evidence of a failed test.

**Choice taken.** Add an idempotent teardown script and a read-only orphan check. The operator starts each script. There is no automatic kill switch and no automatic exit trap.

**What was implemented.** Commits `0157095` and `b92aa32` add `deploy/finops/orphan-check.sh` and `deploy/finops/teardown.sh`. The teardown script deletes PVCs or remaining `pvc-*` disks, clears an unlocked retention policy, runs `terraform destroy`, and deletes the Cloud Build bucket. The orphan check lists leftover billable test resources and exits `0` only if none stay. `docs/finops.md` records the live teardown learnings.

### Budget, test TTL, soft delete, and shutdown versus full teardown

**Observation.** Mark set the monthly budget cap to `$100`. A budget alert does not stop spending. The target test TTL is 1 hour. Live Google Cloud list prices on 19 December 2026 show that a regional GKE control plane costs `$0.10/hour` even when the cluster has 0 nodes. After a shutdown, the control plane and the disks continue to bill. In `us-central1`, shutdown cost is about `$0.132-$0.137/h`. A shutdown that stays in place can cost about `$100/month`. Google recommends buckets without soft delete for temporary data.

**Decision required.** The team had to decide the budget action, the test TTL, the soft-delete values, and if a live test ends with a shutdown or with a full teardown.

**Impact.** An alerts-only budget does not stop spend. Soft delete keeps deleted objects and can continue to bill. A shutdown leaves a regional GKE control plane and persistent disks. A full teardown after each run is the stop control. The analysis, the evidence capture and the learnings must finish before teardown.

**Choice taken.** Use one alerts-only monthly budget of `$100`. Do not disable billing from the budget. Use a 1-hour test TTL. Finish the analysis, the evidence capture and the learnings before teardown. Set soft delete to `0` on `work` and `warehouse` for an ephemeral test. Keep the 7-day default on `evidence` and `landing`. Use shutdown only for a short same-day pause of 2 hours at most. Run the full teardown at the end of the day, before any overnight pause, and after the analysis work is complete.

**What was implemented.** Commits `89a4e43` and `e3bec17` add GCP cost labels, configurable soft delete on the temporary buckets, and the FinOps documentation. `temporary_bucket_soft_delete_seconds` defaults to `604800`. For an ephemeral test, set that variable to `0`. This repository has no `budget.tf`, no shutdown script and no restart script. There is no automatic kill switch and no automatic exit trap.

## This pull request — CI gates G12, G13 and G14

This pull request starts from `main` at commit `5e1cba9`. The `deploy` workflow on that commit failed gates G12, G13 and G14.

### G12: `filelock` 4.2.9

**Observation.** Gate G12 runs `pip-audit` on `requirements.lock` and `requirements-dev.lock` with `--strict`. `requirements.lock` had no known vulnerabilities. `requirements-dev.lock` had `filelock==4.2.9`. Pull request #4 recorded `Found 30 known vulnerabilities in 1 package` for `filelock` 4.2.9.

**Decision required.** The team had to decide if G12 ignores these advisories, or if the development lock file upgrades `filelock`.

**Impact.** Gate G12 fails. The `ci` workflow and the `deploy` workflow cannot pass. An ignore entry would hide known vulnerabilities.

**Choice taken.** Upgrade `filelock` to `4.7.0` in `requirements-dev.lock`. Keep `requirements.lock` unchanged. Do not add an ignore entry for these CVEs.

**What was implemented.** This pull request compiles `requirements-dev.lock` with `uv pip compile` and `--upgrade-package filelock`. Only the `filelock` block changes, from 4.2.9 to 4.7.0, with new hashes. `requirements.lock` stays unchanged.

### G13: `usr/local/bin/opa` and the runner image

**Observation.** Gate G13 scans the `govingest` image and the runner image. Pull request #4 recorded `Total: 9 (HIGH: 9, CRITICAL: 0)` in `usr/local/bin/opa`. The `Dockerfile` built OPA v1.22.2 from source with `golang:1.27.3-bookworm` and `golang.org/x/net` v0.62.0. The runner image built `helm` v3.22.1 and `kubectl` v1.37.2 with the same Go image and `x/net` version. The scan of `govingest:dev` stopped the gate, so CI did not scan the runner image. After the OPA and Go library fixes, a local scan of `govingest-runner:dev` still reported HIGH findings in the .NET packages of `ghcr.io/actions/actions-runner:2.338.2`.

**Decision required.** The team had to decide how the images remove the HIGH findings in OPA, `helm` and `kubectl`.

**Impact.** Gate G13 fails. After an OPA fix, the runner image can still fail on the same Go libraries. An ignore entry would hide known vulnerabilities.

**Choice taken.** Download the official OPA v1.23.3 Linux binary for each target architecture and check the published SHA-256 checksum. Use OPA 1.23.3 in CI. Build `helm` and `kubectl` with `golang:1.27.5-bookworm`, `golang.org/x/net` v0.64.0 and `golang.org/x/text` v0.44.0. Keep the pinned `helm` and `kubectl` source commits. Use `ghcr.io/actions/actions-runner:2.339.1`, which contains the fixed .NET packages. Do not add Trivy ignore entries for these CVEs.

**What was implemented.** The `Dockerfile` downloads `opa_linux_amd64` or `opa_linux_arm64` for OPA v1.23.3 and checks the SHA-256 values `c6baaefd4d426a92ec01dad00aa0602c5c7feada316d6d0939b1222adfeda022` (amd64) and `8b9501c680ffe9dc083fc396a530ae7e6992e57c99b09ef50b52a14ce95dffec` (arm64). `.github/workflows/gates.yml` sets `setup-opa` to 1.23.3. `deploy/runners/Dockerfile` uses `golang:1.27.5-bookworm`, `XNET_VERSION=v0.64.0`, `XTEXT_VERSION=v0.44.0` and `ghcr.io/actions/actions-runner:2.339.1`.

### G14: `AWS-0104` EKS node egress

**Observation.** Gate G14 scans HIGH and CRITICAL misconfigurations. The EKS module `terraform-aws-modules/eks/aws` version `~> 20.0` adds the recommended node rule `egress_all` with `cidr_blocks = ["0.0.0.0/0"]`. The `.trivyignore.yaml` entry for `AWS-0104` expired on 2026-12-08. Trivy then reports `AWS-0104` as CRITICAL. The AWS Terraform has no VPC endpoints. The platform pulls images from `quay.io`, `ghcr.io` and `docker.io`. `.trivyignore.yaml` also accepts `AWS-0040` until 2027-05-08.

**Decision required.** The team had to choose Option A or Option B. Option A sets VPC-only egress and adds VPC endpoints and ECR image mirroring. Option B keeps the current AWS EKS node egress and renews the documented `AWS-0104` exception.

**Impact.** Option A can clear `AWS-0104` with no ignore entry. This repository has no live AWS test today. Untested VPC-only egress can stop node image pulls and AWS API calls. Option B keeps the exception. Option B does not ship untested AWS Terraform. A live GCP retest can proceed after the CI gates pass. `AWS-0040` must stay in `.trivyignore.yaml`.

**Choice taken.** Mark chose Option B. Keep the current AWS EKS node egress. Do not ship untested AWS VPC endpoint Terraform. Renew the documented `AWS-0104` exception until `2027-05-08`, aligned with `AWS-0040`. Track Option A for a future live AWS test.

**What was implemented.** `.trivyignore.yaml` keeps the `AWS-0104` entry and sets `expired_at: 2027-05-08`. The comment states that EKS nodes pull images and call AWS APIs through the NAT gateway, and that tightening to VPC-only egress, VPC endpoints and ECR image mirroring is tracked for a future live AWS test. The `AWS-0040` entry stays unchanged. This pull request does not change the AWS Terraform, T7, the approved regions, or the GCP Terraform controls.

## This pull request — Retest findings from us-central1 at commit 41b54fb

This pull request starts from `main` at commit `41b54fb`. The retest in `us-central1` at that commit found six problems. The design specification v2 gives one fix for each problem.

### Airflow log PVC size and the SSD quota

**Observation.** In the retest in `us-central1`, the claim `logs-airflow-scheduler-0` stayed `Pending`. The event was `Quota 'SSD_TOTAL_GB' exceeded. Limit: 250.0 in region us-central1.` Airflow chart 1.22.0 uses `100Gi` for each of the two log claims. The platform claims used `120Gi`, and the triggerer claim used `100Gi`.

**Decision required.** The team had to decide the size of the Airflow log claims, and if the log claims keep persistence.

**Impact.** With the default size, the Airflow installation cannot complete in a region with an SSD quota of 250 GiB. A test workaround set the two claims to `10Gi`.

**Choice taken.** Set `workers.celery.persistence.size` and `triggerer.persistence.size` to `10Gi` in `deploy/helm/airflow-values.yaml`. Keep log persistence. Use the current parameter name, because `workers.persistence.size` is deprecated.

**What was implemented.** `deploy/helm/airflow-values.yaml` sets both log volume sizes to `10Gi`. `deploy/README.md` documents the PVC budget. `tests/test_deploy.py` checks the values.

### Helm wait and diagnostics in the platform installation

**Observation.** The Airflow Helm installation stopped with `Error: context deadline exceeded`. `deploy/platform/install.sh` line 85 uses `--timeout 15m --wait`. The error did not show the PVC state.

**Decision required.** The team had to decide if the timeout changes, and how the script shows the cause of a failed wait.

**Impact.** The operator had to find the quota error by hand. The three operator Helm commands use the default timeout of 5 minutes, with no explicit value.

**Choice taken.** Keep `--timeout 15m --wait` for Airflow. After a Helm error, print the PVCs and their events, then exit 1. Add `--timeout 15m` to the operator Helm commands.

**What was implemented.** `deploy/platform/install.sh` prints PVC diagnostics after an Airflow Helm failure, and all Helm commands have explicit timeouts. `tests/test_deploy.py` checks these changes.

### Trailing newline in the Terraform output env_file

**Observation.** `terraform output -raw env_file` wrote a file with no newline at the end. When the operator added `SUPPLIER_SFTP_URL`, the value joined the last line. `deploy/app/deploy.sh` did not substitute `SUPPLIER_SFTP_URL`.

**Decision required.** The team had to decide if Terraform adds the newline, or if only the documentation changes.

**Impact.** A joined line keeps a placeholder value. A seed job or a pipeline can then fail.

**Choice taken.** Add a newline at the end of the `env_file` value in the GCP, AWS and Azure Terraform roots. Add a newline check to the deployment documentation.

**What was implemented.** Each Terraform root appends `\n` to the `env_file` output. `deploy/README.md` and `deploy/env/README.md` tell the operator to check that the file ends with a newline. `tests/test_deploy.py` checks the output format.

### Concurrent creation of the position store tables

**Observation.** One `crm-accounts-p2` task pod failed with `psycopg.errors.UniqueViolation` on `pg_type_typname_nsp_index` for `govingest_position`. Airflow retried the task, and the retry ended at T7.

**Decision required.** The team had to decide how concurrent task pods create the position store tables without an error.

**Impact.** A task fails and uses one retry. With more concurrent pods, more tasks can fail.

**Choice taken.** Take a transaction-level advisory lock with `pg_advisory_xact_lock` before the DDL, in one transaction.

**What was implemented.** `src/govingest/position.py` takes advisory lock `7304911001` and runs the DDL in one transaction. `tests/test_units.py` adds a concurrency test with 8 processes.

### Retention policy key in the teardown script

**Observation.** `deploy/finops/teardown.sh` did not clear the unlocked retention policies on `landing` and on `evidence`. `terraform destroy` then stopped with `retentionPolicyNotMet`. The script did a test for the key `"retentionPolicy"`. `gcloud storage buckets describe` returns `retention_policy`.

**Decision required.** The team had to decide how the script reads the retention policy and its lock state.

**Impact.** Teardown cannot complete without manual steps. The fake gcloud in the tests used the key `"retentionPolicy"`, so the tests did not find the fault.

**Choice taken.** Read the values with the projections `value(retention_policy.retentionPeriod)` and `value(retention_policy.isLocked)`. Clear the policy only if the lock value is `False`. Stop for each other lock value. Change the fake gcloud to the live keys and the live values.

**What was implemented.** `deploy/finops/teardown.sh` uses gcloud projections. The script stops if the lock state is not `False`. `tests/test_finops.py` has a fake that returns the live keys, and tests for empty lock state and no retention policy.

### Disk zone format in the teardown script

**Observation.** The teardown ran on a machine without kubectl access, so it used the disk fallback. The fallback deleted none of the 9 `pvc-*` disks. `gcloud compute disks list` returned each zone as a full URL, and the script compared the zone with the pattern `"${REGION}-"*`.

**Decision required.** The team had to decide how the script reads the zone, and if the fallback stays.

**Impact.** The `pvc-*` disks stayed after teardown and continued to bill. The operator deleted them by hand.

**Choice taken.** List the disks with `value(name,zone.basename())`, and read the two columns with `read -r disk zone`, which splits at the tab character. Keep the Kubernetes path and the disk fallback. Record both paths in the documentation.

**What was implemented.** `deploy/finops/teardown.sh` uses `zone.basename()` and `read -r disk zone`. `tests/test_finops.py` has a fake that returns tab-separated columns with full zone URLs, and tests for disks in a different region and disks without a zone.

## This pull request — Hardened v2 teardown (europe-west2 findings)

This pull request starts from `main` at commit `3647b6b`. The teardown in `europe-west2` on 19 December 2026 found three defects. The design specification v2 gives a fix for each defect.

### Unified post-destroy disk cleanup for Mode A and Mode B

**Observation.** Mode B in `europe-west2` stopped with `The disk resource is already being used by`. Compute Engine permits disk deletion only when `users[]` is empty. Mode B assumed that an unreachable `kubectl` means the cluster is gone. With a private GKE endpoint, the cluster and its node VMs can still run. Mode A also had a deadlock: `kubectl delete pvc --all -A --wait=false` without deleting pods left PVCs in `Terminating` while the `kubernetes.io/pvc-protection` finaliser held them.

**Decision required.** The team had to decide if Mode A and Mode B keep separate disk deletion paths, or if both modes use unified post-destroy disk cleanup.

**Impact.** Mode B can try to delete attached disks and fail. Mode A can deadlock on the `pvc-protection` finaliser. Both modes leave billable disks behind.

**Choice taken.** Use unified post-destroy disk cleanup for Mode A and Mode B (Option 1, recommended). Both modes delete `pvc-*` disks after `terraform destroy`, when the cluster is gone and the disks are detached.

**What was implemented.** `deploy/finops/teardown.sh` removes the broken Mode A pre-destroy PVC wait. Both modes now run `terraform destroy` first, then delete remaining regional `pvc-*` disks with a bounded poll. The commit ID will be filled after merge.

### Single-call retention lock rule with empty isLocked handling

**Observation.** Run 2 in `europe-west2` stopped with `the lock state of the retention policy is not clear (value: '')`. Live bucket metadata shows `retentionPeriod` and `effectiveTime` without `isLocked`. Google Cloud SDK defaults an absent `isLocked` key to `False`. The two-call approach in v1 (one call for period, one call for locked) could fail if the lock state was empty.

**Decision required.** The team had to decide if the script uses one call or two calls to read the retention policy and lock state, and how the script treats an empty lock state.

**Impact.** Two calls double the API round trips and can give inconsistent results. An empty lock state on an unlocked bucket blocks teardown.

**Choice taken.** Use one `gcloud storage buckets describe` call with `value[separator="|"](retention_policy.retentionPeriod,retention_policy.isLocked)`. Treat empty `isLocked` the same as `False`.

**What was implemented.** `deploy/finops/teardown.sh` uses `clear_retention_if_unlocked` with one describe call and `IFS='|'` to split the result. Empty, `False` and `false` all clear the policy. `True` and `true` stop the script. Any other value stops the script. The commit ID will be filled after merge.

### Bounded poll with error handling for pvc-* disk cleanup

**Observation.** The v1 disk cleanup used `pvc_disk_list || true` and did not handle API errors, `404 NotFound` on late CSI deletion, or `already being used by` on attached disks. It also did not log `lastDetachTimestamp` for timing analysis.

**Decision required.** The team had to decide how the script handles disk list errors, disk delete errors and the shared deadline.

**Impact.** API errors hidden by `|| true` can leave disks behind without a clear message. A `404` on delete stops the script when the disk was already deleted. An `already being used by` error stops the script when the disk will detach soon.

**Choice taken.** Use one shared deadline for all disks. Handle `404 NotFound` as already deleted. Handle `already being used by` with a retry within the deadline. Stop on other errors. Log `lastDetachTimestamp` for timing analysis.

**What was implemented.** `deploy/finops/teardown.sh` uses `delete_regional_pvc_disks` with `value[separator="|"](name,zone.basename(),users,lastDetachTimestamp)`. It logs each disk with its `users` and `lastDetachTimestamp`. It handles `not found`, `was not found` and `already being used by` errors. It stops on IAM and network errors. The commit ID will be filled after merge.

### Cloud Build soft-delete bounded poll

**Observation.** The v1 script used `sleep "$SOFT_DELETE_WAIT"` (default 30 seconds) before deleting the Cloud Build bucket. This fixed wait can be too short or too long.

**Decision required.** The team had to decide if the script uses a fixed sleep or a bounded poll on `retentionDurationSeconds`.

**Impact.** A fixed sleep can fail if the update takes longer. A bounded poll can confirm when the update is complete.

**Choice taken.** Replace the fixed 30-second sleep with a bounded poll on `soft_delete_policy.retentionDurationSeconds` (Option 1, recommended). Poll until the value is 0 or empty, bounded by `GOVINGEST_SOFT_DELETE_WAIT` (default 30 seconds).

**What was implemented.** `deploy/finops/teardown.sh` polls `soft_delete_policy.retentionDurationSeconds` after setting `--soft-delete-duration=0`. It deletes the bucket when the value is 0 or empty. The commit ID will be filled after merge.

## Pre-public hardening v2 — locked decisions D1 to D4

On 22 December 2026 the owner locked Option 1 for D1, D2, D3 and D4. The choices are `1, 1, 1, 1`.

### D1. P3 key hold replay path

**Observation.** When a P3 payment event goes to quarantine, later events for the same key wait in `key_hold/` and `govingest_held_key`. `govingest release` deleted the hold row without publishing held records. That stranded data.

**Decision required.** The team had to decide how an operator republishes held events for one key.

**Impact.** A release without replay loses completeness. A Kafka re-enqueue can interleave with live webhooks for the same key.

**Choice taken.** Option 1. Add `govingest replay <spec> --key <val>` with a PostgreSQL advisory lock, `bypass_held_key`, atomic step-11 hold deletion, and a guard in `govingest release` that refuses to clear a hold while records exist in `key_hold/`. Option 2 stops silent data loss but leaves no built-in redrive path. Option 3 causes out-of-order interleaving with live webhooks.

**Authoritative basis.** EIP Resequencer, EIP Invalid Message Channel, EIP Dead Letter Channel, Confluent Dead Letter Stream, AWS SQS DLQ redrive, Google Cloud Pub/Sub ordering, EDM CDMC Controls 11 and 13, NIST SP 800-53 `SI-10` and `AU-9`.

**What was implemented.** `src/govingest/cli.py` adds `replay` and `release`. `src/govingest/runner.py` accepts `bypass_held_key`. `src/govingest/position.py` writes holds and deletes one hold in the same transaction as the position update. `govingest release` exits `1` when held records remain and `--force` is absent.

### D2. ARC runner RBAC split

**Observation.** `deploy/runners/rbac.yaml` granted `cluster-admin` to the ARC deploy runner because `install.sh` installed cluster-scoped operators inside CI.

**Decision required.** The team had to decide how CI deploys the platform without cluster-wide write rights.

**Impact.** `cluster-admin` in CI violates least privilege. Operator upgrades then move outside CI.

**Choice taken.** Option 1. Split one-time operator install into `deploy/platform/install-operators.sh`. Pass `--skip-operators` in cloud CI deploys. Keep `helm repo add apache-airflow` outside `--skip-operators`. Delete `cluster-admin`. Grant `govingest-deployer` a namespaced Role in `govingest` plus a read-only ClusterRole. Option 2 keeps broad CRD write rights in CI. Option 3 keeps a privileged runner identity in CI.

**Authoritative basis.** Kubernetes RBAC Good Practices, CIS Kubernetes Benchmark 5.1.1, 5.1.3 and 5.1.8, OWASP Kubernetes Top 10 `K03`, OWASP `CICD-SEC-2`, NIST SP 800-53 `AC-5` and `AC-6`, GitHub Actions secure use reference.

**What was implemented.** `deploy/platform/install-operators.sh` installs Strimzi, CloudNativePG and External Secrets. Cloud deploy jobs call `install.sh <cloud> --skip-operators`. `deploy/runners/rbac.yaml` creates namespaces `arc-runners` and `govingest`, the namespaced Role, and ClusterRole `govingest-deployer-read`.

### D3. Lakekeeper authentication

**Observation.** Lakekeeper ran without authentication on port `8181`. Any pod that could reach it could mutate Iceberg catalog metadata.

**Decision required.** The team had to decide if the reference platform enables Lakekeeper authentication or relies on network isolation alone.

**Impact.** Network location alone does not imply trust. An unauthenticated catalogue fails Zero Trust.

**Choice taken.** Option 1. Enable Lakekeeper Kubernetes ServiceAccount JWT authentication with `LAKEKEEPER__ENABLE_KUBERNETES_AUTHENTICATION=true` on the overlays. Inject projected ServiceAccount tokens into the PyIceberg REST client and the setup job. Keep NetworkPolicy isolation. Add a negative authentication test that expects HTTP `401` or `403`. Option 2 leaves Blocker 11 open.

**Authoritative basis.** Lakekeeper Production Checklist and Authentication guide, Lakekeeper `v0.14.3` configuration field `enable_kubernetes_authentication`, NIST SP 800-207 Tenets 2 and 6, OWASP `API2:2023`, OWASP `K07`, AWS Well-Architected `SEC05-BP02`, EDM CDMC Controls 7 and 9, design document `D18` and `DP6`.

**What was implemented.** Overlays set the Lakekeeper Kubernetes authentication variables that the `v0.14.3` image accepts. `src/govingest/platform.py` reads the projected token. `deploy/e2e.sh` sends an unauthenticated Lakekeeper request and requires `401` or `403`. Local overlay also enables this authentication so the kind end-to-end run can execute the negative test.

### D4. Terraform VPC and PrivateLink scope

**Observation.** The design document required private endpoints (`PC7`, `D18`, `DP6`, `B6`). Reference Terraform does not build full hub-and-spoke VPCs, NAT gateways and PrivateLink, PSC or Private Endpoints across all three clouds.

**Decision required.** The team had to decide if this release implements private endpoints in Terraform or documents them as enterprise landing-zone prerequisites.

**Impact.** False implementation claims mislead reviewers. Full private networking cannot be live-tested on AWS or Azure today and adds always-on cost.

**Choice taken.** Option 1. Keep `PC7`, `D18`, `DP6` and `B6` as required enterprise controls. Remove claims that reference Terraform implements `B6` private endpoints. Add a Reference Implementation vs Enterprise Landing-Zone Scope table. Option 2 is uneven across clouds. Option 3 is valid for a production landing zone and is out of scope for this reference repository.

**Authoritative basis.** NIST SP 800-53 `SC-7`, Google Cloud, AWS and Azure Well-Architected Security Pillars, Microsoft Cloud Adoption Framework Landing Zones, EDM CDMC Controls 4 and 9.

**What was implemented.** `docs/Governed_Data_Ingestion_Patterns.md` keeps the enterprise controls, removes the false Terraform claims, and adds the scope table. Track C also aligns CI identity, PROV-O, SP2, T2, T6, T8 and the Trivy exception table with the code.

## This pull request — GKE Dataplane V2 for NetworkPolicy enforcement

This pull request starts from `main`. On 23 December 2026 a live installation in `europe-west2` stopped because cluster DNS queries timed out. The approved hardened v2 specification selects GKE Dataplane V2 and a GCP-only metadata egress overlay.

### GKE Dataplane V2 for NetworkPolicy enforcement

**Observation.** On 23 December 2026 in `europe-west2`, `deploy/platform/install.sh gcp --skip-operators` timed out while it waited for `clusters/platform-pg`. The wait ran on a GKE `1.36.6` cluster. GKE is Google Kubernetes Engine. That cluster used legacy Calico. Calico is the legacy GKE network policy plugin. It uses `iptables` in the Linux kernel. Terraform had `datapath_provider = ""`. NodeLocal DNSCache was enabled. NodeLocal DNSCache is a GKE add-on that runs a DNS cache Pod on each node. From `platform-pg-1` in namespace `govingest`, UDP and TCP port 53 queries to the `kube-dns` Service IP `10.30.0.10` timed out. Queries to the node IP `10.10.0.6` also timed out. Queries to the `kube-dns` Pod IP `10.20.1.16` succeeded. A Pod in namespace `default` resolved `10.30.0.10`. A full egress audit also found that no `NetworkPolicy` permitted egress to the GKE metadata server. Workload Identity Federation needs that server for Google Cloud Storage access. Workload Identity Federation lets a Kubernetes ServiceAccount get short-lived Google Cloud tokens without a key file. A `NetworkPolicy` is a Kubernetes object that permits or denies Pod network traffic.

**Authoritative basis.** The decision uses these official pages:

- Google Cloud GKE network policy: https://docs.cloud.google.com/kubernetes-engine/docs/how-to/network-policy
- Google Cloud GKE Dataplane V2 concepts: https://docs.cloud.google.com/kubernetes-engine/docs/concepts/dataplane-v2
- Google Cloud GKE Dataplane V2 how-to: https://docs.cloud.google.com/kubernetes-engine/docs/how-to/dataplane-v2
- Google Cloud NodeLocal DNSCache: https://docs.cloud.google.com/kubernetes-engine/docs/how-to/nodelocal-dns-cache
- Google Cloud network policy logging: https://docs.cloud.google.com/kubernetes-engine/docs/how-to/network-policy-logging
- Google Cloud Workload Identity Federation for GKE: https://docs.cloud.google.com/kubernetes-engine/docs/how-to/workload-identity
- HashiCorp Terraform `google_container_cluster`: https://registry.terraform.io/providers/hashicorp/google/latest/docs/resources/container_cluster

GKE Dataplane V2 is the GKE network dataplane that uses Cilium and eBPF. eBPF is a Linux kernel facility that runs packet programs. Google Cloud names GKE Dataplane V2 as the recommended network plugin for all GKE clusters. GKE Dataplane V2 enforces `NetworkPolicy` in the kernel through Cilium and eBPF. Terraform sets this plugin with `datapath_provider = "ADVANCED_DATAPATH"`.

NodeLocal DNSCache Pods do not use `hostNetwork` mode on GKE Dataplane V2 when Cloud DNS for GKE is off. `hostNetwork` mode is a Pod setting that places the Pod on the node network. Cloud DNS for GKE is off when `dns_config` is empty.

GKE Dataplane V2 forbids a Pod IP or a Service IP in `ipBlock.cidr`. For Workload Identity Federation, GKE Dataplane V2 requires egress to `169.254.169.254/32` on TCP ports `80` and `8080`. Legacy Calico requires egress to `169.254.169.252/32` on TCP ports `987` and `988`.

`NetworkLogging` is available only on GKE Dataplane V2. The default value is off. An operator must change the cluster-scoped `NetworkLogging` object. That operator step is outside the least-privilege CI deployer. EDM Council CDMC does not prescribe Kubernetes `NetworkPolicy` or network policy logs. CDMC is therefore not a deciding factor between the options. Dataplane V2 logging supplies an available audit-evidence mechanism after an operator enables it.

GKE rejects the legacy `network_policy` setting on a Dataplane V2 cluster. The error text is `Enabling NetworkPolicy for clusters with DatapathProvider=ADVANCED_DATAPATH is not allowed`. Terraform provider `6.50.0` does not catch this combination in `terraform validate`. GKE can enable Dataplane V2 only when it creates a new cluster.

**Decision required.** The team had to select a DNS and metadata-egress design for GKE Standard. The selection criteria are:

1. DNS works on GKE Standard.
2. The base `NetworkPolicy` manifests stay portable across `kind`, GKE, EKS and AKS.
3. The design follows the Google recommended plugin.
4. The design supports optional policy verdict logging.
5. The design enforces least privilege.
6. The change is small and testable.

All six options need a Workload Identity metadata egress rule. The six candidate options are:

1. **Option 1 (Recommended).** Enable GKE Dataplane V2. Keep the label-based `allow-dns-egress` policy. Add a GCP Workload Identity metadata overlay for Dataplane V2 (`169.254.169.254/32`, TCP ports `80` and `8080`).
2. **Option 2.** Keep legacy Calico. At install time, add an `ipBlock` for `<kube-dns Service IP>/32`. Add a Calico metadata overlay (`169.254.169.252/32`, TCP ports `987` and `988`).
3. **Option 3.** Keep legacy Calico. Disable NodeLocal DNSCache. Add a Calico metadata overlay.
4. **Option 4.** Enable GKE Dataplane V2. Disable NodeLocal DNSCache. Add a Dataplane V2 metadata overlay. This option is a fallback if the live DNS test fails.
5. **Option 5.** Enable GKE Dataplane V2. Permit namespace-wide egress to `kube-system` on port 53. Add a Dataplane V2 metadata overlay. This option is a fallback if the live DNS test fails.
6. **Option 6.** Use Cloud DNS for GKE. This option is out of scope because it changes the DNS architecture.

Option 1 keeps the portable label-based DNS policy and uses the recommended plugin. Option 2 puts a cluster-specific Service IP into policy and cannot stay portable. Option 3 disables a GKE DNS cache that GKE Standard now enables by default on current versions. Option 4 and Option 5 remain fallbacks if live DNS on Option 1 fails. Option 6 changes DNS architecture and is outside this change.

**Impact.** Option 1 gives these benefits. GKE Dataplane V2 enforces `NetworkPolicy` without the legacy Calico add-on. The base DNS policy can stay label-based. The GCP overlay can permit metadata egress only for the workloads that need Google Cloud Storage tokens. Optional `NetworkLogging` becomes available after an operator enables it.

Option 1 has these disadvantages. `datapath_provider` cannot change on an existing cluster. A rollback must recreate the cluster. Label-based DNS on Dataplane V2 with NodeLocal DNSCache is still a hypothesis until a live test confirms it.

Known least-privilege deviations stay in place. Some existing rules permit TCP `443` and TCP `6443` by port only. `govingest-receiver` still has a latent Workload Identity annotation and IAM binding. This pull request records that item for a separate follow-up. The GCP metadata overlay does not include `govingest-receiver`, because that ServiceAccount sets `automountServiceAccountToken: false` and the receiver writes only to Kafka.

Hypothesis H1 is that label-based DNS egress to Pods with labels `k8s-app` in `{kube-dns, node-local-dns}` continues to work on GKE Dataplane V2 with NodeLocal DNSCache. H1 stays a hypothesis until a live test verifies it.

The rollback procedure is to revert the merge commit and recreate the cluster. `datapath_provider` cannot change in place.

**Choice taken.** Mark McCalla approved Option 1 on 23 December 2026 after cognitive bias, logical fallacy and reflective audits.

**What was implemented.** This pull request changes or adds these four files:

1. `deploy/terraform/gcp/main.tf` removes the `network_policy { enabled = true }` block and sets `datapath_provider = "ADVANCED_DATAPATH"`.
2. `deploy/platform/overlays/gcp/network-policies.yaml` adds three GCP-only egress policies for the Dataplane V2 metadata server.
3. `deploy/platform/overlays/gcp/kustomization.yaml` adds `network-policies.yaml` to `resources`. A Kustomize overlay is a Kustomize configuration that adds or changes manifests for one environment.
4. `docs/decision-log.md` records this decision.

Live verification in `europe-west2` follows merge. That verification covers DNS hypothesis H1, Workload Identity Federation, the receiver negative egress test, `NetworkLogging` inspection, full `e2e.sh`, the unlabeled-pod deny test, and clean teardown.

## This pull request — OMS replication password from the cloud secret manager

This pull request starts from `main`. The approved OMS replication secret-sync specification selects Revised Option B.

### CloudNativePG managed role password for `govingest_replication`

**Observation.** `deploy/e2e.sh` copied the `oms-db` password from Secret `oms-db-app` into `govingest-secrets` key `prod.oms.replication`. CloudNativePG creates `oms-db-app` at bootstrap. Role `govingest_replication` in `deploy/demo/sources.yaml` had no `passwordSecret`. After a later managed-role password change, `oms-db-app` holds a stale password. A copy from `oms-db-app` then gives Connect the wrong password.

**Decision required.** The team had to choose how the `oms-db` role `govingest_replication` gets its password, and which store is the single source of truth.

**Options considered.**

1. **Hardened Option A.** Keep the bootstrap password in `oms-db-app`. Copy that password into the cloud secret manager and into `govingest-secrets` with a controlled in-cluster job. Do not use SSH.
2. **Revised Option B.** Make the cloud secret manager the single source of truth. Sync `govingest-prod-oms-replication` (and the AWS and Azure equivalents) into Secret `oms-db-replication`. Set `spec.managed.roles[].passwordSecret` on `govingest_replication`. Match the pattern in `deploy/platform/base/postgres.yaml` for `lakekeeper` and `airflow`.
3. **Option C.** Make Connect and the pipelines read Secret `oms-db-app` directly.
4. **Option D.** Let CloudNativePG generate the password, then write that generated password into the cloud secret manager.

**Impact.** Hardened Option A still treats `oms-db-app` as a source of truth. That Secret becomes stale after CloudNativePG reconciles a managed role password. Option C keeps Connect on a bootstrap Secret and does not match `DirectoryConfigProvider` on `govingest-secrets`. Option D inverts the required order: the cloud secret must exist before Phase C2. Revised Option B uses one cloud secret for Connect (`govingest-secrets` key `prod.oms.replication`) and for CloudNativePG (`oms-db-replication`).

**Choice taken.** Revised Option B. CloudNativePG 1.29 `declarative_role_management` can set a role password from a `kubernetes.io/basic-auth` Secret named by `passwordSecret`. `deploy/platform/base/postgres.yaml` already uses that pattern for `lakekeeper` (`pg-lakekeeper`) and `airflow` (`pg-airflow`). The same pattern applies to `govingest_replication` and `oms-db-replication`.

The ExternalSecret in the demo cloud overlays sets `remoteRef.version` to `latest`. That version selection is a demo-only choice. A production deployment must pin a secret version.

Follow-up: role `govingest_replication` is the database owner and has `replication: true`. A later change must review that owner and replication grant against least privilege. This pull request does not change those role attributes.

**What was implemented.** `deploy/demo/sources.yaml` sets `passwordSecret: {name: oms-db-replication}` on `govingest_replication`. The file stays cloud-neutral. CloudNativePG reserves Secret `<cluster>-replication` for the `streaming_replica` TLS certificate. `deploy/demo/prepare-oms-db-replication.sh` moves that TLS Secret to `oms-db-replication-tls` and sets `spec.certificates.replicationTLSSecret` and `spec.certificates.clientCASecret`. `deploy/e2e.sh` then creates the password Secret `oms-db-replication` before managed-role reconciliation. The password matches `prod.oms.replication` in `govingest-secrets`. The script does not read `oms-db-app`. `deploy/demo/wait-oms-db-role.sh` polls until `.status.managedRolesStatus.byStatus.reconciled` contains `govingest_replication` and `cannotReconcile` is empty. `deploy/demo/overlays/{gcp,aws,azure}` sync the cloud secret into `oms-db-replication`. `deploy/README.md` and `docs/live-gcp-e2e-test.md` record the operator steps.

## This pull request — Critical data integrity faults

A review reproduced five faults that gave wrong or lost data in a run with status `published`. The new tests fail on commit `d394ce4` and pass after this change.

### Key comparison without a delete limit, and an absent control total

**Observation.** An empty key list from the source deleted all rows of the trusted table. A source total that was absent was not examined. T5 passed in the two cases.

**Decision required.** The team had to decide how T5 stops a wrong key list and an absent total.

**Impact.** A source fault can delete a table, or publish part of a delivery, and the evidence shows a correct run.

**Choice taken.** Each pipeline with `delete_method: key_comparison` must set `controls.max_delete_fraction`. T5 fails when a comparison deletes more than this part of the table. T5 also fails when a payload has no source total. To permit a large delete that is correct, the data owner increases the limit in a reviewed pull request.

**What was implemented.** `reconcile.py` adds two checks to T5. The value `0.1` for `crm-accounts-p2` and `partner-sales-p5` is an assumption. The data owners must confirm it.

### Order of change events in P4

**Observation.** The writer compared `updated_at` with the stored row. When the source clock moved back, the writer ignored a later update or delete and gave no record of this.

**Decision required.** The team had to choose the value that gives the order between batches.

**Impact.** The trusted row stays wrong until the next change of that row.

**Choice taken.** Use the order of the log. All events of one primary key are on one partition and the position moves forward only. A stored LSN column was the alternative. It needs a schema change on each P4 table.

**What was implemented.** The log capture adapter sets `log_ordered`. The runner then does not compare the source clock. One limit stays: when Debezium sends events again after a restart, a row can show an older state until the subsequent batch applies the later events.

### Source snapshots that are not in the table history in P5

**Observation.** The reader used all snapshots in the metadata. It published rows from a branch that the partner did not merge. After snapshot expiry, a first run read only the rows that were in the remaining snapshots.

**Decision required.** The team had to choose which snapshots a run reads.

**Impact.** The trusted table has rows that the partner table does not have, or rows are absent.

**Choice taken.** Read only the ancestors of the current snapshot. Read the full table on the first run and when the history does not reach the last position (D13).

**What was implemented.** `table_snapshot.py` follows `parent-snapshot-id` from the current snapshot.

### Held events lost during a replay

**Observation.** A scheduled run could hold a new event between the read and the delete of a replay. The replay then deleted an event that it did not publish. A replay also deleted held events when the position change failed.

**Decision required.** The team had to choose how replays and scheduled runs stay apart.

**Impact.** A payment event is lost with no record.

**Choice taken.** One PostgreSQL advisory lock for each pipeline, for runs and replays. Delete held events only after the position moves.

**What was implemented.** `PositionStore.pipeline_lock` replaces the lock for each key. A run now waits when a different run of the same pipeline is active.

## This change — Controls that passed without a check

**Observation.** Some controls passed when their input was absent or not supported. A quality rule of type `duplicateValues` showed `success: true` on duplicate data. Gate G7 gave no denial for an absent `retentionClass`, an absent `contractId`, a password in a URL or a spelling error in `kit`. T6 passed with 1 of 3 landing objects. T3 and T4 passed with no fields. A decimal `10.019` became `10.02`. Gate G5 passed a change from `tokenise` to `keep`.

**Decision required.** The team had to decide if an absent or unknown value is a pass or a failure.

**Impact.** The evidence shows a control that did not operate.

**Choice taken.** D28: a control that cannot run fails. A protection change always needs a new major version. A contract file can go only when its status on the base branch is `deprecated` or `retired`. A table rule with severity `warning` or `info` does not block, but its result stays in the evidence.

**What was implemented.** `validate.py` refuses unsupported rules and conversions that change a value. The pipeline schema has a closed `kit` for each pattern. `spec.rego` and `publish.rego` use explicit defaults. G6 needs 100 percent rule coverage. `tests/test_fail_closed.py` and 12 new policy tests cover the cases.

**Effect on producers.** A record with too many decimal places or a text that is too long now goes to quarantine. Before this change, it was rounded or accepted.

## This change — One fault must not stop or hide other work

**Observation.** After one bad payment event, its held events decreased the validity rate and stopped all keys. Each denied run copied the held events again. When the optional lineage endpoint or the catalogue was off, a run could end with no evidence record. A run with no new data had a START event but no end event. The reader ignored a topic that was made again with lower offsets. A P4 hard delete could not publish and Debezium dropped truncate events. A header that is not ASCII caused an error in the webhook receiver and a payload could replace the event ID. A delete of 900 composite keys failed.

**Decision required.** The team had to decide which faults stop a run and which faults the run records and continues.

**Impact.** One bad key can stop a pipeline. A silent loss has no record.

**Choice taken.** A held event is a valid event. The run writes its evidence record before the cleanup. An external lineage endpoint is optional and cannot stop a run. A lower topic end and a truncate stop the run, because a person must decide.

**What was implemented.** The changes are in `runner.py`, `evidence.py`, `buffer.py`, `trusted.py`, `event_receiver.py` and `log_capture.py`. The connector sets `skipped.operations: none`. SP8 reads only the key columns of the audit branch.

**Limits.** There is no audited command to set a position or to skip a payload. The hash chain cannot show that the newest record is absent. A contract change on a table that exists still needs a manual schema change.

## This change — GCP deployment and the 60 minute limit

**Observation.** The cloud overlays for the application and the demo used files outside their folder. The default Kustomize build refuses this, but the scripts and G14 had a flag that hid the fault. The orphan check listed clusters in one location only. `verify-reject` counted the quarantine reason but did not compare it. The TTL rule permitted a teardown after 60 minutes.

**Decision required.** The team had to decide if the 60 minute limit is a target or a limit.

**Impact.** The documented command `kubectl kustomize deploy/demo/overlays/<cloud>` stopped with an error. A cluster in a different location could stay with a cost.

**Choice taken.** Mark McCalla set the limit on 26 December 2026: a full teardown after the tests, and a clean project after 60 minutes. The teardown starts not later than minute 45. It copies the evidence first, so the analysis does not need the cluster.

**What was implemented.** The shared files have folders of their own and the flag is gone, so G14 now finds this fault. `orphan-check.sh` lists clusters in all locations. `docs/finops.md` has the new rule.

**Risk.** The test session in `us-central1` took 85 min 56 s. The next live test must prepare the images and the secrets before `terraform apply` to stay in the limit.

## This change — Licence and attribution

**Observation.** The image label gave Apache-2.0, but the repository had no licence file. The two standard schemas had no attribution.

**Choice taken.** Apache-2.0 for the full repository. It agrees with the image label, gives a patent licence and is the licence of the two copied schemas. MIT was an option, but it has no patent terms.

**What was implemented.** `LICENSE`, `NOTICE` and `THIRD_PARTY_NOTICES.md` are in the root and in the runtime image. The Python package has the same licence data. G9 examines the licence text and the attribution of the schemas.

**Limits.** The source files have no licence header. The copyright owner is an assumption that Mark McCalla must confirm.

## This change — 90 minute limit of a live test and text corrections

**Observation.** The 60 minute limit was shorter than the first recorded test session (85 min 56 s). The last checklist in `docs/finops.md` put the analysis before the teardown, which the limit does not permit.

**Choice taken.** Mark McCalla changed the limit on 27 December 2026: the project must be clean 90 minutes after the start of `terraform apply`. The teardown starts not later than minute 75. This replaces the 60 minute limit and the 45 minute teardown start. He also confirmed that he is the copyright owner.

**What was implemented.** `docs/finops.md`, `docs/live-gcp-e2e-test.md` and `teardown.sh` have the new limit. The teardown comes before the analysis in each procedure. `README.md` gives design document version 1.7. The deployment text does not repeat the CloudNativePG version, because the Helm chart sets it.

**Risk.** The last full teardown took 578 s, so 15 minutes leaves about 5 minutes for an error. The limit is a rule for the operator. No automatic control stops the cost.

## This change — Stream totals that do not depend on the reader

**Observation.** T5 for P3 and P4 compared the number of records from the reader with the same number. In a test, the reader lost 10 of 100 events and the run published. P4 also ignored a message without an operation, and the position moved past it.

**Choice taken.** Mark McCalla agreed on 27 December 2026. The total is the range of offsets that the broker gives. P4 subtracts only tombstones and heartbeats. Each other message without an operation stops the run. The other options were to report T5 as not applicable, or to compare with a count at the source.

**What was implemented.** `Topic.read` keeps the first offset of each partition and `offset_count` gives the total. A run stops when the source has records and the reader gives none. The position of an empty partition now starts at its oldest offset, not at 0.

**Limits.** The check finds a loss between Kafka and the trusted table. It does not find an event that was lost before Kafka. A topic with compaction or transactions has gaps in its offsets, so T5 would fail for it. The topics of P3 and P4 have neither.

## This change — Gate G5 permits only safe contract changes

**Observation.** G5 had a list of breaking changes and permitted all others. In a test, it did not find 9 of 10 weaker contracts: a lower classification, a shorter retention, a higher latency, no owner and weaker quality rules.

**Choice taken.** Mark McCalla agreed on 27 December 2026 to reverse the logic (D28). Without a new major version, G5 permits text for people, the contract version, status and name, team members while an owner stays, a new optional field and a new quality rule. It refuses each other change. The other options were nine more items in the list or an external tool.

**What was implemented.** `compat.py` compares all the settings of the two contracts. The known messages did not change. The three example branches of Section 10.3.4 give the same result in G5.

**Limits.** A change that makes a contract stricter also needs a new major version, for example a lower latency. G5 examines the data contract only. It does not examine the pipeline specification or the data product file.

## This change — Delete limit for small tables, with a ceiling

**Observation.** The limit was 10 percent of the table, rounded down. A table with fewer than 10 rows had a limit of 0, so each correct delete stopped its pipeline. The value 1.0 was permitted and removed the protection.

**Choice taken.** Mark McCalla confirmed the values on 27 December 2026 as a stand-in for the data owners. The limit is 10 percent of the table or 10 rows, the larger of the two. A comparison that deletes all the rows always stops. The ceiling for the fraction is 25 percent. The other options were a fixed count for each product, or manual approval of each delete above the limit.

**What was implemented.** `reconcile.delete_limit` calculates the limit. `max_delete_fraction_ceiling` in the platform data holds the ceiling and G7 examines it.

**Limits.** A source fault can still delete 10 rows of a table with 11 rows. The last row of a table cannot be deleted by a key comparison. An operator must do that with `govingest erase`. No production data supports the values 10, 10 percent and 25 percent.

## This change — Explicit source types for each conversion

**Observation.** The conversion accepted almost any source type. An object or a list became text, `true` became a date in 1970, `4_2` became 42 and a double accepted `nan`. An infinite number stopped the full run, because its error was not a conversion error. A postcode field with other text gave a part of that text or an empty value.

**Choice taken.** Mark McCalla agreed on 27 December 2026. Each target type has a list of source types (D28). A different type, or a value that the conversion would change, goes to quarantine. The other option was to refuse only the cases that the review found.

**What was implemented.** `validate.py` has one function for each target type. An `integer` or `smallint` has its own range. The postcode rule gives a district only for a UK postcode, and no value for other text.

**Limits.** Empty text still becomes an absent value. A timestamp without a time zone is read as UTC, so a source with local time would give a wrong time without a signal. The contract must tell the source to send a time zone. A postcode that is not from the UK gives no value, and the evidence does not count it.

## This change — Erasure with evidence and an end date for each copy

**Observation.** `govingest erase` deleted the trusted rows but wrote no evidence, did not take the pipeline lock and did not touch quarantined copies. Landing buckets had a lock but no rule that deletes the objects after it. The versioned GCP warehouse bucket kept deleted data files with no end date.

**Choice taken.** Mark McCalla agreed on 27 December 2026 to a short retention with an evidence record. Landing is write-once, so an erasure cannot delete a landing object. The other options were a delete in each store, or encryption with a key for each person.

**What was implemented.** `runner.erase` holds the pipeline lock, deletes the trusted rows, the old snapshots and the quarantined copies, and adds a record to the hash chain. The record has a token, not the key, and the date when the landing retention ends. A failure also gives a record. GCP and AWS delete landing objects after the retention period. GCP deletes noncurrent versions after 7 days.

**Limits.** A data protection review must confirm that 30 days for landing copies is acceptable. The storage services delete some time after the retention ends, and GCP keeps soft-deleted objects for 7 more days. Azure does not delete blobs in an immutable container with a lifecycle rule, so its landing copies have no automatic end. Kafka keeps events for 7 days. A failed record without a full key stays in quarantine. There is no legal hold check. If the source still has the person, a later run can bring the data back, so the source must erase first.

## This change — GCP network, NAT and Terraform state

**Observation.** The GCP nodes are private, but the Terraform had no path to the public image registries. It used the default network. The state was a local file, no lock file fixed the provider version, and Git did not ignore state files.

**Choice taken.** Mark McCalla agreed on 27 December 2026. One dedicated network has one subnet with Private Google Access. Cloud NAT serves only this subnet. The other option for images was a copy of each image in Artifact Registry. It removes the NAT for images, but the pipelines need internet access to external sources in all cases. This changes a part of decision D4 (VPC scope) for GCP only.

**What was implemented.** `main.tf` has the network, router and NAT. The node pool waits for the NAT. `backend.tf` uses Cloud Storage with a lock. The provider is pinned to 6.50.x with a committed lock file and G14 fails if the lock file is not correct. `.gitignore` excludes state, variable and plan files.

**Limits.** No cloud resource was created. G14 examines the syntax and the security settings only. The address ranges `10.60.0.0/20`, `10.64.0.0/16` and `10.65.0.0/20` are an assumption: they must not overlap with a connected network. A change of network replaces an existing cluster, but no cluster exists now. NAT permits outbound connections to all addresses. AWS and Azure still use local state and have no lock file.

## This change — One bad payload does not stop a pipeline

**Observation.** One bad supplier file stopped all the supplier files, at each run, until somebody removed it. One Kafka message with an unknown field, a truncate or no operation stopped P3 or P4 with no procedure to continue.

**Choice taken.** Mark McCalla asked for this work on 27 December 2026. The rule is D29. P1 files are independent, so a bad file goes to quarantine and the others publish. In P3 and P4, the messages of one key have an order. An automatic skip can give a wrong state, so an operator decides. The other option was an automatic dead letter for all patterns.

**What was implemented.** For P1, each file must pass alone: readable, with a correct control total, the contract fields, the validity objective and the table rules. The run record names each bad file and the reason. The manifest holds its hash, so only a corrected file is read again. For P3 and P4, `govingest run <spec> --skip <partition>:<offset> --reason "<ticket>"` puts one message in quarantine. The run record holds the position and the reason. The errors now name the position. P3 landing lines hold the partition and offset, as P4 already did.

**Limits.** A run with a bad file has the status `published`. The run record and the quarantine show the bad file, but no alert exists. If no file is good, the run fails as before. A skip can leave a wrong state for its key. P2 and P5 have one payload for each run, so nothing changes for them.

## This change — A new optional field on a table that exists

**Observation.** Gate G5 permits a new optional field in the same major version (D20, D28). But the runner never changed the schema of an existing table, so each run after the contract change failed (I08).

**Choice taken.** The run adds the column. This is the Iceberg schema change that rewrites no files. The other options were a new major version for each new field, which contradicts D20, and a manual step before the release, which a person can forget.

**What was implemented.** `trusted.stage` adds only the new optional fields. A new required field stops the run and the message asks for a new major version. PyIceberg reads the audit branch with the schema of its last snapshot, so the branch first gets an empty snapshot with the new schema. The run record names the added columns.

**Limits.** The column is added before publication. If the run is then blocked, the table keeps an empty column, but no row changes. Only the run that adds the column names it. The runner does not make a column wider or optional: G5 refuses these changes in the same major version.

## This change — One script for the live test on Google Cloud

**Observation.** The live test had no complete script. The simulators had fixed passwords that did not match the cloud secrets. The demo used an image that exists only on a laptop. The password Secret of the demo database used a name that CloudNativePG reserves. The deployment did not wait for the connector registration, did not repeat it for a new image and hid the error text of Kafka Connect. `verify-data` showed some quality rules as passed without a check.

**Choice taken.** `deploy/e2e.sh` runs the same steps on kind and on Google Cloud. `deploy/gcp-live-test.sh` prepares the project and does the teardown. The images come from the commit under test, in a temporary registry of the project, because the published packages are private. `kubectl` uses the DNS endpoint of the cluster. The other options were a separate cloud script, which would be different from the tested steps after some time, a published test image, which needs a public package, and a bastion, which needs more CPUs than the quota permits.

**What was implemented.** All demo secret values are random. In the cloud they go to Secret Manager first. The Secret is now `pg-oms-replication`, so the script that moved the TLS Secret is deleted. `deploy.sh` deletes the old registration Job and waits for the new one. The Job shows the answer of Kafka Connect. The Terraform variable `live_test` holds all test-only settings and is off by default. `verify-data` uses the rule functions of the pipelines and reports a rule that it cannot run. A rule on a tokenised or truncated field shows as not applicable.

**Limits.** With `live_test`, the cluster has an endpoint on the public Google network. IAM protects it, but the authorised networks do not apply to it. The nodes use the default service account, which is an Editor in this project. A production deployment needs its own node account. `deploy/e2e.sh` does not support AWS and Azure. A cloud deployment now fails if a source database does not accept connections.

## This change — Live test result of 27 December 2026

**Observation.** The live test on Google Cloud passed, but two failed network connections in Cloud Shell stopped the image push and the first teardown.

**Choice taken.** The push and `terraform destroy` try again. The Terraform state stays correct after a failed connection, so a new attempt continues from there. The other option was a virtual machine in the project for the operator, which costs CPUs that the quota does not have.

**What was implemented.** `gcp-live-test.sh` repeats a push at most 30 times. `teardown.sh` tries `terraform destroy` three times. `deploy/e2e.sh` has a new step 10: a bad supplier file and an erasure. The results are in `docs/live-gcp-e2e-test.md`.

**Limits.** `teardown.sh` also repeats after an error that a new attempt cannot correct, for example a state lock. This costs some seconds. It never runs `force-unlock`.

## This change — A pipeline that stops safely also starts again

**Observation.** The release ledger of PR 27 stops a pipeline safely, but three stops had no way back. After an erasure, no governed read worked until new source data arrived. A prepared candidate blocked the pipeline when the policy, contract or settings changed. A failed run that lost its evidence position blocked all later runs. A test showed each case.

**Choice taken.** Mark McCalla agreed on 30 December 2026. The rule is D30: the code repairs the cases that it can prove, and a person decides the others. For an erasure, the other options were a new policy decision, which has no new facts to examine, or a manual command. For a changed candidate, the other options were a release under the old rules, which is not correct, or a manual command.

**What was implemented.** `erase` removes a prepared candidate, revokes all releases, deletes the rows and releases the table without the key. The new record has no new decision: it names the release that OPA approved. `_abandon` moves `main` back to the base snapshot, writes a `release_abandoned` record and lets the run read the source again. PostgreSQL holds the hash of each evidence record before its object exists, so the next run can accept only that record. `error` now gives the text of a `RunBlocked` failure. `tests/test_restart.py` has 15 tests. `AGENTS.md` gives the action for each status.

**Limits.** An erasure does not examine the table rules again, for example a minimum number of rows. It does not restore the release if a different writer changed `main` or if the contract changed after the last release. If the catalogue address changes while a candidate is prepared, the pipeline stays blocked until the old address is back. The limit of 100,000 rows and the absent issuer of the residency witness are not part of this change. No cloud test was done.

## This change — An invalid location file stops the traffic, not the receiver

**Observation.** The liveness probe and the readiness probe of the webhook receiver used the same address, `/healthz`. This address fails when the location file is absent or expired. Kubernetes thus restarted a receiver that had no defect, again and again. A test showed the case.

**Choice taken.** The liveness probe uses the new address `/livez`, which shows only that the process answers. The readiness probe keeps `/healthz`. The [Kubernetes documentation](https://kubernetes.io/docs/concepts/workloads/pods/probes/) tells users to keep liveness probes for failures that the application cannot recover from. A higher failure threshold was the other option, but it only delays the restart.

**What was implemented.** One address in `event_receiver.py`, one probe path in `assemble.py` and two tests. The receiver still refuses each webhook with status 503 when the location file is not valid.

**Limits.** This change does not create the location file. Cloud deployment stays blocked. No cloud test was done.

## Decision D31 — Read the storage locations from the provider, without a signed file

**Status.** Mark McCalla decided on 31 December 2026. The next entry records the implementation.

**Question.** PR 27 refuses each cloud run that has no signed location file, and nothing creates this file. Must a person who does not trust the pipeline be able to verify the location evidence? The answer is no for this reference project.

**Options.**

| Option | Advantage | Disadvantage | Result |
|---|---|---|---|
| Direct check of the provider | No key, no extra job and no file that expires | The platform examines itself | **Chosen** |
| Signer in the cluster | The pipelines cannot sign | A cluster administrator can change it, so the independence is weak. All pipelines stop if it is down for 15 minutes. | Rejected |
| Signer outside the cluster | Independent proof | Most infrastructure, a key to protect and a second path into the cluster | Kept for a later need |
| Scheduled GitHub job as signer | No work in the cluster | GitHub can delay or drop a scheduled job | Rejected |
| One signature at deployment, valid for a long time | Small change | It does not find a bucket that moves | Rejected |
| Location policy of the organisation only | Prevents a new resource in a wrong place | It does not examine existing or global resources | Use in addition |

**Rationale.**

1. The main risk is a wrong setting, not an attacker who controls the pipeline. A direct check finds a wrong setting. A signature adds nothing to this.
2. An attacker who controls the pipeline can ignore a signed file too, because the pipeline examines the signature itself.
3. The check follows what can change. A bucket can move ([bucket relocation](https://docs.cloud.google.com/storage/docs/bucket-relocation/overview)), so each run examines it. The replication policy of a secret cannot change after its creation ([Secret Manager](https://docs.cloud.google.com/secret-manager/docs/choosing-replication)). A disk is usable only in its own zones ([regional disks](https://docs.cloud.google.com/compute/docs/disks/regional-persistent-disk)).
4. Fewer parts mean fewer causes of a stop.

**How it will work.**

| Moment | Items | Identity |
|---|---|---|
| Each deployment | Cluster, disks of Kafka and PostgreSQL, buckets, secrets, log destination, backups | The deployer, with read access to metadata |
| Each run | Landing, work, warehouse and evidence buckets | The runner, with the role `roles/storage.bucketViewer` on these buckets only |

The deployment writes a record of the items and their locations. The webhook receiver has no cloud identity, so it reads this record and refuses webhooks if the record is absent or names other items. The run evidence holds the observed locations and the time.

**Trade-offs that we accept.**

- **No independent proof.** A person with administrator access can change the record or the code. A reader must trust the platform. An auditor with view access can ask Google for the current locations, but not for the earlier ones.
- **A changed log destination** is found only at the next deployment.
- **More access for the runner.** It can read bucket metadata. It gets no new access to data.
- **A new dependency.** A run stops if the provider does not answer. This is correct for T7, but it is one more cause of a failed run.
- **Lost work.** The signature code and its tests in PR 27 go away.
- **One reader for each cloud.** AWS and Azure stay blocked until each one has its own reader.

**When to change this decision.** Use a signer outside the cluster if a regulator, a customer or an auditor asks for independent proof. Do the same if a different organisation operates the pipelines or shares the cluster.

**Review of the earlier advice.** The first design of 30 December 2026 recommended a signer in the cluster. It accepted the signed file as fixed and did not compare a direct check (anchoring). It also proposed to call old object versions "backups" (a changed definition to pass a check). Both points are withdrawn.

**Open points at the time of the decision.** Mark McCalla agreed to all three recommendations on 31 December 2026:

1. PostgreSQL holds the release ledger and the source positions, and it has no backup. The recommendation is a real backup in the approved region.
2. The default log destination of Google Cloud is global. The recommendation is a permanent log bucket in the approved region, because a deleted log bucket stays for 7 days and conflicts with the teardown limit of 90 minutes.
3. Audit logs of administrators stay in a global location, which a project cannot change. The person who is responsible for data protection must accept this exception.

**Limits.** The facts come from the provider documents and from the Terraform code.

## This change — Location check, database backup and regional logs

**Observation.** Three controls of PR 27 stopped each cloud run: the signed location file, a signed checkpoint for `verify-evidence`, and an item "backups" that did not exist. The default log destination was global.

**Choice taken.** Mark McCalla agreed on 31 December 2026 to D31, to a real backup, to a permanent log bucket and to the exception for audit logs of administrators.

**What was implemented.**

1. `deploy/app/check-locations.py` reads the locations from Google Cloud and writes the record. `residency.require` examines the record. `residency.observe` reads each bucket location again in each run. The signature code of the location file is gone.
2. The platform database writes a base backup each night and its log archive continuously to a bucket in the approved region. Step 11 of `deploy/e2e.sh` restores a backup in a second cluster and compares the release ledger.
3. `deploy/gcp-live-test.sh` makes a permanent log bucket and points the `_Default` sink to it.
4. `verify-evidence --database-anchor` uses the positions in the platform database. It prints that this is not independent proof. Without this option, a cloud run still needs a signed checkpoint.

**Limits.** The backup uses the built-in method of CloudNativePG, which the project removes in version 1.32. The replacement is the Barman Cloud plugin, which also needs cert-manager. The backup and the database are in the same region and project, so they do not protect from the loss of both. The record does not prove that the catalogue service uses the warehouse bucket of the record.

## This change — Live test result of 31 December 2026

**Observation.** The first cloud run failed at the database backup, although the same step passed on kind. The image has Python 3.9, and the Google library then prints an error into the backup list that the operator reads as JSON.

**Options.** (a) The image `17.6-system-bookworm` with Python 3.11 and the same PostgreSQL and Barman versions. (b) The S3 interface of Cloud Storage, which needs a stored key. (c) The Barman Cloud plugin, which also needs cert-manager.

**Choice taken.** Option (a). It changes one line and adds no key and no component. Option (c) stays necessary before CloudNativePG 1.32.

**What was implemented.** The new image, a check of the image output in `restore-check.sh`, and `deploy/demo/location-checks.sh`. The last script proves on Google Cloud that a wrong location stops a pipeline. The second run passed. The results are in `docs/live-gcp-e2e-test.md`.

**Limits.** The new image has a different operating system, so its text sort order can differ. All databases of this project are temporary. An existing database needs a dump and a restore, or a new index for each text column.

## Corrective review of D30 and D31 — release identity and recovery

**Reason.** A failed deletion followed by another release exposed revoked records. A lost reply after
preparation caused the worker to discard the branch it needed to finish. Verification could read a different
snapshot from the consumer. A missing evidence object could disappear from the audit history.

**Decision.** Keep the existing adapters. Treat the PostgreSQL transaction as authoritative for release and
offsets. Resolve the immutable receipt of that release for discovery and verification. On an uncertain write,
read the ledger before discarding a candidate. Announce the exact evidence entry and settle it before issuing
another. Isolate chain reads by pipeline. Persist a pseudonymous erasure fence, journal the data files before
expiring metadata, and remove the fence only after cleanup and recovery. Continue to require current policy.
If cleanup could not finish, retry the same erasure with the original key. Do not change the ledger by hand.

**Trade-offs and limits.** A blocked pipeline sacrifices availability. The journal can grow with the number
of files. Previously lost files cannot be enumerated from expired metadata alone. Suppression depends on
stable tokenisation keys. Existing streams without identity need an operator-reviewed baseline. The effective
topic and broker addresses do not prove broker identity, a PostgreSQL timeline or complete upstream delivery.
The database owner remains trusted. A database anchor cannot establish independent evidence.

**Operations.** No approval for live or automatic deployment follows from local or hosted tests. The platform
location record is written at deployment. It has no age limit because there is no periodic refresh.
Missing, malformed and future timestamps fail admission. Runs still check bucket locations at the
provider. Changes to other locations may go undetected until the next deployment. It does not prove continuous
revocation for existing Kafka Connect tasks, comprehensive log routing, actor isolation or permission
boundaries. Test those separately. The deployment runner needs a reviewed provider reader and permissions
for scheduled backups and volume inspection. No IAM grants are added here. A restore drill compares exact
ledger states, intent digests and head values. It still needs consumer, off-region and full catalogue recovery
drills. Retention, throughput, load and deployment safety remain unproved.

### PR 28 follow-up — live authorization and recovery state

The packaged policy hash cannot identify the policy served by a running OPA replica. A prepared
candidate can outlive a live change. Compare the complete current protection map with the candidate
and require a current publish decision on both ordinary and carried releases. Repeat after the
immutable evidence write, just before the position transaction. A denial leaves the candidate pending.
A retry can finish it without a new delivery when authorized again. An interrupted carried restoration
retains its erasure fence. A terminal event or run record alone does not establish a committed release.

Store final protection and publish decision IDs, input digests and results with the release in the
same PostgreSQL transaction as the position. Preserve the restore decisions separately from original
provenance. Cross-check these against OPA logs after erasure in the end-to-end test. Strict checks
require complete logs and fail for legacy releases without receipts. Do not invent missing approvals.

OPA calls and PostgreSQL commit are not atomic. A policy can change between calls, replicas can
disagree, and revocation can race the final transaction. Stronger guarantees require a common revision
and a commit fence enforced by the authority. Database owners remain trusted. These tests do not prove
deployed consumer isolation, continuous policy enforcement or independent evidence.

The quiescent restore drill also compares digests of positions, held keys, suppression tokens, erasure
work, CDC heads and pending evidence. This does not validate restored catalogue files or consumer reads.

### PR 28 upgrade and erasure

A completed erasure can leave no matching release to restore. Clear completed work only when no
release is pending. Keep the suppression token and the revocations. A legacy release without policy
input cannot justify restoration. Never reconstruct its approval. The pipeline can ingest again,
but consumers must wait for new data and a new decision before reading a committed snapshot.

### PR 28 Kafka upgrades

The first run after a release without stream identity trusts the configured stream. Verify it before
resuming. The next committed position records its identity. Changing a secret reference alone does
not change the stream. A different stored identity still blocks reuse of offsets.

### PR 28 external sources

The owner permits external sources. Distinguish a partner catalogue or an upstream database from
the platform catalogue and position store. The platform services remain in the cluster. Deployment
records cover platform locations and do not attest an upstream supplier's location.

### PR 28 evidence verification under concurrent runs

Database verification uses the runner's advisory key. Discovery only selects pipeline IDs. Each check reads
the durable head and evidence again while holding that pipeline's lock. Rejection verification checks other
chains first, then keeps the target locked through the quarantine, trusted read and final verdict. This gives
a per-pipeline observation. It assumes writers retain their lock session. It does not freeze all pipelines or
provide an independent anchor. Signed checkpoint verification is unchanged.

Both database commands share one 60-second budget per invocation from command dispatch, including admission
and initialization. Each lock gets only the remaining time. Expiry reports busy and exits 1 without declaring
corruption. The Unix CLI uses a timer on the main thread. Interpreter startup, delayed signal handling in
native code and cleanup can add wall time. Keep the outer job timeout. Runner waits are unchanged.

### PR 28 partner warehouse selection

A P5 partner selects its own Iceberg REST warehouse. Require a resolved, nonblank identifier and send it
to the partner catalogue. The platform warehouse remains govingest. Admission alone establishes neither
network reachability nor permission to read a partner table.

### PR 28 named restore-point capture

A correct restore may include later WAL and fail the former source comparison. Equal reads around a
named point do not establish the point's contents: an actual repeated erasure left transient work
between equal observations, and synchronous replication made even equal MVCC snapshot tokens
insufficient. The source runner's advisory lock alone is not a writer fence if its separate lock
connection is lost.

Every PositionStore mutation (including schema initialisation and legacy outbox cleanup) therefore
holds a shared transaction advisory lock on its actual mutation connection. A restore capture tries
the exclusive key in one transaction, reads a coherent digest inventory of every persistent ledger
field including committed_at, creates a uniquely named restore point and releases the lock before
archival and recovery. No Airflow DAG is paused and no explicit table lock is held throughout the
restore. Retry only a busy capture, at most five times. Reject an unavailable backup ID, missing
post-backup marker, recovered post-point marker or any inventory mismatch. The archive statistic is
a progress signal; actual named recovery is the proof.

All supported ledger writers must participate. The repository forbids manual ledger mutation;
privileged SQL that bypasses the PositionStore contract is not fenced. The new lock protects only
the short capture boundary, not pipeline ownership after a lost runner lock, independent anchors,
restored Iceberg/catalogue files, or production consumer recovery. This must be validated in the
actual CNPG kind test before treating the restore drill as verified.

Use READ COMMITTED so the inventory statement takes its snapshot after lock acquisition even if
the session default differs. The local kind drill resumes schedules paused by earlier fault tests,
requires a busy result under contention and tests the operator's backup ID validation. It then
checks the named recovery stop log and excludes a later scheduled P4 release while verifying 501
orders on the live source platform. These synthetic probes are disabled on the GCP path.
