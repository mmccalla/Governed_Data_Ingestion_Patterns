# Live GCP end-to-end test

This page records the live Google Cloud end-to-end test of Governed Data Ingestion Patterns at commit `a354842`. The test shows where the controls work and where the deployment can fail.

The page records:

1. The work that the test had to do.
2. The result that the gates had to give.
3. Each unplanned failure.
4. How the test identified the values that show each failure.
5. The root-cause analysis for each failure.
6. The fixes on this branch, and the items that have no repository code change.
7. The retest results, and the retest that is still necessary.

The first part covers the test in `us-central1`. The last parts cover the teardown and the publication test in `europe-west2` on 19 December 2026.

**Latest result:** the test of 31 December 2026 passed at the second run. See [Full test in europe-west2 on 31 December 2026](#full-test-in-europe-west2-on-31-december-2026).

Status on 18 December 2026: the repository fixes are on the pull request branch. The `main` branch is still at commit `a354842`. A live retest of these fixes on the cluster in `us-central1` is still necessary. Teardown is not complete.

The cost controls for a later live test are in [docs/finops.md](finops.md). That page gives the labels, the 90 minute test TTL, the budget, and the difference between a short shutdown and a full teardown.
The engineering decisions for this test, for the FinOps controls and for the CI gates are in [docs/decision-log.md](decision-log.md).

## Test setup

- The Google Cloud project ID is `governed-data-ingest-patterns`.
- The project display name is "Governed Data Ingest Patterns". The full repository name has 32 characters, and the limit is 30.
- The region is `us-central1`, because this was the cheapest region for the experiment.
- The GKE cluster `govingest` has a private control-plane endpoint.
- `admin_cidrs` permits only the bastion address `10.10.0.10/32`.
- `kubectl` runs from the bastion `govingest-bastion` through Identity-Aware Proxy.
- The setup uses EDM CDMC security controls. These include a dedicated network, private access to Google APIs, VPC flow logs, Cloud Audit Logs, Shielded Nodes and a least-privilege node service account.
- The test infrastructure permits teardown. Cluster deletion protection is off, and the bucket retention policies are not locked. These test-only settings are not in the repository Terraform.
- For a later live test, `deploy/gcp-live-test.sh` sets the labels and the test-only settings. No bastion and no test copy of the Terraform are necessary. See [docs/finops.md](finops.md).
- The target test TTL was 1 hour. For a later live test, the limit is 90 minutes. Record the start time and the TTL end time before `terraform apply`. The teardown copies the evidence first. Do the analysis on that copy after the teardown. There is no automatic kill switch and no automatic exit trap.
- Use a shutdown only for a short pause on the same day, of 2 hours at most, between planned test runs. Run the full teardown in the 90 minute limit and before any overnight pause. See [Shutdown vs Full Teardown](finops.md#shutdown-vs-full-teardown).

## Expected work

The live test had to do this work:

1. Create a Google Cloud project named after the repository, with the billing account linked.
2. Create the infrastructure in the cheapest region, with EDM CDMC security controls.
3. Keep `admin_cidrs` limited to the bastion address, and run `kubectl` through the bastion.
4. Build and push the runtime image and the test image.
5. Install the platform and deploy the application.
6. Send data from the five sources.
7. Run the five ingestion patterns from end to end, and read the evidence report.
8. Remove all test resources, and confirm that teardown succeeded.

In `us-central1`, the expected result for publication is that T7 denies publication. `us-central1` is not an approved region. A denial by T7 is therefore the correct result of the gate in this region.

## Work that the test did

1. Terraform created the infrastructure in `us-central1`.
2. Cloud Build built the runtime image and the test image.
3. The platform installation deployed Strimzi Kafka, CloudNativePG, Lakekeeper, Kafka Connect, External Secrets, Airflow and OPA.
4. The application deployment installed the pipelines and the DAG configuration.
5. The demo jobs sent source data. The webhook job recorded `{202: 301}`. The partner seed job recorded `partner table: 300 rows appended`.
6. Airflow started the five pipelines: `supplier-prices-p1`, `crm-accounts-p2`, `payment-events-p3`, `store-orders-p4` and `partner-sales-p5`.
7. The report step tried to read the run evidence.

## Expected result: the T7 gate worked

The latest run of each of the five pipelines stopped with this error:

```text
RunBlocked: publish denied: T7 failed
```

In each of these runs, T1 to T6 and T8 passed. Only T7 failed.

T7 checks retention and location. The policy requires the run region to be in the platform list of approved regions and in the product list of regions. `policies/data/platform/data.json` and the five pipeline specifications approve only these regions:

```text
local, europe-west2, uksouth, eu-west-2
```

The platform configuration set `GOVINGEST_REGION` to `us-central1`. Thus, T7 denied publication because the run was in a region that the data-residency rule does not approve.

This result shows that the gate did what it was designed to do. It stopped publication of data from a region that is not approved. The data-residency rule stays unchanged. This branch does not add `us-central1` to the approved regions.

The pipeline runs still processed source data before the publication decision. For example, the `crm-accounts-p2` run received 1203 records, and all 1203 records passed. The `partner-sales-p5` run received 300 records, and all 300 records passed.

## Unplanned failures

### 1. Workload Identity binding before the cluster existed

**Unplanned failure.** The first Terraform deployment failed when it created the Workload Identity bindings. The error was:

```text
Error 400: Identity Pool does not exist (governed-data-ingest-patterns.svc.id.goog)
```

**How the test identified the values.** The Terraform output gave the error text and the name of the identity pool. The Workload Identity binding is in `deploy/terraform/gcp/main.tf`. The cluster resource sets `workload_identity_config` with the pool `${var.project}.svc.id.goog`.

**Root-cause analysis.** The resource `google_service_account_iam_member` named `wi` is the only Workload Identity binding in the GCP Terraform. It binds every Kubernetes service account in `local.ksa`: `govingest-runner`, `govingest-receiver`, `lakekeeper` and `govingest-secrets-reader`. The member string uses `${var.project}.svc.id.goog`. The binding had no dependency on `google_container_cluster.this`. The cluster creates the identity pool. Terraform could therefore create the binding before the identity pool existed.

AWS and Azure do not use this Google identity pool. Their identity bindings already depend on the cluster OIDC provider or the cluster resource.

**Fix in the test environment.** The local test copy of the Terraform configuration adds `depends_on = [google_container_cluster.this]` to the Workload Identity binding.

**Retest in the test environment.** The later Terraform deployment completed at 18:14 London time. The Google service account `govingest-runner` has the Workload Identity binding for `govingest/govingest-runner` and `govingest/govingest-receiver`.

**Repository fix on this branch.** `deploy/terraform/gcp/main.tf` now sets `depends_on = [google_container_cluster.this]` on `google_service_account_iam_member.wi`. The test `tests/test_deploy.py` checks that this dependency is present. A live retest of this repository change is still necessary.

### 2. Node disks exceeded the SSD quota

**Unplanned failure.** The first cluster creation failed with this error:

```text
Quota 'SSD_TOTAL_GB' exceeded. Limit: 250.0 in region us-central1.
```

**How the test identified the values.** The cluster creation error named the quota `SSD_TOTAL_GB` and the limit of 250 GB in `us-central1`. The repository node pool set `machine_type = "e2-standard-4"` and did not set `disk_type` or `disk_size_gb`.

**Root-cause analysis.** GKE version 1.24 and later uses `pd-balanced` boot disks of 100 GB by default. Balanced Persistent Disk counts against `SSD_TOTAL_GB`. The cluster is regional, so GKE places the node pool in three zones. The default request is 3 × 100 GB = 300 GB, which is above the project quota of 250 GB. The cluster resource also creates an initial node pool before it removes that pool. That initial pool used the same default disks.

Kafka and Postgres store data on PersistentVolumeClaims. The boot disk holds the node system and the container images. `pd-standard` is a supported boot disk for `e2-standard-4`. A size of 100 GB is the GKE default size. The live test used 50 GB. This branch uses 100 GB, because that is the GKE default size and the data volumes are separate claims.

**Fix in the test environment.** The local test copy sets `disk_type = "pd-standard"` and `disk_size_gb = 50`. The failed cluster was deleted.

**Retest in the test environment.** The cluster `govingest` was later created and reached the status `RUNNING`.

**Repository fix on this branch.** The cluster resource and the node pool in `deploy/terraform/gcp/main.tf` now set `disk_type = "pd-standard"` and `disk_size_gb = 100`. The test `tests/test_deploy.py` checks these values. A live retest of this repository change is still necessary.

PersistentVolumeClaims on GKE still use balanced disks by default. Those claims still need SSD quota. For three Kafka volumes of 20 Gi and three Postgres volumes of 20 Gi, the claims need 120 GB of `SSD_TOTAL_GB`, in addition to any other SSD disks in the project.

### 3. Node pool exceeded the CPU quota

**Unplanned failure.** Node-pool creation failed with this error:

```text
Insufficient project quota to satisfy request: resource "CPUS_ALL_REGIONS": request requires '12.0' and is short '1.0'. project has a quota of '12.0' with '11.0' available.
```

**How the test identified the values.** The error named the quota `CPUS_ALL_REGIONS`, the request of 12, the quota of 12 and the 11 available CPUs. The regional node pool uses `e2-standard-4`, which has 4 vCPUs. The bastion `govingest-bastion` uses `e2-small`.

**Root-cause analysis.** A regional GKE cluster places a node pool in three zones by default. The repository design uses a regional cluster: `location = var.region`. The node pool does not set `node_locations`, so GKE uses three zones. `node_count = 1` then means one node in each zone. Three `e2-standard-4` nodes use 12 vCPUs. The bastion uses more vCPUs. The global CPU quota of the project was 12.

The design does not require two-zone placement. This branch does not set `node_locations`.

**Fix in the test environment.** The local test copy sets `node_locations = ["${var.region}-a", "${var.region}-b"]` and `node_count = 1`. That change is a test-environment workaround. It is not a repository change.

**Retest in the test environment.** The cluster ran with two `e2-standard-4` nodes, one in `us-central1-a` and one in `us-central1-b`. At 21:19 London time, the cluster status was `RUNNING` with 2 nodes.

**Repository response.** Documentation only. The deployment needs 12 vCPUs for the three regional nodes, plus the vCPUs of every other virtual machine in the project, including the bastion. The project quota `CPUS_ALL_REGIONS` must be higher than that total. A live retest with the default three-zone placement is still necessary.

### 4. Image build could not read the platform value

**Unplanned failure.** The first Cloud Build run, `720a4706-14f7-44e9-851a-6f506d6d05c9`, failed at this line of the `Dockerfile`:

```text
FROM --platform=$BUILDPLATFORM golang:1.27.3-bookworm AS opa
```

The error was:

```text
failed to parse platform : "" is an invalid component of "": platform specifier component must match "^[A-Za-z0-9_-]+$": invalid argument
```

**How the test identified the values.** The Cloud Build log for build `720a4706-14f7-44e9-851a-6f506d6d05c9` showed the platform error at line 8 of the `Dockerfile`. The same log showed the legacy builder. The workflow `.github/workflows/deploy.yml` uses `docker/setup-buildx-action` and `docker/build-push-action`.

**Root-cause analysis.** The `Dockerfile` uses `BUILDPLATFORM`, which BuildKit supplies. The first Cloud Build run used the legacy Docker builder. That builder did not supply `BUILDPLATFORM`. The repository workflow uses Buildx. This is not a confirmed repository defect in the `Dockerfile` or in the workflow.

**Fix in the test environment.** The test build configuration set `DOCKER_BUILDKIT=1`.

**Retest in the test environment.** The second build, `f2888ce5-0142-4051-b9c2-cf359e659de4`, succeeded at 17:55 London time and pushed the runtime image and the test image.

**Repository change.** None. An image build of this `Dockerfile` needs BuildKit. Use Buildx, or set `DOCKER_BUILDKIT=1`.

### 5. Airflow installation timed out, and the DAG processor found a loop

**Unplanned failure.** The first Airflow Helm installation, revision 1, failed with `Error: context deadline exceeded`. The DAG processor then restarted repeatedly. Its log contained this error:

```text
RuntimeError: Detected recursive loop when walking DAG directory /opt/airflow/dags: /opt/airflow/dags/govingest/..2026_12_18_18_22_29.1407500729 has appeared more than once.
```

**How the test identified the values.** The platform installation log ended with `Error: context deadline exceeded`. The Helm history showed that revision 1 failed with that error at 18:22 London time. The DAG processor log showed the recursive-loop error and the path `/opt/airflow/dags/govingest/..2026_12_18_18_22_29.1407500729`. `deploy/helm/airflow-values.yaml` mounts the ConfigMap `govingest-dags` at `/opt/airflow/dags/govingest` and marks the ConfigMap as `optional: true`. The application deployment log shows `configmap/govingest-dags serverside-applied`.

**Root-cause analysis.** Kubernetes mounts a ConfigMap with its AtomicWriter layout. The files live in a timestamp directory. `..data` links to that directory. Each visible file is a symlink through `..data`. Airflow 3.2.2 walks the DAG directory with links followed. It then sees the timestamp directory two times and raises `Detected recursive loop`. Apache Airflow pull request 76186 records this defect. The generated file `build/dags/.airflowignore` already ignores names that start with `..`. The Airflow test for pull request 76186 shows that this ignore file is not sufficient on the unfixed Airflow release. Airflow 3.4.1 includes the fix. Chart 1.22.0 still defaults to Airflow 3.2.2.

The Helm timeout is the result of the DAG processor crash loop. Helm `--wait` waits until the Airflow workloads are ready.

The platform installation starts Airflow before the application deployment creates `govingest-dags`. The ConfigMap is optional for that reason. The application deployment must create the ConfigMap, and Airflow must then load it. `deploy/app/deploy.sh` already upgrades Airflow after it applies the application.

**Change during the test.** Helm revision 2 completed at 18:42 London time. Helm revision 3 completed at 18:45 London time, during the application deployment. The test did not change the repository Airflow configuration.

**Retest in the test environment.** After revision 3, the deployment `airflow-dag-processor` rolled out successfully. The pod `airflow-dag-processor-565f7bb5ff-th2t2` ran with 2 of 2 containers ready. Airflow then started the five pipelines. That retest used Airflow 3.2.2. It does not prove the repository fix on this branch.

**Repository fix on this branch.** `deploy/helm/airflow-values.yaml` sets `defaultAirflowTag` and `airflowVersion` to `3.4.1`. The chart version stays `1.22.0`. `deploy/app/deploy.sh` now waits until ConfigMap `govingest-dags` exists, then upgrades Airflow with the values file, then waits for `airflow-dag-processor`. The test `tests/test_deploy.py` checks the Airflow version fields. A clean live installation is still necessary to prove that the DAG processor stays ready.

### 6. Report job could not list the evidence bucket

**Unplanned failure.** The report job failed, and the end-to-end log recorded `report_ok=0`. The report output contained this error:

```text
403 Forbidden: Permission 'storage.objects.list' denied on resource '//storage.googleapis.com/projects/_/buckets/governed-data-ingest-patterns-govingest-evidence'
```

**How the test identified the values.** The report output showed HTTP 403 and the missing permission `storage.objects.list` on the evidence bucket. The end-to-end log recorded `report_ok=0`. The report command is in `deploy/e2e.sh`. The `kubectl run` overrides did not set `serviceAccountName`. The Kubernetes service account `default` has no Workload Identity annotation. The IAM policy of the evidence bucket gives `roles/storage.objectViewer` to `govingest-runner`.

**Root-cause analysis.** `deploy/e2e.sh` starts the report pod with `kubectl run`. The command did not set `serviceAccountName`. The report pod therefore used the `default` Kubernetes service account. That service account has no annotation that links it to a Google service account.

The evidence bucket gives `roles/storage.objectViewer` and `roles/storage.objectCreator` to the Google service account of `govingest-runner`. The pipeline pods use the Kubernetes service account `govingest-runner`. The report pod did not use that identity.

`deploy/e2e.sh` is the only deployment script that starts a temporary pod with `kubectl run`. The demo jobs do not list the evidence bucket. This branch does not grant bucket permissions to the `default` service account.

**Fix implemented during the test.** None.

**Retest during the test.** Not done. Each report attempt failed with the same HTTP 403 error.

**Repository fix on this branch.** The report pod in `deploy/e2e.sh` now sets `serviceAccountName` to `govingest-runner`. The test `tests/test_deploy.py` checks that setting. A live retest of the report step is still necessary.

### 7. Partner warehouse did not exist for the first P5 run

**Unplanned failure.** The first `partner-sales-p5` run, pod `partner-sales-p5-ikshy896`, started at 18:47:16 London time. It failed with this error:

```text
RESTError: NoSuchWarehouseException: A warehouse 'partner' does not exist
```

The Lakekeeper log recorded the same missing warehouse at 18:47:18 London time.

**How the test identified the values.** The log of pod `partner-sales-p5-ikshy896` showed `A warehouse 'partner' does not exist`. The Lakekeeper log showed `NoSuchWarehouseException` at 18:47:18 London time. The secret `lakekeeper-warehouses` on the cluster contained only `govingest.json`. The GCP, AWS and Azure overlays contained only `govingest.json`. The local overlay contained `govingest.json` and `partner.json`. The ConfigMap `govingest-platform` sets `PYICEBERG_CATALOG__PARTNER__WAREHOUSE`. The pod creation times and the job creation time showed the order of the first P5 run and the seed job.

**Root-cause analysis.** The Lakekeeper setup job creates one warehouse for each JSON file in the secret `lakekeeper-warehouses`. `deploy/platform/install.sh` fills that secret from `deploy/platform/overlays/<env>/warehouses/`. The local overlay defined warehouse `partner`. The GCP overlay did not. The GCP application configuration can set the partner warehouse to `partner`. P5 then asked Lakekeeper for a warehouse that the GCP platform installation did not create.

The same gap existed in the AWS and Azure overlays. If those environments set `PARTNER_WAREHOUSE` to `partner` and point `PARTNER_CATALOG_URI` at the platform Lakekeeper, P5 fails in the same way.

The DAGs were not paused when Airflow created them, because `AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION` was `False`. A scheduled `partner-sales-p5` run started at 18:46:55 London time. The partner seed job `demo-seed-partner` completed at 18:48:05 London time. The first P5 run started before the partner seed job completed. The seed job needs ConfigMap `govingest-platform`, which the application deployment creates. The seed job therefore cannot run before the application deployment. The correct order is: deploy the application with the DAGs paused, seed the sources, then unpause the DAGs.

**Fix implemented during the test.** None in the repository. The partner seed job completed at 18:48:05 London time and recorded `partner table: 300 rows appended`.

**Retest during the test.** The later P5 runs received 300 records and upserted 300 rows. They no longer reported the missing warehouse. They then stopped at T7. This shows that P5 could read the partner data after the seed job. It does not show that the GCP installation created the partner warehouse before the first scheduled run.

**Repository fix on this branch.** Each cloud overlay now contains `partner.json`, with the same storage type and credentials as `govingest.json` and with key prefix `partner`. Airflow now creates DAGs in the paused state. `deploy/app/deploy.sh` does not unpause a DAG. `deploy/e2e.sh` seeds the sources, checks that warehouse `partner` exists, and then unpauses and triggers the DAGs. The pipeline schedules stay unchanged. The test `tests/test_deploy.py` checks the warehouse files and the pause order. A live retest is still necessary.

If `PARTNER_CATALOG_URI` points at an external catalogue, that catalogue must still provide the warehouse named by `PARTNER_WAREHOUSE`.

## OMS replication password

The cloud secret `govingest-prod-oms-replication` is the single source of truth for the `oms-db` role `govingest_replication`. The demo cloud overlay `deploy/demo/overlays/gcp` syncs it into Secret `pg-oms-replication`. CloudNativePG then sets the role password from that Secret (`spec.managed.roles[].passwordSecret`). Do not read Secret `oms-db-app`. After CloudNativePG reconciles `govingest_replication`, `oms-db-app` holds a stale bootstrap password. The ExternalSecret uses `version: latest`. That version selection is a demo-only choice. A production deployment must pin a secret version.

## Cloud test procedure

A later live test uses `deploy/gcp-live-test.sh` with `up`, `check` and `down` (see [deploy/README.md](../deploy/README.md)).
`check` runs `deploy/e2e.sh gcp`, so the cloud and kind use the same steps in the same order:

1. Install the platform.
2. Make random secret values and put them in Secret Manager. External Secrets copies them into the cluster.
3. Start the source systems. They read their passwords from the same Secret as the pipelines.
4. Deploy the application with the DAGs paused. Wait until the connectors are registered.
5. Send the source data. Make sure that warehouse `partner` exists. Then unpause and trigger the DAGs.
6. Run `report`, `verify-evidence`, `verify-data`, `verify-reject` and `verify-opa-decisions`.

If a rollback is necessary, pause each DAG with `airflow dags pause <pipeline>`.

T7 and the approved regions stay unchanged: `local`, `europe-west2`, `uksouth`, `eu-west-2`.

Before the test, follow the checklist in [docs/finops.md](finops.md). Start `deploy/finops/teardown.sh` not later than 75 minutes after the start of `terraform apply`. The project must be clean after 90 minutes. A shutdown is not a full teardown. A regional GKE control plane and the persistent disks continue to bill after a shutdown.

## Retest in us-central1 at commit 41b54fb

The retest ran on 19 December 2026 at commit `41b54fb`.

- The start was 14:35:20 GMT. The end was 16:01:16 GMT. The total was 85 min 56 s. The total is longer than the 1-hour target TTL.
- The PR #4 pause fix worked. All five DAGs stayed paused until the operator unpaused them.
- The partner warehouse existed. The report ran as `govingest-runner`. `verify-evidence` reported intact chains for all five pipelines.
- 33 of 34 task pods ended with `RunBlocked: publish denied: T7 failed`. One `crm-accounts-p2` pod failed in the position store race, and its retry ended at T7.
- The labels and the soft-delete settings were correct.
- The final orphan check exited `0`.

### Unplanned failures in the retest

The retest found 6 new problems. The design specification v2 gives one fix for each problem.

#### 1. Airflow log PVCs exceed the SSD quota

The claim `logs-airflow-scheduler-0` stayed `Pending`. The event was `Quota 'SSD_TOTAL_GB' exceeded. Limit: 250.0 in region us-central1.` Airflow chart 1.22.0 uses `100Gi` for each of the two log claims. The platform claims used `120Gi`, and the triggerer claim used `100Gi`. The workaround set both claims to `10Gi`.

#### 2. Helm wait and diagnostics in the platform installation

The Airflow Helm installation stopped with `Error: context deadline exceeded`. `deploy/platform/install.sh` line 85 uses `--timeout 15m --wait`. The error did not show the PVC state.

#### 3. Trailing newline in the Terraform output env_file

`terraform output -raw env_file` wrote a file with no newline at the end. When the operator added `SUPPLIER_SFTP_URL`, the value joined the last line. `deploy/app/deploy.sh` did not substitute `SUPPLIER_SFTP_URL`.

#### 4. Concurrent creation of the position store tables

One `crm-accounts-p2` task pod failed with `psycopg.errors.UniqueViolation` on `pg_type_typname_nsp_index` for `govingest_position`. Airflow retried the task, and the retry ended at T7.

#### 5. Retention policy key in the teardown script

`deploy/finops/teardown.sh` did not clear the unlocked retention policies on `landing` and on `evidence`. `terraform destroy` then stopped with `retentionPolicyNotMet`. The script did a test for the key `"retentionPolicy"`. `gcloud storage buckets describe` returns `retention_policy`.

#### 6. Disk zone format in the teardown script

The teardown ran on a machine without kubectl access, so it used the disk fallback. The fallback deleted none of the 9 `pvc-*` disks. `gcloud compute disks list` returned each zone as a full URL, and the script compared the zone with the pattern `"${REGION}-"*`. The `value` format separates the columns with a tab character, and the split at a space did not work.

## Status of the fixes and the test in us-central1

- The test environment includes workarounds for the Workload Identity dependency, the node disks, the node zones and the image build.
- This branch contains the repository fixes for Workload Identity, node disks, the report identity, the partner warehouse, DAG pause order and Airflow 3.4.1.
- This branch contains the fixes for the six retest findings: Airflow log PVC sizes, Helm diagnostics, trailing newline, position store DDL lock, retention policy detection, and disk zone format.
- This branch documents the CPU quota, the BuildKit requirement, and the PVC budget. It does not change zone placement, the `Dockerfile` or the deploy workflow for the image build.
- The T7 policy and the approved regions stay unchanged.
- In `us-central1`, the five pipelines must still stop at T7. That denial is the expected result of the data-residency gate.
- Teardown is complete. The final orphan check exited `0`.

The test in `us-central1` ran as expected. T7 continued to deny publication in this region.

## europe-west2 Phase F teardown (19 December 2026)

The teardown in `europe-west2` on 19 December 2026 (Phase F) did not finish with the unmodified `deploy/finops/teardown.sh`. Two runs stopped with exit status 1. The operator completed teardown by hand. The final `orphan-check.sh` exited 0 at 19:03:34 GMT.

### Defect 1: Mode B deleted attached disks before terraform destroy (Finding 7)

Run 1 stopped with:

```
ERROR: (gcloud.compute.disks.delete) Could not fetch resource:
 - The disk resource 'projects/governed-data-ingest-patterns/zones/europe-west2-a/disks/pvc-58d3811a-c081-4d6d-947c-98c15e665614' is already being used by 'projects/governed-data-ingest-patterns/zones/europe-west2-a/instances/gke-govingest-default-3e4e1b17-s1t3'
```

Compute Engine permits disk deletion only when `users[]` is empty. Mode B assumed that an unreachable `kubectl` means the cluster is gone. With a private GKE endpoint, the cluster and its node VMs can still run.

### Defect 2: Empty retention_policy.isLocked on unlocked buckets (Finding 5 regression)

Run 2 stopped with:

```
teardown: the lock state of the retention policy on governed-data-ingest-patterns-govingest-landing is not clear (value: ''). The script stops.
```

Live bucket metadata shows `retentionPeriod` and `effectiveTime` without `isLocked`. Google Cloud SDK defaults an absent `isLocked` key to `False`. The script must treat empty `isLocked` the same as `False`.

### Defect 3 (audit): Mode A deadlock on kubernetes.io/pvc-protection

In Mode A, `teardown.sh` ran `kubectl delete pvc --all -A --wait=false` without deleting pods. The `kubernetes.io/pvc-protection` finaliser keeps PVCs in `Terminating` while pods run. With running pods that mount all 9 PVCs, Mode A cannot finish in one run.

### v2 fix summary

The design specification v2 gives one fix for each defect:

1. **Unified post-destroy disk cleanup:** Mode A and Mode B now share the same deletion order. Both modes delete `pvc-*` disks after `terraform destroy`, when the cluster is gone and the disks are detached.

2. **Single-call retention lock rule:** The script uses one `gcloud storage buckets describe` call with `value[separator="|"]`. Empty `isLocked` is treated the same as `False`.

3. **Bounded poll with error handling:** The script polls for disk detachment with a shared deadline and handles `404 NotFound` and `already being used by` errors. It logs `lastDetachTimestamp` for timing analysis.

4. **Cloud Build soft-delete poll:** The script polls `soft_delete_policy.retentionDurationSeconds` instead of using a fixed sleep.

### Live GCP verification (T20)

After this pull request merges, run one unmodified `teardown.sh` in Mode B (and Mode A when bastion is available). Confirm that `orphan-check.sh` exits 0 and that the logs record detachment timing from `lastDetachTimestamp`.

## europe-west2 publication test (19 December 2026)

`europe-west2` is an approved region. The test on 19 December 2026 confirmed these results:

### What the 19 December 2026 europe-west2 run confirmed

- All 5 pipelines published.
- Trusted row counts matched synthetic sources: `430, 1203, 300, 500, 300`.
- `verify-evidence` passed and evidence chains are intact.

### What that run did not confirm

- **Transformed row content:** The run checked row counts, primary keys, and protection controls. It did not compare non-PK business values row-by-row.
- **Live P3 reject/quarantine:** The 19 December run did not send invalid webhooks or test quarantine writes.
- **Independent OPA decision log cross-checks:** The run used the OPA server but did not cross-check the decision logs.

After this PR merges, those checks run automatically in `kind` CI (`e2e.yml`). The next live GCP run executes `verify-data`, `verify-reject`, and `verify-opa-decisions`.

### Finding 4 (Position store DDL race)

Across all five `airflow-runs-*.txt` captures: **19 completed DAG runs succeeded, 0 failed, and 1 `store-orders-p4` run (`scheduled__2026-12-19T18:49:21`) was still `running` at capture time**. Completed task pod logs were absent (`airflow-scheduler-logs.tgz` was `0` bytes), so Finding 4 rests on Airflow run tables rather than task pod log inspection.

### T20 live teardown PASS (19 December 2026, commit a8b4632)

Unmodified Mode B `teardown.sh` exited `0` in `578s` with zero manual steps. The script:

- Cleared both unlocked retention policies.
- Destroyed 63 Terraform resources.
- Deleted all 8 regional `pvc-*` disks in `10s`.
- Polled Cloud Build soft-delete in `3s`.
- Passed `orphan-check.sh` with 0 billable resources.

Scope limit: 8 platform PVCs (no demo sources) and Mode B only.

## Full test in europe-west2 on 27 December 2026

Commit `8dbd141`, project `governed-data-ingest-patterns`, script `deploy/gcp-live-test.sh`. All data was synthetic.

**Result: all checks passed.** The project was clean after 64 minutes. The limit is 90 minutes.

| Time (UTC) | Event |
|---|---|
| 18:10:14 | `terraform apply` starts |
| 18:38:25 | `check` starts (`deploy/e2e.sh gcp`) |
| 18:54 | `E2E PASSED`, exit 0. The extra checks pass at 18:54:51 |
| 18:57 | Teardown starts, 47 minutes after the start |
| 19:14:19 | Teardown complete, `orphan-check.sh` exits 0 |

### What the test proved

| Pipeline | Received | Trusted rows | T1 to T8 |
|---|---|---|---|
| P1 supplier prices | 430 | 430 | pass |
| P2 CRM accounts | 1203 | 1203 | pass |
| P3 payment events | 301 | 300 (one duplicate delivery) | pass |
| P4 store orders | 500 | 500 | pass |
| P5 partner sales | 300 | 300 | pass |

- The hash chains of all five pipelines are intact. After the teardown, the same check passed on the copy of the evidence bucket.
- P3 refused a bad signature with 401. Five invalid events went to quarantine, T1 stopped the publication and the trusted table kept 300 rows.
- The decisions in the evidence agree with the logs of the OPA server.
- One bad supplier file went to quarantine and the good file of the same run published 50 rows (D29).
- An erasure deleted one CRM row, the old snapshots and one data file. Its evidence record holds a token, not the key.
- Cloud Storage refused to delete a landing object, also for the project owner: HTTP 403 until 26 January 2027.
- The live buckets had a retention of 30 days (landing) and 2555 days (evidence). Landing had the delete rule of 30 days. Work and warehouse had the delete rule of 7 days for noncurrent versions.
- `kubectl` worked through the DNS endpoint, with no bastion and with no authorised network.
- All demo secrets were random. They reached the cluster through Secret Manager and External Secrets.

### Failures and manual steps

The test did not run without manual steps:

1. **Image push.** Cloud Shell refused some parallel connections (`connection refused`), so `up` stopped after `terraform apply`. The operator repeated the push until it worked, and did the last steps of `up` by hand. To save time, the operator also installed the platform before `check`. `check` then installed it a second time with no error. Fix: `up` now repeats the push.
2. **Teardown.** The first `down` stopped, because Terraform could not connect to two Google APIs (`cannot assign requested address`). A second `down` completed. Fix: `teardown.sh` now tries `terraform destroy` three times.

The two causes are probably the same limit on connections in Cloud Shell. This is an inference: the test did not prove it. The two fixes have local tests or checks only.

### What the test did not prove

- Load, a failure of a node or a zone, an upgrade, and a run of several days.
- The CI deployment with a runner in the cluster (`deploy/runners`).
- A locked retention policy. The test kept it unlocked, because a locked bucket cannot be deleted.
- A new optional column and a skipped Kafka message in the cloud. They have local tests only.
- AWS and Azure.

A second P2 run published with 0 received records, but the other pipelines gave `no_new_data`. This is not a failure: the CRM API always returns a page, also an empty one, so the P2 run always has a payload.

## Full test in europe-west2 on 31 December 2026

Project `governed-data-ingest-patterns`, script `deploy/gcp-live-test.sh`, branch of pull request 27. All data was synthetic.

**Result: run 1 failed at the database backup. Run 2 passed all checks with no manual step.** The project was clean after 84 minutes and after 56 minutes. The limit is 90 minutes.

| Event (UTC) | Run 1 | Run 2, commit `30da291` |
|---|---|---|
| `terraform apply` starts | 18:27:51 | 20:14:46 |
| Steps 1 to 10 of `deploy/e2e.sh gcp` | pass | pass |
| Step 11, backup and restore | **fail** at 19:12 | pass at 20:57 |
| `location-checks.sh` | not reached | pass at 20:58 |
| Teardown complete, `orphan-check.sh` exits 0 | 19:51:42 | 21:10:26 |

Run 1 started at commit `79d7482`. The operator corrected the test scripts during the run (`c970c99`, `44d28d1`). Thus run 1 is not a proof for one commit. Run 2 is.

### What run 2 proved

| Pipeline | Trusted rows | After step 10 |
|---|---|---|
| P1 supplier prices | 430 | 480 |
| P2 CRM accounts | 1203 | 1202 (one erasure) |
| P3 payment events | 300 | - |
| P4 store orders | 500 | - |
| P5 partner sales | 300 | - |

- **Locations (D31).** The deployment read all 11 items from Google Cloud. All were in `europe-west2`.
- **A wrong location stops a pipeline.** The test sent the project logs to the `global` log bucket. `check-locations.py` reported `WRONG logs global` and removed the record. The next P1 run stopped with `T7: fail` and "no unverified storage was accessed". After the setting returned to London, the next P1 run was admitted.
- **Backup and restore.** The backup and the log archive were in the London bucket. A second database cluster restored them. It had the same 27 committed releases and 5 evidence positions, and a row that was newer than the backup.
- **Regional logs.** The container logs were in the log bucket `govingest` in `europe-west2`. After the teardown of run 1 they showed the cause of its failure.
- P3 refused a bad signature. Five invalid events went to quarantine and the trusted table kept 300 rows. The evidence agrees with the logs of the OPA server.
- The hash chains of all five pipelines are intact. The comparison used the positions in the platform database, which is not independent proof.

### Failures and corrections

1. **Log sink command.** `gcloud logging sinks update` refused an option between its two arguments. The script stopped before `terraform apply`. The arguments are now together.
2. **`terraform apply` in Cloud Shell.** Two secrets failed because Cloud Shell refused the connection (`cannot assign requested address`). `up` now tries three times, and `resume` completes an interrupted `up`. In run 2 the first try was sufficient, so the new try has no cloud proof.
3. **Backup marked as failed.** The backup arrived in the bucket, but the operator could not read the backup list (`invalid character 'A' looking for beginning of value`). The image `postgresql:17.6` has Python 3.9. The Google library then prints an error before the JSON ([python-api-core issue 857](https://github.com/googleapis/python-api-core/issues/857)). kind uses the S3 interface, so CI could not find this. The platform database now uses `17.6-system-bookworm` with Python 3.11. PostgreSQL 17.6 and Barman 3.16.2 are the same. `restore-check.sh` now examines the image for this output, also on kind.

The image push repeated 9 times in run 2 and completed without help.

### What the test did not prove

- Load, a failure of a node or a zone, an upgrade, and a run of several days.
- A loss of the region or the project. The backup is in the same region and project as the database.
- An independent anchor for the evidence. That needs a signed checkpoint from outside the platform.
- A change of a location between two deployments, other than a bucket. The check finds it at the next deployment.
- The two P1 runs around the location test had no new data. They prove the admission, not a new release.
- A move of an existing database to the new image. Each test database was new, and the operating system changes the text sort order.
- The CI deployment with a runner in the cluster, a locked retention policy, AWS and Azure.

The evidence of the two runs is in `live-test-evidence-20261231.tgz` (SHA-256 `0171ecd257cd7fa10e48169eb2af97d8c8c7c07e75743800dbbe046656af9c8f`) in the state bucket. That bucket is not public.

## Lessons

- A passed test on kind does not prove a cloud path that uses a different library. Test each storage interface in the real cloud.

- A blocked run can be a correct result. T7 blocked publication outside the approved regions.
- An unplanned failure needs a record of the failure, the root-cause analysis and the approach to resolution.
- Installation order, workload identity and resource quotas can stop a deployment before the pipelines run.
- The report step needs the same controlled identity as the workloads that write the evidence.
- A pipeline can start on its schedule before its source warehouse and source data are ready.
- A ConfigMap volume needs an Airflow release that skips the Kubernetes volume internals.
- Finish the analysis, the evidence capture and the learnings, then run the full teardown. A shutdown leaves billable disks and a regional GKE control plane.
