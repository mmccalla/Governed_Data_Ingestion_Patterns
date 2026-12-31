# Deploy

One image, one set of manifests, four places: a laptop (kind), GKE, EKS and AKS. Only the overlay and the
environment file change.

| Layer | What | Where |
|---|---|---|
| Image | `govingest` (gates, tests, Airflow tasks, receivers), linux/amd64 and linux/arm64 | `Dockerfile` |
| Platform | Strimzi Kafka, CloudNativePG, Debezium Connect, Lakekeeper, OPA, Airflow; Silo (MinIO fork) only on kind | `platform/` |
| Application | assembled DAGs, receivers, Kafka topics, connector registration, identities | `app/` + `../build/` |
| Cloud | cluster, write-once buckets, workload identities, secret manager | `terraform/<cloud>/` |
| CI runner | GitHub Actions runner scale set inside each cluster (Actions Runner Controller) | `runners/` |

## Laptop or CI (kind)

Needs Docker, kind, kubectl, helm and envsubst. About 8 GB of memory for the full platform.

```bash
deploy/e2e.sh            # builds the images, creates the cluster, installs everything, runs all five DAGs
```

## GCP, AWS or Azure

1. Create the infrastructure:
   - GCP: `deploy/gcp-live-test.sh up` also makes the regional log bucket. Without it, `check-locations.py` stops the deployment, because the default logs are global (D31).
   - GCP: create the state bucket one time. Then use it in each `init`:

     ```bash
     gcloud storage buckets create gs://<project>-tfstate --project=<project> --location=europe-west2 \
       --uniform-bucket-level-access --public-access-prevention
     gcloud storage buckets update gs://<project>-tfstate --versioning
     cd deploy/terraform/gcp && terraform init -backend-config="bucket=<project>-tfstate" && terraform apply
     ```

   - AWS and Azure: `cd deploy/terraform/<cloud> && terraform init && terraform apply`. The state is local.
2. Put the secret values in the cloud secret manager. Names: `govingest-prod-crm-api-client` and so on
   (`build/external-secret/externalsecret.yaml` lists them).
   That cloud secret is the single source of truth for the `oms-db` role `govingest_replication`.
   External Secrets copies the application secrets into Secret `govingest-secrets`. The demo overlay
   `deploy/demo/overlays/<cloud>` copies the replication password into Secret `pg-oms-replication`. It uses
   `version: latest`, which is a demo-only choice. A production deployment must pin a secret version.
   Secret `oms-db-app` must not be read, because it holds a stale bootstrap password.
3. `terraform output -raw env_file > ../../env/<cloud>.env`, then add the source endpoints that Terraform
   does not know: `SUPPLIER_SFTP_URL`, `CRM_BASE_URL`, `PARTNER_CATALOG_URI`, `PARTNER_WAREHOUSE`,
   `OMS_DB_HOST`, `OMS_DB_PORT`. Make sure that the file ends with a newline before you add the source
   endpoints. Write each source endpoint on its own line.
4. Install the self-hosted runner in the cluster, one time, from the operator network (`admin_cidrs`):
   `deploy/runners/install.sh <cloud> ghcr.io/mmccalla/governed_data_ingestion_patterns-runner@<digest>`.
   It needs a GitHub App that is installed on this repository only. The deploy jobs then run inside the cluster
   with an in-cluster service account: no cloud credentials in GitHub and no public CI access to the cluster API.
5. In GitHub: create the environment `<cloud>` with required reviewers. Put the content of the env file in
   its variable `GOVINGEST_ENV_FILE`. Set the repository variable `GOVINGEST_DEPLOY_<CLOUD>=true`.
6. Merge to `main`. `deploy.yml` runs the gates and the e2e test, builds and attests the images, and deploys
   the image digest on the runner of each cloud that is set up.

The source databases must accept connections before the application deployment. `deploy/app/deploy.sh` registers the
Debezium connectors and stops with an error if a registration does not complete.

By hand: `deploy/platform/install.sh <cloud>` then `deploy/app/deploy.sh <cloud> <image@digest>`.
Install the platform first. Then deploy the application. The application deployment creates ConfigMap
`govingest-dags`. Airflow creates the DAGs in the paused state. `deploy/app/deploy.sh` does not unpause a DAG.
A cloud deployment keeps the DAGs paused. Unpause each DAG only after the source warehouses and the source
data are ready, and after the check `GET /management/v1/warehouse` shows `"name":"partner"`.
The local end-to-end script does this after the seed jobs. The cloud test procedure is in
[docs/live-gcp-e2e-test.md](../docs/live-gcp-e2e-test.md). The cost controls are in
[docs/finops.md](../docs/finops.md).

Build the image with BuildKit. The `Dockerfile` uses `BUILDPLATFORM`. Use Buildx, or set `DOCKER_BUILDKIT=1`.

## Live test on Google Cloud

One script goes from an empty project to an empty project. `check` runs the same steps as the test on kind:

```bash
export PROJECT=<project>
deploy/gcp-live-test.sh up      # images, infrastructure and kubectl access
deploy/gcp-live-test.sh check   # deploy/e2e.sh gcp
deploy/gcp-live-test.sh down    # evidence copy, then full teardown: start it by minute 75
```

It needs no bastion. `kubectl` uses the DNS endpoint of the cluster, which accepts only callers with the IAM permission
`container.clusters.connect`. The Terraform variable `live_test` sets this and the other test-only settings.
Do not set `live_test` in production.

## GCP capacity

The GKE cluster is regional. The node pool uses three zones and three `e2-standard-4` nodes. That pool needs
12 vCPUs. Add the vCPUs of every other virtual machine in the project, including a bastion. The quota
`CPUS_ALL_REGIONS` must be higher than that total.

The node boot disks are `pd-standard` and 100 GB. They do not use the quota `SSD_TOTAL_GB`. Kafka and
Postgres use PersistentVolumeClaims. On GKE those claims use balanced disks by default and still need
`SSD_TOTAL_GB`.

**PVC budget.** The platform uses three Kafka claims of 20 GiB and three Postgres claims of 20 GiB,
for a total of 120 GiB. The demo source uses 1 GiB. The Airflow logs use two claims of 10 GiB, for
a total of 20 GiB. The total PVC need is about 141 GiB. The operator must check that `SSD_TOTAL_GB`
in the target region is higher than this total before `terraform apply`.

The live Google Cloud test is in [docs/live-gcp-e2e-test.md](../docs/live-gcp-e2e-test.md).
The FinOps controls for that test are in [docs/finops.md](../docs/finops.md).

## Known limits

- **GCP live test status:**
  - `us-central1`: Confirmed T7 data-residency denial (publication blocked as expected).
  - `europe-west2` (19 December 2026): All 5 pipelines published. Trusted row counts matched synthetic sources (`430, 1203, 300, 500, 300`). Evidence chains intact.
  - `europe-west2` T20 teardown (19 December 2026, commit `a8b4632`): Passed in one unmodified Mode B `teardown.sh` run (`578s`, zero manual steps, `orphan-check.sh` exit `0`, 0 billable resources).
  - `europe-west2` (27 December 2026, commit `8dbd141`): `deploy/e2e.sh gcp` passed with all checks. The project was clean after 64 minutes. Two manual steps were necessary. See the [test page](../docs/live-gcp-e2e-test.md#full-test-in-europe-west2-on-27-december-2026).
  - `europe-west2` (31 December 2026, commit `30da291`): `deploy/e2e.sh gcp` with the backup restore, and `location-checks.sh`, passed with no manual step. The project was clean after 56 minutes. A first run failed at the backup. See the [test page](../docs/live-gcp-e2e-test.md#full-test-in-europe-west2-on-31-december-2026).
- **AWS and Azure:** Not yet live-tested.
- The P3 receiver Service is internal. Expose it with the ingress or gateway of your cluster.
- Terraform pins google 6.50.x with a lock file, aws 5.x, azurerm 4.x and the EKS module 20.x. Newer major versions exist.
