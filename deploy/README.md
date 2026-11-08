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

1. `cd deploy/terraform/<cloud> && terraform apply`
2. Put the secret values in the cloud secret manager. Names: `govingest-prod-crm-api-client` and so on
   (`build/external-secret.yaml` lists them). External Secrets copies them into the cluster.
3. `terraform output -raw env_file > ../../env/<cloud>.env`, then add the source endpoints that Terraform
   does not know: `SUPPLIER_SFTP_URL`, `CRM_BASE_URL`, `PARTNER_CATALOG_URI`, `PARTNER_WAREHOUSE`,
   `OMS_DB_HOST`, `OMS_DB_PORT`.
4. Install the self-hosted runner in the cluster, one time, from the operator network (`admin_cidrs`):
   `deploy/runners/install.sh <cloud> ghcr.io/mmccalla/governed_data_ingestion_patterns-runner@<digest>`.
   It needs a GitHub App that is installed on this repository only. The deploy jobs then run inside the cluster
   with an in-cluster service account: no cloud credentials in GitHub and no public CI access to the cluster API.
5. In GitHub: create the environment `<cloud>` with required reviewers. Put the content of the env file in
   its variable `GOVINGEST_ENV_FILE`. Set the repository variable `GOVINGEST_DEPLOY_<CLOUD>=true`.
6. Merge to `main`. `deploy.yml` runs the gates and the e2e test, builds and attests the images, and deploys
   the image digest on the runner of each cloud that is set up.

By hand: `deploy/platform/install.sh <cloud>` then `deploy/app/deploy.sh <cloud> <image@digest>`.

## Known limits

- The cloud overlays and Terraform pass format, validation and misconfiguration gates (G14). They have not
  been applied to a real GCP, AWS or Azure account by this project.
- The P3 receiver Service is internal. Expose it with the ingress or gateway of your cluster.
- Terraform pins google 6.x, aws 5.x, azurerm 4.x and the EKS module 20.x. Newer major versions exist.
