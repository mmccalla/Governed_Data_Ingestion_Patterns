# FinOps for a live Google Cloud test

This page gives the cost controls for a live Google Cloud test of Governed Data Ingestion Patterns.

A budget alert does not stop spending. Copy the evidence and run the full teardown in the 90 minute limit. Then do the analysis on the copy.

The operator starts each script. There is no automatic kill switch and no automatic exit trap.

## Labels

Apply three labels at creation time:

| Label key | Value |
|---|---|
| `app` | `govingest` |
| `environment` | `live-test` for a live test |
| `test-run` | a short ID, for example `r20261220a` |

`deploy/terraform/gcp/main.tf` sets these labels:

- `default_labels` on the Google provider
- `resource_labels` on the GKE cluster `govingest`
- `labels` on the buckets `landing`, `evidence`, `work` and `warehouse`

The variables are `environment` (default `reference`) and `test_run` (default `none`). For a live test, set `environment=live-test` and set `test_run` to the short ID.

`deploy/gcp-live-test.sh` sets the two variables. The provider labels also go on the temporary Artifact Registry repository.

Apply the labels at creation. A label shows cost only after it is on the resource. Project labels do not move to child resources.

## Test TTL

The test TTL (time to live) is the maximum planned time that the resources of one live test stay up. A TTL is an operational rule. Google Cloud does not delete the resources when the TTL ends.

1. The project must be clean 90 minutes after the start of `terraform apply`. This limit applies to a test that passes and to a test that fails.
2. Record the start time and the TTL end time before `terraform apply`.
3. Start `deploy/finops/teardown.sh` 60 minutes after the start or earlier. The last full teardown took 578 seconds.
4. The teardown script copies the evidence bucket first. Do the analysis on that copy after the teardown.
5. The idle cost target is 0 after each test, except soft-deleted objects on `evidence` and `landing`, and logs.
6. There is no automatic kill switch and no automatic teardown trap. The person or the agent that starts the test must also do the teardown.
7. The test is complete only when `deploy/finops/orphan-check.sh` exits with 0.

## Shutdown vs Full Teardown

The prices in this section are Google Cloud list prices that this repository verified on 19 December 2026. The estimated hourly and daily totals exclude buckets, logs and traffic.

A regional GKE control plane costs `$0.10/hour` even when the cluster has 0 nodes. The `$74.40/month` free credit covers only zonal clusters and Autopilot clusters. The free credit does not cover a regional cluster. See [GKE pricing](https://cloud.google.com/kubernetes-engine/pricing).

Persistent disks continue to bill while a VM is stopped. This test uses 9 PVC disks and the bastion boot disk. See [disk and image pricing](https://cloud.google.com/compute/disks-image-pricing) and [stop and start a VM](https://cloud.google.com/compute/docs/instances/stop-start-instance). After a stop, the VM status is `TERMINATED`. The console can show `Stopped`.

| State | `us-central1` | `europe-west2` |
|---|---|---|
| Running, no bastion | about `$0.54/h` (`$13/day`) | about `$0.66/h` (`$16/day`) |
| Shutdown (nodes = 0, bastion stopped) | about `$0.132-$0.137/h` (`$3.16-$3.28/day`) | about `$0.138-$0.143/h` (`$3.31-$3.43/day`) |
| Full teardown | about `$0/h` | about `$0/h` |

The running total for `europe-west2` is three `e2-standard-4` nodes at about `$0.173/h` each, the cluster fee of `$0.10/h` and about `$0.04/h` for disks. The node price comes from third-party price lists, read on 28 December 2026. Compare it with the [Google price list](https://cloud.google.com/compute/vm-instance-pricing) before you use it in a budget. Earlier versions of this page gave `$0.43/h` and `$0.52/h`. Those figures did not include the cluster fee.

A shutdown that stays in place can cost about `$100/month`.

Cloud NAT is not in the table. For three nodes and one address it costs about `$0.01/h`, plus `$0.045` for each GiB in the two directions. See [Cloud NAT pricing](https://cloud.google.com/nat/pricing), read on 27 December 2026. `terraform destroy` deletes the NAT gateway, and `orphan-check.sh` finds a router that stays.

The state bucket `<project>-tfstate` stays between tests. It holds some kilobytes. The log bucket `govingest` in Cloud Logging also stays, with 30 days of logs (D31). `orphan-check.sh` does not report it, because its name does not have the prefix `<project>-govingest-`. Delete it by hand when you do not plan a further test.

Policy:

1. Use shutdown only for a short pause on the same day, of 2 hours at most, between planned test runs.
2. Run the full teardown at the end of the day.
3. Run the full teardown before any overnight pause.
4. A shutdown does not change the 90 minute limit of a live test.

This repository has no shutdown script and no restart script. The operator does a short same-day shutdown by hand if that pause is necessary. `deploy/finops/orphan-check.sh` reports a stopped bastion and a GKE cluster with 0 nodes as remaining resources. After a shutdown, that check exits with a non-zero status.

## Budget

Mark set the monthly budget cap to `$100`.

1. Create one alerts-only monthly budget in the Google Cloud console, one time, for project `governed-data-ingest-patterns`.
2. A budget uses the currency of the billing account. If the account is billed in GBP, set the budget to the GBP equivalent of `$100`, about `£80`. If the account is billed in USD, set `$100`. Read the currency on the budget page before you enter the amount. The exchange rate is not verified in this repository.
3. Use the Google default thresholds: 50%, 90% and 100% of actual spend, and 100% of forecast spend.
4. The budget sends alerts only. It does not disable billing. An automatic billing stop can delete resources.
5. A label-scoped budget is an option for later. Only a billing-account-level budget can use a label scope. The label must have usage before you can select it.
6. The first alert email can take several hours. Cost details can take more than 24 hours. Set the budget below the available funds. Do not use the budget as a stop control. The full teardown after each test is the stop control.
7. This repository has no `budget.tf`. The billing account ID stays out of the repository.

## Billing export and GKE cost allocation

Phase 2 can add the BigQuery billing export and GKE cost allocation. Until phase 2, read the cost for each `test-run` from the billing report, grouped by label key.

- A multi-region BigQuery billing export (`EU` or `US`) adds billing data for the current month and the previous month. The first backfill can take up to five days.
- A regional BigQuery billing export starts from the date that you enable the export.
- GKE cost allocation needs the detailed usage cost export. That export does not backfill data. The data can take up to three days to appear.

## Soft delete

Google recommends buckets without soft delete for temporary data.

| Bucket | Data | Soft delete |
|---|---|---|
| `work` | Temporary test data | `0` for an ephemeral test |
| `warehouse` | Reproducible table data of the test | `0` for an ephemeral test |
| `landing` | Write-once landing data, 30-day retention | 7-day default |
| `evidence` | Write-once, hash-chained run evidence | 7-day default |
| `<project>_cloudbuild` | Build source archives | `teardown.sh` sets `0` before deletion |

For an ephemeral test, set `temporary_bucket_soft_delete_seconds = 0` in the test variables file. The repository default is `604800`, which keeps the Google 7-day value. Soft delete on `work` and `warehouse` does not change the retention policies on `landing` and `evidence`.

## Teardown script and orphan check

The operator starts the scripts. The scripts do not start from an exit trap.

```bash
deploy/finops/orphan-check.sh --project <id> --region <region>
deploy/finops/teardown.sh --project <id> --region <region> --tf-dir <dir> [--yes] [--evidence-copied] [--evidence-dir <dir>]
```

`teardown.sh` does this work, in this order:

1. Refuse an unknown flag. Stop if `--project`, `--region` or `--tf-dir` is absent.
2. Show the resources that the script will delete.
3. Without `--yes`, ask the operator to type the project ID. If the input is different, or if no terminal is available, stop with a non-zero status and delete nothing.
4. Find if `kubectl` can connect to the cluster. Print `mode=A (kubectl answers)` or `mode=B (kubectl does not answer)`.
5. Copy the evidence. In Mode A, save `airflow dags list -o json`, the pod list and the PVC list to `--evidence-dir`. If `--evidence-copied` is absent, copy the objects of the `evidence` bucket to `--evidence-dir`.
6. If the `landing` retention policy is not locked, clear it. If the policy is locked, stop. Clear the `evidence` retention policy only if `--evidence-copied` is present. Otherwise keep `evidence`. Print a warning that `terraform destroy` can stop while the `evidence` bucket keeps its retention policy.
7. List the clusters in the region. If that list command fails, stop. If the cluster is in the list, read `deletionProtection`. If that read fails, stop. If `deletionProtection` is true, stop. Do not change the repository value. A live test sets `live_test = true`, which turns the protection off.
8. Run `terraform -chdir=<tf-dir> destroy -input=false -auto-approve`. Try three times, because one failed connection stops Terraform. If the third attempt exits non-zero, run one pass to delete already-unattached regional `pvc-*` disks, then exit 1.
9. Delete all remaining `pvc-*` disks in the test region. Use a bounded poll. The default wait limit is 900 seconds. If disks stay attached past the limit, print the disks with `zone`, `users` and `lastDetachTimestamp`, then exit 1.
10. If `gs://<project>_cloudbuild` exists, set its soft-delete duration to 0, poll until `retentionDurationSeconds` is 0 or empty, then delete the bucket.
11. Run `deploy/finops/orphan-check.sh` and return its exit status.

Each step first finds if the resource exists. A second run on a clean project deletes nothing and exits `0`.

### Stale Terraform state lock procedure

If an interrupted `terraform destroy` leaves a stale state lock, `teardown.sh` stops with exit 1 and prints the Terraform lock message (lock ID, owner and creation time). `teardown.sh` does not run `terraform force-unlock` automatically.

Operator procedure:

1. Confirm that no other `terraform` process is active on the box or in CI.
2. Read the lock ID from the Terraform error output.
3. Run `terraform -chdir=<tf-dir> force-unlock -force <LOCK_ID>`.
4. Run `deploy/finops/teardown.sh` again with the same flags.

`orphan-check.sh` is read-only. It lists disks, snapshots, GKE clusters, VM instances, IP addresses, forwarding rules, routers, Artifact Registry repositories, secrets, live buckets with the prefix `<project>-govingest-`, and the Cloud Build bucket `<project>_cloudbuild`. It prints each resource that stays. It exits `0` only if no billable test resource stays. A stopped bastion (`TERMINATED` or `STOPPED`) and a GKE cluster with 0 nodes are remaining resources. Soft-deleted buckets are information only. `gcloud storage buckets list` cannot list soft-deleted buckets.

## Learnings from the live teardown on 19 December 2026

### us-central1 findings

1. Before teardown, the project had nine `pvc-*` disks. GKE keeps PersistentVolume disks if the cluster deletion starts first. Delete the PVCs, and wait for zero `pvc-*` disks, before `terraform destroy`.
2. `terraform destroy` stopped with `retentionPolicyNotMet` on `landing` and on `evidence`. Both policies were not locked. Clear an unlocked retention policy before destroy. Do not change a locked policy.
3. The bucket `<project>_cloudbuild` was not in the Terraform state. Delete that bucket in the teardown.
4. After the live buckets were gone, five buckets stayed in soft delete for 7 days: the four test buckets and the Cloud Build bucket. Soft-deleted buckets are not live buckets. The orphan check does not treat them as live buckets.

### europe-west2 findings (19 December 2026)

**Defect 1: Mode B deleted attached disks before terraform destroy.**
Run 1 stopped with `The disk resource is already being used by`. Compute Engine permits disk deletion only when `users[]` is empty. Mode B assumed that an unreachable `kubectl` means the cluster is gone. With a private GKE endpoint, the cluster and its node VMs can still run.

**Defect 2: Empty `retention_policy.isLocked` on unlocked buckets.**
Run 2 stopped with `the lock state of the retention policy is not clear (value: '')`. Live bucket metadata shows `retentionPeriod` and `effectiveTime` without `isLocked`. Google Cloud SDK defaults an absent `isLocked` key to `False`. The script must treat empty `isLocked` the same as `False`.

**Defect 3: Mode A deadlock on `kubernetes.io/pvc-protection`.**
In Mode A, `teardown.sh` ran `kubectl delete pvc --all -A --wait=false` without deleting pods. The `kubernetes.io/pvc-protection` finaliser keeps PVCs in `Terminating` while pods run. Mode A cannot finish in one run with that design.

**v2 fix summary:**
- Mode A and Mode B now share the same deletion order. Both modes delete `pvc-*` disks after `terraform destroy`.
- The script uses one `gcloud storage buckets describe` call with `value[separator="|"]` to read the retention policy and lock state. Empty `isLocked` is treated the same as `False`.
- The script polls for disk detachment with a shared deadline and handles `404 NotFound` and `already being used by` errors.
- If `terraform destroy` exits non-zero, the script runs one pass to delete already-unattached regional `pvc-*` disks and then exits 1.

## Checklists

Before each live test:

1. Make sure that the alerts-only budget exists.
2. Make sure that the last `orphan-check.sh` exited `0`.
3. Set the labels and the `test-run` ID.
4. Record the start time and the TTL end time (90 minutes after the start).
5. For an ephemeral test, set `temporary_bucket_soft_delete_seconds = 0`.
6. Use `deploy/gcp-live-test.sh up`. It sets `live_test = true`, which permits the deletion of the cluster and of buckets with objects. The retention policies stay unlocked.

After each live test:

1. Run `deploy/finops/teardown.sh`. The script copies the evidence first and runs `orphan-check.sh` last.
2. Save the output.
3. Make sure that `orphan-check.sh` exits `0`.
4. Do the analysis on the evidence copy and record the learnings.

Each week while tests occur:

1. Read the billing report by `test-run`.
2. Read the budget alerts.

The live Google Cloud test procedure is in [docs/live-gcp-e2e-test.md](live-gcp-e2e-test.md).

## Corrective live-test gate

**No live test is authorised by this change.** Keep the total, including previous attempts, tax, retained
storage, logging, transfer and cleanup, at or below £10. Use an independently reviewed upper bound in integer
pence as `TOTAL_PENCE`. The shell validates the input only. It cannot enforce a billing cap or verify an estimate.

Before starting, arrange an independent worker with the pinned revision, disposable project, backend access
and an access-controlled shared directory outside the primary runner. Set `HANDOFF_DIR` to its absolute path.
The scheduler must provide `CLEANUP_LEASE`, a file containing the project ID, cleanup-start Unix timestamp
and finish Unix timestamp on one line. Start teardown by minute 60, reserve at least 30 minutes and finish by
minute 90. A lease file does not schedule a worker. Prove runner-loss recovery on synthetic fixtures first.

The worker must stop new writes, use the same revision, project and region and initialize from shared variables
and the remote state bucket. An empty, missing or unreadable evidence inventory, copy mismatch, or missing
handoff stops automatic destruction. Escalate immediately to the named operator to preserve evidence and
stop chargeable resources. Keep a separate inventory for partial bootstrap, stale locks and permanent buckets.
The current harness cannot guarantee cleanup after every partial failure. The global-sink negative test,
provider permissions, cost bound, independent scheduler and recovery after runner loss remain live-test blockers.
