# Engineering guide

How to use, build and test this repository. The business summary is the [README](../README.md). [AGENTS.md](../AGENTS.md) gives the status of a run, the action for each status and the rules for coding agents.

## What a team writes

One business team writes three files. The platform does the rest.

| File | Standard | Purpose |
|---|---|---|
| `<name>.odcs.yaml` | ODCS v3.1.0 | Schema, quality rules, classification, protection, retention |
| `product.odps.yaml` | ODPS v1.1.0 | Data product, owner, output port bound to the contract |
| `<name>.pipeline.yaml` | `schemas/pipeline-spec.schema.json` | Pattern, source, trigger, position, target, controls, kit |

## Flow

1. Pull request with the three files under `products/<domain>/<product>/`.
2. `.github/workflows/ci.yml` runs gates G0 to G14 and `e2e.yml` runs all five patterns on kind. A failure blocks the merge.
3. Merge to `main`. `deploy.yml` runs the gates and e2e again, builds one multi-architecture image with provenance,
   and deploys that image digest to each configured cloud (GKE, EKS or AKS).
4. Airflow runs each DAG as a KubernetesPodOperator task: `govingest run <spec>`, the 12-step standard path.
   Data is published only when OPA allows T1 to T8.
5. The catalogue zone gets the ODPS product, the table entry and DCAT. Evidence is OpenLineage plus a hash-chained,
   write-once run record.

## Gates

| Gate | Check | Tool |
|---|---|---|
| G0 | No secret in the git history | gitleaks |
| G1, G6 | Policy format, compile and unit tests | OPA |
| G2 to G4 | ODCS 3.1, ODPS 1.1 and pipeline schemas | jsonschema |
| G5 | Contract compatibility with main | govingest compat |
| G7 | Admission policy for each pipeline | OPA |
| G8 | Tests on real Postgres, Kafka, Debezium, Silo (S3), Lakekeeper and OPA | pytest, `tests/compose.yaml` |
| G9 | Assembled artefacts are current | govingest assemble |
| G10 | Software bill of materials | CycloneDX |
| G11 | Static analysis of code and workflows | bandit, ruff, mypy, zizmor |
| G12 | Dependency vulnerabilities in the hashed lock files | pip-audit |
| G13 | Container image vulnerabilities | Trivy |
| G14 | Terraform validation and Kubernetes and Terraform misconfiguration | terraform, Trivy |

## Run it

```bash
make ci BASE=main      # all gates (G8 and G13 need Docker)
deploy/e2e.sh          # kind cluster, full platform, five DAG runs, evidence and data checks
```

Live test on Google Cloud, from an empty project to an empty project. This costs money and has a limit of 90 minutes:

```bash
export PROJECT=<project>
deploy/gcp-live-test.sh up      # images, infrastructure, kubectl access
deploy/gcp-live-test.sh check   # the same checks as on kind
deploy/gcp-live-test.sh down    # evidence copy and full teardown
```

An operator can also use these commands:

```bash
govingest run <spec> --skip 0:1234 --reason "<ticket>"   # skip one bad P3 or P4 message (D29)
govingest erase <spec> '["<key>"]'                       # delete one key and keep evidence
```

See [deploy/README.md](../deploy/README.md) for GCP, AWS and Azure.

## Secrets

- No secret goes in this repository. A pipeline specification holds only a `secret_ref`, the name of a secret in the secret store (D10). Gate G7 rejects a literal secret.
- Gate G0 runs gitleaks over the full git history in CI. `.gitleaks.toml` uses the default rules and allows only `secret_ref` lines.
- Run the same scan before each commit: `pip install pre-commit && pre-commit install`.
- CI deploy jobs run on ephemeral Actions Runner Controller pods with scoped Kubernetes RBAC. Workload pods use cloud Workload Identity or IRSA.
- The P3 `ThreadingHTTPServer` is for reference workloads behind a TLS ingress gateway.

## Pull request examples

The branches `pr/a-add-phone`, `pr/b-drop-status` and `pr/c-unprotected` hold the three contract changes in Section 10.3.4.
Branch A passes all gates. Gate G5 stops branch B. Gate G7 stops branch C.

### Kafka stream changes

Before resuming a legacy pipeline without a stored stream identity, compare the deployment with the
last approved broker list, topic and prefix, source settings (including host and database) and target
table. The first run trusts these settings. The next release records the identity. Secret references can
rotate independently. If the runner reports a changed source stream, stop scheduling the pipeline.
Restore the last approved configuration and retry the normal run. For an intentional migration or a
fingerprint from a different hash format, keep it stopped and request a reviewed migration of the
source and positions. Never copy offsets between streams or edit the ledger by hand.
