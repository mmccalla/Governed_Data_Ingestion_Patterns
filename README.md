# govingest

Reference implementation of the governed data ingestion patterns P1 to P5.
The design document is [docs/Governed_Data_Ingestion_Patterns.md](docs/Governed_Data_Ingestion_Patterns.md) (version 1.8).
The live Google Cloud test is [docs/live-gcp-e2e-test.md](docs/live-gcp-e2e-test.md).
The FinOps controls for a live test are [docs/finops.md](docs/finops.md).
The engineering decisions are in [docs/decision-log.md](docs/decision-log.md).
Chapter 10 of the document shows the files in this repository and the output of a real run.

## Status

| Environment | Last end-to-end result |
|---|---|
| kind (laptop and CI) | Runs for each pull request. All five patterns must publish. |
| Google Cloud, `europe-west2` | Passed on 27 December 2026 at commit `8dbd141`. The project was clean after 64 minutes. |
| AWS and Azure | Not tested live. Terraform and overlays pass gate G14 only. |

The [test record](docs/live-gcp-e2e-test.md#full-test-in-europe-west2-on-27-december-2026) lists the manual steps and what the test did not prove.
[Section 6.8](docs/Governed_Data_Ingestion_Patterns.md#68-implementation-status) shows which modules are not complete. Read it before production use.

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

See [deploy/README.md](deploy/README.md) for GCP, AWS and Azure.

## Secrets

- No secret goes in this repository. A pipeline specification holds only a `secret_ref`, the name of a secret in the secret store (D10). Gate G7 rejects a literal secret.
- Gate G0 runs gitleaks over the full git history in CI. `.gitleaks.toml` uses the default rules and allows only `secret_ref` lines.
- Run the same scan before each commit: `pip install pre-commit && pre-commit install`.
- CI deploy jobs run on ephemeral Actions Runner Controller pods with scoped Kubernetes RBAC. Workload pods use cloud Workload Identity or IRSA.
- The P3 `ThreadingHTTPServer` is for reference workloads behind a TLS ingress gateway.

## Pull request examples

The branches `pr/a-add-phone`, `pr/b-drop-status` and `pr/c-unprotected` hold the three contract changes in Section 10.3.4.
Branch A passes all gates. Gate G5 stops branch B. Gate G7 stops branch C.

## Licence

Copyright 2026 Mark McCalla. The [Apache License 2.0](LICENSE) applies to the code and the documents.
If you distribute this work or a changed version, keep [LICENSE](LICENSE) and [NOTICE](NOTICE) and state your changes.
[THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) gives the licences of the included software.
Claude (Anthropic) and Cursor Agent wrote parts of this work under the direction of Mark McCalla. The Git history shows the author of each commit.
