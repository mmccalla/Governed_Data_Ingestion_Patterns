# govingest

Reference implementation of the governed data ingestion patterns P1 to P5.
The design document is [docs/Governed_Data_Ingestion_Patterns.md](docs/Governed_Data_Ingestion_Patterns.md) (version 1.5).
Chapter 10 of the document shows the files in this repository and the output of a real run.
One business team writes three files. The platform does the rest.

| File | Standard | Purpose |
|---|---|---|
| `<name>.odcs.yaml` | ODCS v3.1.0 | Schema, quality rules, classification, protection, retention |
| `product.odps.yaml` | ODPS v1.1.0 | Data product, owner, output port bound to the contract |
| `<name>.pipeline.yaml` | `schemas/pipeline-spec.schema.json` | Pattern, source, trigger, position, target, controls, kit |

## Flow

1. Pull request with the three files under `products/<domain>/<product>/`.
2. `.github/workflows/ci.yml` runs gates G0 to G10 (`make ci`). Any gate failure blocks the merge.
3. Merge to `main`. `.github/workflows/deploy.yml` runs the gates again, assembles, attests provenance and deploys
   (DAGs to the Composer bucket, Debezium connectors to Kafka Connect, receivers to Cloud Run).
4. Airflow runs `govingest run <spec>`: the 12-step standard path. Data is published only when OPA allows T1 to T8.
5. The catalogue gets the ODPS product, the table entry and DCAT. Evidence is OpenLineage plus a hash-chained run record.

## Local use

```bash
pip install -e .                                    # OPA 1.4.2 binary must be on PATH
make ci BASE=main                                  # all gates
DEMO=/tmp/demo AIRFLOW_BIN=/path/to/airflow-venv/bin ./demo/e2e.sh   # gates, deploy, five DAG runs, report
```

Local stand-ins: SQLite Iceberg catalogue, a folder for the object store, an append-only JSONL log for the Kafka topic,
`vault/secrets.json` for Secret Manager. The module code is the same in GCP; only the deployment units change.

## Secrets

- No secret goes in this repository. A pipeline specification holds only a `secret_ref`, the name of a secret in the secret store (D10). Gate G7 rejects a literal secret.
- Gate G0 runs gitleaks over the full git history in CI. `.gitleaks.toml` uses the default rules and allows only `secret_ref` lines.
- Run the same scan before each commit: `pip install pre-commit && pre-commit install`.
- CI gets cloud credentials through Workload Identity Federation, so GitHub holds no cloud key.

## Pull request examples

The branches `pr/a-add-phone`, `pr/b-drop-status` and `pr/c-unprotected` hold the three contract changes in Section 10.3.4.
Branch A passes all gates. Gate G5 stops branch B. Gate G7 stops branch C.
