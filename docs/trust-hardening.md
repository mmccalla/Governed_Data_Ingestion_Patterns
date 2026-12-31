# Trust hardening checkpoint

The objective is a recoverable, fail-closed release rather than a successful pipeline job alone. This increment retains the five acquisition adapters, OPA policies, Iceberg writer, PostgreSQL and existing object stores. Neither it nor the historical GCP demo establishes regulatory compliance or business benefit.

| Control | Implemented reference behaviour | Remaining live proof / limitation |
|---|---|---|
| T7 admission | Reject before acquisition, webhook append and connector registration; explicit synthetic local endpoints; signed deployment witness for non-local execution | D31 replaces the witness with a direct check of the provider, which is not built; until then cloud deployment stays blocked. Credential/network controls on drift, GCP identity and location, backup/log locations, connector revocation; see [residency witness](residency-witness.md). |
| G7/protection | Exact typed OPA decision and per-field actions, one output port and declared contract binding, unknown classification/protection denied | Authorised consumer/runner/auditor rights tested on provider, key lifecycle and legal purpose approval; ODPS port version does not itself pin contract revision. |
| T5 | Bounded exact state comparison from pinned base and approved protected net changes; inspect physical Iceberg schema; preserve adapter metadata; fix out-of-order upsert collapse; durable per-key CDC LSN/digest with stale and identical replay dispositions | Full table scan capped at 100,000 rows: safe refusal, not a scalable production algorithm. Producer-owned coverage, source timeline/failover, cross-batch conflicting equal-LSN events (denied), high volume and failure cases still need live proof. |
| Release | PostgreSQL PREPARED intent before Iceberg main promotion, exact run recovery, catalogue read-back and terminal OpenLineage plus anchored record before atomic position/holds/COMMITTED transaction | The ledger is the governing pointer. `govingest released-snapshot SPEC` and `trusted.read_committed` use a pinned, verified snapshot. Direct Lakekeeper/main and object-store access must be independently denied to consumers; legacy catalogue discovery entries are not a release authority. No-data/skip-only checkpoints also have durable intents without replacing the data pointer. PostgreSQL holds the hash of each evidence record before its object exists. After a crash, the next run adopts only this exact record; a mismatched or ambiguous tail requires explicit recovery, not automatic trust. A prepared candidate whose policy, contract or settings changed is removed and its data is processed again (D30). |
| T6 | START identity, payload digest/envelope, terminal identity/snapshot/decision and immutable per-run catalogue receipt, record-chain head in separate PostgreSQL storage | Database head detects object-store tail/whole-chain loss. The same runner role currently owns its DB tables: separation from a malicious runner, external independently signed checkpoint issuance, anchored START inventory and external receiver read-back are not yet proven. Cloud verification requires an independently supplied signed checkpoint, public key and expected checkpoint ID (not simply the current object listing). |
| Erasure | Revokes releases, then releases the table without the key under the decision of the last approved release (D30), retains pseudonymous key suppression against later accepted source replay, reports pending raw retention and unverified backup deletion | Not complete erasure: immutable landing copies, Kafka, backups, legal holds and restoration must be verified under a defined policy. Suppression is key-scoped, not subject-resolution across products, and needs stable, governed token key rotation. |

## Migration and rollback

- This increment defines new PostgreSQL release, evidence-head and erasure-key tables. Existing chains are deliberately not silently adopted: independently re-verify complete historical inventory and archive/anchor it before migration.
- A contract physical integer now maps to Iceberg integer (32-bit), bigint to long (64-bit); a previous example deployment using int64 for a contract integer will fail its physical schema check. Migrate to a verified new table/release rather than narrowing storage in place.
- Local endpoint admission permits explicitly named demo services and loopback, not arbitrary remote endpoints. Local is synthetic only. For real service access use a verified deployment witness. Existing cloud deployment must not be activated before this prerequisite.
- A failed release is left PREPARED by design. The next run completes it, or removes it if the rules changed. Do not manually advance source position. If a different writer changed `main`, the release stays uncommitted and a person must decide. Erasure takes precedence over pending ingestion: it removes the candidate first. [AGENTS.md](../AGENTS.md) gives the action for each status.
- The table `govingest_evidence_pending` is new. The code makes it at the first connection.

## Verification basis

Official references, used for the design and not as evidence of a local or cloud test result:

- [OPA REST API](https://www.openpolicyagent.org/docs/rest-api): undefined decisions are not affirmative authorisation.
- [Iceberg primitive types and snapshots](https://iceberg.apache.org/spec/): align type mappings and pinned snapshot semantics.
- [PyIceberg 0.12 implementation](https://github.com/apache/iceberg-python/blob/pyiceberg-0.12.0/pyiceberg/table/__init__.py): retain its optimistic snapshot-ref precondition.
- [PostgreSQL 17 transactions](https://www.postgresql.org/docs/17/tutorial-transactions.html): atomic local state transition, not a cross-service distributed transaction.
- [Debezium FAQ](https://debezium.io/documentation/faq/): connector restart can produce duplicate events at new Kafka offsets; offset monotonicity alone is not deduplication.
- [OpenLineage object model](https://openlineage.io/docs/spec/object-model/): identities and run events; validate rather than infer receiver delivery.
- [Google Cloud resource locations](https://docs.cloud.google.com/organization-policy/restrict-locations): coverage is service-specific; cloud configuration alone does not prove data residency.

Do not promote this checkpoint as production-ready until the complete acceptance matrix and real-service G0–G14 gates are satisfied; historic test receipts remain bound to their original revision and environment.
