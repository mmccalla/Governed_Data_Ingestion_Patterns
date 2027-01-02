# Location check (T7, D31)

No pipeline reads or writes data before the platform knows where the data is stored. The [decision log](decision-log.md) gives the reason and the trade-offs. The platform examines itself, so this is not independent proof of data residency.

| Moment | Code | What it examines |
|---|---|---|
| Each deployment | `deploy/app/check-locations.py` | Cluster, disks of Kafka and PostgreSQL, buckets, secrets, log destination and backups. It writes the ConfigMap `govingest-locations`. |
| Each pod, before data access | `residency.require` | The record is complete and has a valid timestamp that is not in the future, each region is approved, and the record names the configured buckets. PostgreSQL and Kafka must be in the cluster. |
| Each run, at the start and before the release | `residency.observe` | It asks the provider for the location of each bucket again. The run evidence holds the answers and the time. |

| Result | Effect |
|---|---|
| A location is wrong or an item is absent | The deployment stops with exit code 1 and removes the old record. All pipelines and the webhook receiver then stop. |
| The provider does not answer | The deployment stops with exit code 2 and the old record stays. A run stops without data access. |
| A bucket moved | The run stops. |

**Exception.** Audit logs of administrators stay in the global log bucket `_Required`, because a project cannot change this destination. Mark McCalla accepted this exception on 31 December 2026 for this reference project.

**Limits.** Only Google Cloud has a location reader. AWS and Azure deployments stop. A changed log destination is found at the next deployment. A Kafka Connect source that already runs does not stop when the record goes away. The record does not name the locations of the source systems.

Local mode is for synthetic data only.

In a cloud deployment, suppliers, CRM endpoints, webhook senders, source databases and partner
catalogues may be external. Required settings must resolve. A URL without a host or with the
reserved [.invalid suffix](https://www.rfc-editor.org/rfc/rfc6761.html#section-6.4) is not usable.
OPA, the platform catalogue, the position database and Kafka stay in the cluster. Local mode
remains restricted to synthetic sources. Admission does not establish source connectivity or location.
