# Trusted, governed data for analytics, machine learning and generative AI

**Advanced analytics and AI are only as good as the data below them. This work creates trusted, governed data with evidence, lineage and provenance, so that the business can use it as the basis for machine learning, analytics and generative AI.**

## Executive summary

A business cannot rely on a forecast, a model or an AI answer if nobody can show where its data came from, who owns it and which checks it passed. This reference implementation addresses that problem at ingestion. Its intended release contract requires eight checks and verifiable evidence before a consumer can rely on the output:

- **Governed:** each data set has an owner, an agreed definition, a classification and quality rules.
- **Evidence:** a tamper-evident record shows each check and each release decision.
- **Lineage:** the record shows which source and which load produced the data.
- **Provenance:** the original source copy is kept unchanged for a set time, so the origin can be proved.

It does this with five standard routes and one shared set of controls. Sources that fit a supported route can reuse the controls through configuration rather than rebuilding them. When each source is a separate project, the organisation pays for the same controls again each time.

| | So what | Evidence |
|---|---|---|
| **Value** | Give analytics, machine learning and generative AI a data basis that the business can defend. | All five routes released data with evidence and lineage on Google Cloud. They cover all 13 ingestion approaches in a standard industry list. |
| **Cost** | Build the controls one time and use them for each source. | 17 of 22 modules serve all five routes. Each of the five example sources is three short files, about 120 to 155 lines in total. |
| **Risk** | Stop bad data before people use it, and prove it afterwards. | The prior live demonstration stopped invalid data, removed one record from trusted storage and rejected early removal of an original copy. Complete lifecycle and consumer enforcement still require validation. |

**Our recommendation:** choose one high-value analytics or AI use case and run a pilot on the three to five sources that it needs. The reference design is promising; production effectiveness and benefits in your organisation remain to be measured.

## Value: the basis for advanced use cases

| Business use case | What it needs from the data | What this work gives |
|---|---|---|
| **Analytics and reporting**, for example margin, pricing or customer reports | Numbers that agree with the source and have one definition | Reconciled counts, quality results, an owner and a data contract |
| **Machine learning**, for example forecasts, churn or fraud | Training data that the team can identify again and explain | Versioned tables, lineage for each load and a known origin |
| **Generative AI**, for example assistants that answer from company data | Approved, current data without exposed personal data | Classified and protected data, with a source that an answer can refer to |

- **More confidence in AI decisions.** If a result is questioned, the team can go back to the data, its checks and its source.
- **Faster delivery.** One trusted data set can serve many use cases, so each team does not collect and clean the same data again. The pilot must measure the time saved.

**Limits.** This work prepares the data. It does not build models, dashboards or assistants, and no AI use case has run on it yet. It handles structured records, not documents, images or audio. It does not check yet if a specific use of the data is permitted.

## Cost: pay for control one time

- **Less work for each source.** A team describes the data, its owner and its source in three files. The platform supplies the security, quality, recovery and audit functions.
- **Low entry cost.** The test platform costs about $0.66 for each hour in London, or about $480 for each month of continuous use. This is [our estimate from list prices](docs/finops.md#shutdown-vs-full-teardown), not a bill. It excludes storage buckets, logs, data traffic, support and staff. A production platform costs more.
- **No dependence on one supplier.** The core components are open source. The design has deployments for Google Cloud, AWS and Azure, but only Google Cloud is tested live.

## Risk: find problems before the business does

| Business risk | What the platform does |
|---|---|
| A wrong number reaches a report or a regulator | Counts must agree with the source. Bad records go to quarantine with a reason. |
| Personal data is exposed | Protection is applied before release. Missing classification stops the release. |
| Data is stored in the wrong country | Pre-acquisition admission denies unapproved or unverifiable locations. Provider-side enforcement and actual residency still require live verification. |
| Nobody can explain where a number came from | Each load leaves a tamper-evident record of source, checks and decision. |
| A supplier change breaks reports | The automatic checks refuse a breaking change to a data definition without a new version. Unknown fields are stopped at the entrance. |
| One bad file stops all suppliers | The bad file is isolated and the others continue. |

The controls use the CDMC and DAMA-DMBOK frameworks. The design maps them to UK GDPR, DORA and BCBS 239. They do not replace legal advice or an audit.

## How ready it is

| Proved | Not proved yet |
|---|---|
| All five routes work end to end on Google Cloud in London (31 December 2026), and a wrong storage location stops a route | An AI, machine learning or analytics use case on this data. Production volumes, long operation and recovery from a data centre failure |
| Bad data is isolated, invalid signatures are refused, one customer record is erased and the control database is restored from a backup | AWS and Azure in live use |
| The test environment is removed in full after use, at 56 minutes in total | Savings, because no customer baseline exists |

The test used synthetic data. The first run on 31 December failed at the backup, and the second run passed after a correction. The [trust hardening checkpoint](docs/trust-hardening.md) states the current proof boundary. Some functions remain incomplete, including automated alerts, retention evidence and authenticated consumer enforcement. [Section 6.8](docs/Governed_Data_Ingestion_Patterns.md#68-implementation-status) gives the full list. Close these gaps before production use. The [test record](docs/live-gcp-e2e-test.md#full-test-in-europe-west2-on-31-december-2026) also gives the problems that the test found.

## What to decide next

1. **Choose the use case.** Take one analytics or AI case with a clear business value. Then list the three to five sources that it needs.
2. **Measure today's position.** Use the table below, because it is the business case.
3. **Name the owners.** Each source needs a business owner who accepts its definition and quality.
4. **Set the decision point.** Scale only if the pilot improves the agreed measures.

| Lever | Measure before and after the pilot |
|---|---|
| Cost | Days and people for each new source. Hours each month to repair loads. |
| Risk | Data incidents that users found first. Hours to answer an audit question. |
| Value | The result of the chosen use case. Days from request to first use. Percentage of data sets with a named owner. |

## Read more

| If you are | Start here |
|---|---|
| A business or data leader | [Design document, executive summary](docs/Governed_Data_Ingestion_Patterns.md#1-executive-summary) (version 1.8) |
| A risk, audit or privacy leader | [Trust criteria](docs/Governed_Data_Ingestion_Patterns.md#5-trust-criteria) and [regulation](docs/Governed_Data_Ingestion_Patterns.md#27-regulation-and-frameworks) |
| A finance leader | [Cost controls](docs/finops.md) |
| An engineer | [Engineering guide](docs/engineering-guide.md) and [deployment guide](deploy/README.md) |
| An architect | [Design document](docs/Governed_Data_Ingestion_Patterns.md) and [decision log](docs/decision-log.md) |

## Licence

Copyright 2026 Mark McCalla. The [Apache License 2.0](LICENSE) applies to the code and the documents.
If you distribute this work or a changed version, keep [LICENSE](LICENSE) and [NOTICE](NOTICE) and state your changes.
[THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) gives the licences of the included software.
Claude (Anthropic) and Cursor Agent wrote parts of this work under the direction of Mark McCalla. The Git history shows the author of each commit.
