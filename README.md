# Governed data ingestion

**Bring every data source in through one controlled route. A new source then costs configuration, not a new build, and no data reaches a decision without proof that it can be trusted.**

## Executive summary

When each data source is a separate project, the organisation pays for the same controls again each time. It finds the gaps when a report is wrong or an auditor asks. This repository shows a different model: five standard routes, one shared set of controls and an evidence record for each load.

| | So what | Evidence |
|---|---|---|
| **Cost** | Build the controls one time and use them for each source. | 17 of 22 modules serve all five routes. Each of the five example sources is three short files, about 120 to 155 lines in total. |
| **Risk** | Stop bad data before people use it, and prove it afterwards. | Eight checks must pass before release. In the live test, invalid data was stopped, one customer record was erased on request and the storage refused to delete an original source copy early. |
| **Value** | Make data ready for analytics and AI with a known owner, quality and origin. | The five routes cover all 13 ingestion approaches in a standard industry list. All five released data on Google Cloud. |

**Our recommendation:** run a pilot on three to five of your real sources before you decide to scale. The design works, but its savings in your organisation are not measured yet.

## Cost: pay for control one time

- **Less work for each source.** A team describes the data, its owner and its source in three files. The platform supplies the security, quality, recovery and audit functions.
- **Low entry cost.** The test platform costs about $0.66 for each hour in London, or about $480 for each month of continuous use. This is [our estimate from list prices](docs/finops.md#shutdown-vs-full-teardown), not a bill. It excludes storage buckets, logs, data traffic, support and staff. A production platform costs more.
- **No dependence on one supplier.** The core components are open source. The design has deployments for Google Cloud, AWS and Azure, but only Google Cloud is tested live.

## Risk: find problems before the business does

| Business risk | What the platform does |
|---|---|
| A wrong number reaches a report or a regulator | Counts must agree with the source. Bad records go to quarantine with a reason. |
| Personal data is exposed | Protection is applied before release. Missing classification stops the release. |
| Data is stored in the wrong country | Release stops outside the approved regions. A live test proved this. |
| Nobody can explain where a number came from | Each load leaves a tamper-evident record of source, checks and decision. |
| A supplier change breaks reports | The automatic checks refuse a breaking change to a data definition without a new version. Unknown fields are stopped at the entrance. |
| One bad file stops all suppliers | The bad file is isolated and the others continue. |

The controls use the CDMC and DAMA-DMBOK frameworks. The design maps them to UK GDPR, DORA and BCBS 239. They do not replace legal advice or an audit.

## Value: data that people can use with confidence

- **Faster decisions.** Each data set has an owner, a definition and quality results, so teams can settle a question about a number faster.
- **A safer start for AI.** Models can use data with a known origin, owner and classification. The platform does not check yet if a specific use is permitted.
- **Faster delivery of new sources.** The work moves from engineering to a reviewed description of the data. The pilot must measure how much time this saves.

## How ready it is

| Proved | Not proved yet |
|---|---|
| All five routes work end to end on Google Cloud in London (27 December 2026) | Production volumes, long operation and recovery from a data centre failure |
| Bad data, invalid signatures and an erasure request are handled correctly | AWS and Azure in live use |
| The test environment is removed in full after use, at 64 minutes in total | Savings, because no customer baseline exists |

Some functions are not complete, for example automatic alerts and scheduled deletion of old data. [Section 6.8](docs/Governed_Data_Ingestion_Patterns.md#68-implementation-status) gives the full list. Close these gaps before production use. The [test record](docs/live-gcp-e2e-test.md#full-test-in-europe-west2-on-27-december-2026) also gives the problems that the test found.

## What to decide next

1. **Choose the pilot.** Take three to five sources where delay, errors or audit effort cost the most.
2. **Measure today's position.** Use the table below, because it is the business case.
3. **Name the owners.** Each source needs a business owner who accepts its definition and quality.
4. **Set the decision point.** Scale only if the pilot improves the agreed measures.

| Lever | Measure before and after the pilot |
|---|---|
| Cost | Days and people for each new source. Hours each month to repair loads. |
| Risk | Data incidents that users found first. Hours to answer an audit question. |
| Value | Days from request to first use. Percentage of data sets with a named owner. |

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
